// Package deadletter indexes the dead-letter queue so that it can be read.
//
// Pub/Sub holds a dead-lettered message for an operator to pull, which answers
// "what is in the queue" for nobody else, and not at all once the message has
// aged out. The recorder here listens on its own subscription to the
// dead-letter topic and stores a description of each message in Postgres,
// where the query API can serve it to the tenant it belongs to. It never
// republishes anything and never touches the inspection subscription: replay
// stays an operator's decision, made against the broker's own copy.
package deadletter

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jon-jc/fluxgate/internal/aggregate"
	"github.com/jon-jc/fluxgate/internal/pubsubx"
	"github.com/jon-jc/fluxgate/internal/store"
	"github.com/jon-jc/fluxgate/internal/telemetry"
)

// Attributes Pub/Sub adds to a message it forwards to a dead-letter topic.
const (
	attrSourceDeliveryCount = "CloudPubSubDeadLetterSourceDeliveryCount"
	attrSourceSubscription  = "CloudPubSubDeadLetterSourceSubscription"
	attrSourcePublishTime   = "CloudPubSubDeadLetterSourceTopicPublishTime"
)

// Bounds on what one index entry keeps. A dead letter is described, not
// copied: a flood of them -- a database outage dead-letters everything in
// flight -- must not turn into a second copy of the traffic in Postgres.
const (
	// maxMetrics is how many of a batch's metrics are listed by name.
	maxMetrics = 20
	// maxSamplePoints and maxSampleBytes bound the sampled points, whichever
	// is reached first.
	maxSamplePoints = 20
	maxSampleBytes  = 16 << 10
	// maxRawPreviewBytes bounds the prefix kept of a payload that does not
	// decode.
	maxRawPreviewBytes = 2 << 10
	// maxDetailBytes bounds the decode error kept as the detail.
	maxDetailBytes = 512
	// maxAttributeBytes bounds a correlation attribute copied into the entry.
	maxAttributeBytes = 255
	// maxDeclaredPoints caps a point count read from an attribute, which is a
	// claim about a payload that could not be checked.
	maxDeclaredPoints = 1_000_000
)

// exhaustedDetail is the detail of a dead letter whose payload is valid. The
// broker does not say why delivery failed, so neither can this.
const exhaustedDetail = "The payload is valid; every delivery attempt failed before its data could be committed."

// ID derives a dead letter's identity from the dead-letter topic's message ID
// and publish time.
//
// Both, because a message ID alone is only unique for the lifetime of the
// broker that issued it: the emulator restarts from 1, and would otherwise
// overwrite the description of yesterday's dead letter with today's. A
// redelivery of the same message carries the same pair, and so the same ID.
func ID(messageID string, publishTime time.Time) string {
	sum := sha256.Sum256([]byte(messageID + "\x00" + strconv.FormatInt(publishTime.UnixNano(), 10)))
	return hex.EncodeToString(sum[:16])
}

// Describe builds the index entry for one dead-lettered message.
//
// The payload is decoded exactly as the aggregator decodes it, which settles
// the one question the broker cannot answer. A payload that does not decode
// was rejected on every delivery and will be again. One that does was failed
// by something outside it -- storage, capacity, a lost acknowledgement -- and
// can be replayed as it is.
func Describe(m pubsubx.RawMessage, windowSize time.Duration) store.DeadLetter {
	d := store.DeadLetter{
		ID:                 ID(m.ID, m.PublishTime),
		MessageID:          m.ID,
		RequestID:          cleanText(m.Attributes[pubsubx.AttrRequestID], maxAttributeBytes),
		SourceSubscription: cleanText(m.Attributes[attrSourceSubscription], maxAttributeBytes),
		DeliveryAttempts:   boundedInt(m.Attributes[attrSourceDeliveryCount], 1_000_000),
		DeadLetteredAt:     m.PublishTime.UTC(),
		PublishedAt:        sourcePublishTime(m.Attributes),
		PayloadBytes:       len(m.Data),
	}

	envelope, err := pubsubx.DecodeEnvelope(m.Data)
	if err != nil {
		d.Reason = store.DeadLetterInvalidEnvelope
		d.Detail = cleanText(strings.TrimPrefix(err.Error(), "permanent: "), maxDetailBytes)
		// The body cannot say whose it is, so the attributes the publisher set
		// are the only attribution there is. One that is not a usable identity
		// leaves the dead letter unattributed rather than guessed at.
		if tenant := m.Attributes[pubsubx.AttrTenantID]; telemetry.ValidIdentity(tenant) {
			d.TenantID = tenant
		}
		if batch := m.Attributes[pubsubx.AttrBatchID]; telemetry.ValidIdentity(batch) {
			d.BatchID = batch
		}
		d.PointCount = boundedInt(m.Attributes[pubsubx.AttrPointCount], maxDeclaredPoints)
		d.RawPreview, d.RawTruncated = rawPreview(m.Data)
		return d
	}

	d.Reason = store.DeadLetterDeliveryExhausted
	d.Detail = exhaustedDetail
	d.TenantID = envelope.TenantID
	d.BatchID = envelope.BatchID
	d.ReceivedAt = envelope.ReceivedAt.UTC()
	d.PointCount = len(envelope.Points)
	d.Metrics, d.MetricsTruncated = summarizeMetrics(envelope.Points)
	d.Sample = samplePoints(envelope.Points)
	d.Windows = windowStarts(envelope.Points, windowSize)
	for i := range envelope.Points {
		ts := envelope.Points[i].Timestamp.UTC()
		if d.OldestPoint.IsZero() || ts.Before(d.OldestPoint) {
			d.OldestPoint = ts
		}
		if ts.After(d.NewestPoint) {
			d.NewestPoint = ts
		}
	}
	return d
}

// sourcePublishTime is when the message was first published to the raw topic:
// the broker's own record when it supplies one, else the publisher's.
func sourcePublishTime(attrs map[string]string) time.Time {
	for _, key := range []string{attrSourcePublishTime, pubsubx.AttrPublishedAt} {
		if t, err := time.Parse(time.RFC3339Nano, attrs[key]); err == nil && !t.IsZero() {
			return t.UTC()
		}
	}
	return time.Time{}
}

// summarizeMetrics counts points per metric and kind, largest first, and
// reports whether the list was cut short.
func summarizeMetrics(points []pubsubx.EnvelopePoint) ([]store.DeadLetterMetric, bool) {
	type key struct{ metric, kind string }
	counts := make(map[key]int)
	for i := range points {
		counts[key{points[i].Metric, points[i].Kind}]++
	}

	metrics := make([]store.DeadLetterMetric, 0, len(counts))
	for k, n := range counts {
		metrics = append(metrics, store.DeadLetterMetric{Metric: k.metric, Kind: k.kind, Points: n})
	}
	// A total order, so the same batch always describes itself the same way.
	sort.Slice(metrics, func(i, j int) bool {
		a, b := metrics[i], metrics[j]
		if a.Points != b.Points {
			return a.Points > b.Points
		}
		if a.Metric != b.Metric {
			return a.Metric < b.Metric
		}
		return a.Kind < b.Kind
	})
	if len(metrics) > maxMetrics {
		return metrics[:maxMetrics], true
	}
	return metrics, false
}

// samplePoints keeps a prefix of the batch, bounded in count and in bytes.
func samplePoints(points []pubsubx.EnvelopePoint) []store.DeadLetterPoint {
	sample := make([]store.DeadLetterPoint, 0, min(len(points), maxSamplePoints))
	var size int
	for i := range points {
		if len(sample) == maxSamplePoints {
			break
		}
		point := store.DeadLetterPoint{
			Metric:    points[i].Metric,
			Kind:      points[i].Kind,
			Value:     points[i].Value,
			Timestamp: points[i].Timestamp.UTC(),
			Labels:    points[i].Labels,
		}
		if point.Labels == nil {
			point.Labels = map[string]string{}
		}
		encoded, err := json.Marshal(point)
		if err != nil {
			// A decoded envelope holds only finite numbers and strings, so
			// this cannot fail; if it ever does, the sample ends here.
			break
		}
		// The first point is always kept: one point is bounded well below the
		// budget by the envelope's own limits.
		if len(sample) > 0 && size+len(encoded) > maxSampleBytes {
			break
		}
		size += len(encoded)
		sample = append(sample, point)
	}
	return sample
}

// windowStarts returns the distinct windows the points fall into, ascending,
// computed as the aggregator computes them.
func windowStarts(points []pubsubx.EnvelopePoint, size time.Duration) []time.Time {
	seen := make(map[int64]time.Time)
	for i := range points {
		start := aggregate.WindowFor(points[i].Timestamp, size).Start
		seen[start.UnixNano()] = start
	}
	windows := make([]time.Time, 0, len(seen))
	for _, start := range seen {
		windows = append(windows, start.UTC())
	}
	sort.Slice(windows, func(i, j int) bool { return windows[i].Before(windows[j]) })
	return windows
}

// rawPreview keeps a readable prefix of a payload that did not decode, and
// reports whether the payload is longer than what was kept.
func rawPreview(data []byte) (string, bool) {
	cut := min(len(data), maxRawPreviewBytes)
	// Do not end on half a character.
	for cut > 0 && cut < len(data) && !utf8.RuneStart(data[cut]) {
		cut--
	}
	text := strings.Map(func(r rune) rune {
		if isControl(r) && r != '\n' && r != '\r' && r != '\t' {
			return utf8.RuneError
		}
		return r
	}, strings.ToValidUTF8(string(data[:cut]), string(utf8.RuneError)))

	// Replacing a byte with the replacement character makes the text longer,
	// so the bound is applied again to what will actually be stored.
	truncated := cut < len(data)
	if len(text) > maxRawPreviewBytes {
		end := maxRawPreviewBytes
		for end > 0 && !utf8.RuneStart(text[end]) {
			end--
		}
		text, truncated = text[:end], true
	}
	return text, truncated
}

// cleanText makes text from outside safe to store and show: valid UTF-8, no
// control characters -- PostgreSQL refuses a NUL outright -- and bounded.
func cleanText(s string, maxBytes int) string {
	s = strings.Map(func(r rune) rune {
		if isControl(r) {
			return -1
		}
		return r
	}, strings.ToValidUTF8(s, ""))
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func isControl(r rune) bool { return r < 0x20 || r == 0x7f }

// boundedInt parses a non-negative count, answering 0 for anything else.
func boundedInt(s string, limit int) int {
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 || n > limit {
		return 0
	}
	return n
}
