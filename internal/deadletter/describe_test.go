package deadletter

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/jon-jc/fluxgate/internal/pubsubx"
	"github.com/jon-jc/fluxgate/internal/store"
	"github.com/jon-jc/fluxgate/internal/telemetry"
)

var (
	// A window boundary, so offsets from it name windows unambiguously.
	windowBase   = time.Date(2026, 11, 3, 12, 0, 0, 0, time.UTC)
	deadLettered = time.Date(2026, 11, 3, 12, 5, 0, 0, time.UTC)
)

func point(metric string, kind telemetry.Kind, value float64, offset time.Duration) telemetry.Point {
	return telemetry.Point{Metric: metric, Kind: kind, Value: value, Timestamp: windowBase.Add(offset)}
}

// encode returns the payload the ingest API would publish for these points.
func encode(t testing.TB, tenant, batch string, points ...telemetry.Point) []byte {
	t.Helper()
	data, err := pubsubx.NewEnvelope(telemetry.Batch{
		ID: batch, TenantID: tenant, ReceivedAt: windowBase.Add(-time.Second), Points: points,
	}).Encode()
	if err != nil {
		t.Fatalf("encode envelope: %v", err)
	}
	return data
}

// forwarded dresses a payload as the broker forwards it to a dead-letter topic.
func forwarded(data []byte, attrs map[string]string) pubsubx.RawMessage {
	all := map[string]string{
		attrSourceDeliveryCount: "5",
		attrSourceSubscription:  "telemetry-aggregator",
		attrSourcePublishTime:   "2026-11-03T12:04:10.25Z",
	}
	for k, v := range attrs {
		all[k] = v
	}
	return pubsubx.RawMessage{ID: "42", Data: data, Attributes: all, PublishTime: deadLettered}
}

func TestDescribeReadablePayload(t *testing.T) {
	data := encode(t, "acme", "batch-1",
		point("http.requests", telemetry.KindCounter, 1, 0),
		point("http.requests", telemetry.KindCounter, 2, 30*time.Second),
		point("http.requests", telemetry.KindCounter, 3, 61*time.Second),
		point("queue.depth", telemetry.KindGauge, 7, 125*time.Second),
	)
	// The attributes name another tenant and batch. The body is what would
	// have been aggregated, so the body is what the entry describes.
	d := Describe(forwarded(data, map[string]string{
		pubsubx.AttrTenantID:  "someone-else",
		pubsubx.AttrBatchID:   "another-batch",
		pubsubx.AttrRequestID: "req-9",
	}), time.Minute)

	if d.Reason != store.DeadLetterDeliveryExhausted || d.Detail != exhaustedDetail {
		t.Errorf("reason = %q, detail = %q", d.Reason, d.Detail)
	}
	if d.TenantID != "acme" || d.BatchID != "batch-1" || d.RequestID != "req-9" {
		t.Errorf("identity = %q/%q/%q, want the envelope's tenant and batch", d.TenantID, d.BatchID, d.RequestID)
	}
	if d.MessageID != "42" || d.ID != ID("42", deadLettered) || !d.DeadLetteredAt.Equal(deadLettered) {
		t.Errorf("message identity = %q/%q at %s", d.MessageID, d.ID, d.DeadLetteredAt)
	}
	if d.DeliveryAttempts != 5 || d.SourceSubscription != "telemetry-aggregator" {
		t.Errorf("attempts = %d from %q", d.DeliveryAttempts, d.SourceSubscription)
	}
	if want := time.Date(2026, 11, 3, 12, 4, 10, 250_000_000, time.UTC); !d.PublishedAt.Equal(want) {
		t.Errorf("published at %s, want the broker's record %s", d.PublishedAt, want)
	}
	if !d.ReceivedAt.Equal(windowBase.Add(-time.Second)) {
		t.Errorf("received at %s", d.ReceivedAt)
	}
	if d.PayloadBytes != len(data) || d.PointCount != 4 {
		t.Errorf("payload %d bytes, %d points", d.PayloadBytes, d.PointCount)
	}
	if !d.OldestPoint.Equal(windowBase) || !d.NewestPoint.Equal(windowBase.Add(125*time.Second)) {
		t.Errorf("points span %s to %s", d.OldestPoint, d.NewestPoint)
	}

	wantMetrics := []store.DeadLetterMetric{
		{Metric: "http.requests", Kind: "counter", Points: 3},
		{Metric: "queue.depth", Kind: "gauge", Points: 1},
	}
	if fmt.Sprint(d.Metrics) != fmt.Sprint(wantMetrics) || d.MetricsTruncated {
		t.Errorf("metrics = %+v (truncated %v), want %+v", d.Metrics, d.MetricsTruncated, wantMetrics)
	}

	// Three one-minute windows, named as the aggregator names them.
	wantWindows := []time.Time{windowBase, windowBase.Add(time.Minute), windowBase.Add(2 * time.Minute)}
	if fmt.Sprint(d.Windows) != fmt.Sprint(wantWindows) {
		t.Errorf("windows = %v, want %v", d.Windows, wantWindows)
	}
	if got := Describe(forwarded(data, nil), 10*time.Second).Windows; len(got) != 4 {
		t.Errorf("with ten-second windows the batch feeds %d, want 4", len(got))
	}

	if len(d.Sample) != 4 || d.Sample[3].Metric != "queue.depth" || d.Sample[3].Value != 7 || d.Sample[0].Labels == nil {
		t.Errorf("sample = %+v", d.Sample)
	}
	if d.RawPreview != "" || d.RawTruncated {
		t.Errorf("a readable payload kept a raw preview: %q", d.RawPreview)
	}
}

func TestDescribeUnreadablePayload(t *testing.T) {
	for name, tc := range map[string]struct {
		body       string
		wantDetail string
	}{
		"not json":               {`not json at all`, "decode envelope"},
		"newer schema":           {`{"schema_version":"2","batch_id":"b","tenant_id":"acme","received_at":"2026-11-03T12:00:00Z","points":[{"metric":"m","kind":"gauge","value":1,"timestamp":"2026-11-03T12:00:00Z"}]}`, `unsupported schema version "2"`},
		"a point lost its value": {`{"schema_version":"1","batch_id":"b","tenant_id":"acme","received_at":"2026-11-03T12:00:00Z","points":[{"metric":"m","kind":"gauge","timestamp":"2026-11-03T12:00:00Z"}]}`, "point 0 is missing value"},
		"no points":              {`{"schema_version":"1","batch_id":"b","tenant_id":"acme","received_at":"2026-11-03T12:00:00Z","points":[]}`, "must contain 1 to"},
	} {
		t.Run(name, func(t *testing.T) {
			d := Describe(forwarded([]byte(tc.body), map[string]string{
				pubsubx.AttrTenantID:   "acme",
				pubsubx.AttrBatchID:    "batch-7",
				pubsubx.AttrPointCount: "200",
			}), time.Minute)

			if d.Reason != store.DeadLetterInvalidEnvelope {
				t.Fatalf("reason = %q, want %q", d.Reason, store.DeadLetterInvalidEnvelope)
			}
			if !strings.Contains(d.Detail, tc.wantDetail) || strings.Contains(d.Detail, "permanent:") {
				t.Errorf("detail = %q, want it to contain %q without the internal prefix", d.Detail, tc.wantDetail)
			}
			// Attribution falls back to what the publisher declared.
			if d.TenantID != "acme" || d.BatchID != "batch-7" || d.PointCount != 200 {
				t.Errorf("attribution = %q/%q with %d points, want the attributes'", d.TenantID, d.BatchID, d.PointCount)
			}
			if d.RawPreview != tc.body || d.RawTruncated {
				t.Errorf("raw preview = %q (truncated %v)", d.RawPreview, d.RawTruncated)
			}
			// Nothing about its contents is claimed.
			if len(d.Windows) != 0 || len(d.Sample) != 0 || len(d.Metrics) != 0 || !d.ReceivedAt.IsZero() {
				t.Errorf("an unreadable payload was described as carrying windows, points or metrics: %+v", d)
			}
		})
	}
}

func TestDescribeLeavesUnusableAttributionOut(t *testing.T) {
	for name, attrs := range map[string]map[string]string{
		"absent":             {},
		"padded":             {pubsubx.AttrTenantID: " acme", pubsubx.AttrBatchID: "b "},
		"control characters": {pubsubx.AttrTenantID: "ac\x00me", pubsubx.AttrBatchID: "b\n1"},
		"not utf-8":          {pubsubx.AttrTenantID: "ac\xffme", pubsubx.AttrBatchID: "\xfe"},
		"too long":           {pubsubx.AttrTenantID: strings.Repeat("t", 256), pubsubx.AttrBatchID: strings.Repeat("b", 256)},
	} {
		t.Run(name, func(t *testing.T) {
			d := Describe(forwarded([]byte("garbage"), attrs), time.Minute)
			if d.TenantID != "" || d.BatchID != "" {
				t.Errorf("attributed to %q/%q from attributes that are not identities", d.TenantID, d.BatchID)
			}
		})
	}
}

func TestDescribeToleratesMissingAndHostileBrokerAttributes(t *testing.T) {
	data := encode(t, "acme", "batch-1", point("m", telemetry.KindGauge, 1, 0))

	bare := Describe(pubsubx.RawMessage{ID: "1", Data: data, PublishTime: deadLettered}, time.Minute)
	if bare.DeliveryAttempts != 0 || bare.SourceSubscription != "" || !bare.PublishedAt.IsZero() || bare.RequestID != "" {
		t.Errorf("with no attributes: %+v", bare)
	}

	// The publisher's own stamp stands in when the broker's is missing.
	fallback := Describe(pubsubx.RawMessage{ID: "1", Data: data, PublishTime: deadLettered,
		Attributes: map[string]string{pubsubx.AttrPublishedAt: "2026-11-03T12:03:00Z"}}, time.Minute)
	if want := time.Date(2026, 11, 3, 12, 3, 0, 0, time.UTC); !fallback.PublishedAt.Equal(want) {
		t.Errorf("published at %s, want the publisher's stamp %s", fallback.PublishedAt, want)
	}

	hostile := Describe(forwarded(data, map[string]string{
		attrSourceDeliveryCount: "-3",
		attrSourcePublishTime:   "yesterday",
		attrSourceSubscription:  "sub\x00\x1b[31m" + strings.Repeat("s", 400),
		pubsubx.AttrRequestID:   "req\r\n\x00\xff" + strings.Repeat("r", 400),
	}), time.Minute)
	if hostile.DeliveryAttempts != 0 || !hostile.PublishedAt.IsZero() {
		t.Errorf("attempts = %d, published = %s from unparseable attributes", hostile.DeliveryAttempts, hostile.PublishedAt)
	}
	for name, text := range map[string]string{"subscription": hostile.SourceSubscription, "request id": hostile.RequestID} {
		if len(text) > maxAttributeBytes || !storable(text) || strings.ContainsAny(text, "\r\n\x1b") {
			t.Errorf("%s = %q: not bounded, storable text", name, text)
		}
	}
	if !strings.HasPrefix(hostile.RequestID, "reqrrr") {
		t.Errorf("request id = %q, want the control characters dropped and the rest kept", hostile.RequestID)
	}
}

func TestDescribeBoundsWhatItKeeps(t *testing.T) {
	// Forty metrics with distinct counts, and labels at the envelope's limits.
	labels := make(map[string]string, 20)
	for i := range 20 {
		labels[fmt.Sprintf("label_%02d", i)] = strings.Repeat("v", 256)
	}
	var points []telemetry.Point
	for m := range 40 {
		for range m + 1 {
			p := point(fmt.Sprintf("metric.%02d", m), telemetry.KindGauge, 1, 0)
			p.Labels = labels
			points = append(points, p)
		}
	}
	d := Describe(forwarded(encode(t, "acme", "big", points...), nil), time.Minute)

	if len(d.Metrics) != maxMetrics || !d.MetricsTruncated {
		t.Fatalf("kept %d metrics (truncated %v), want %d and a truncation flag", len(d.Metrics), d.MetricsTruncated, maxMetrics)
	}
	if d.Metrics[0].Metric != "metric.39" || d.Metrics[0].Points != 40 || d.Metrics[maxMetrics-1].Points != 21 {
		t.Errorf("metrics are not the largest first: %+v ... %+v", d.Metrics[0], d.Metrics[maxMetrics-1])
	}
	if d.PointCount != len(points) {
		t.Errorf("point count = %d, want every point counted (%d) even though few are kept", d.PointCount, len(points))
	}
	encoded, err := json.Marshal(d.Sample)
	if err != nil {
		t.Fatal(err)
	}
	if len(d.Sample) == 0 || len(d.Sample) > maxSamplePoints || len(encoded) > maxSampleBytes+len(d.Sample)+2 {
		t.Errorf("sample holds %d points in %d bytes, want at most %d points and about %d bytes",
			len(d.Sample), len(encoded), maxSamplePoints, maxSampleBytes)
	}
	// Points this large exhaust the byte budget before the count.
	if len(d.Sample) >= maxSamplePoints {
		t.Errorf("sample of %d large points was bounded by count alone", len(d.Sample))
	}

	// Small points are bounded by count instead.
	small := make([]telemetry.Point, 500)
	for i := range small {
		small[i] = point("m", telemetry.KindCounter, 1, 0)
	}
	if got := Describe(forwarded(encode(t, "acme", "many", small...), nil), time.Minute); len(got.Sample) != maxSamplePoints {
		t.Errorf("sample of small points holds %d, want %d", len(got.Sample), maxSamplePoints)
	}
}

func TestRawPreviewIsBoundedReadableAndStorable(t *testing.T) {
	// Longer than the bound, with a multi-byte character straddling it.
	body := strings.Repeat("a", maxRawPreviewBytes-1) + "é" + strings.Repeat("b", 50)
	text, truncated := rawPreview([]byte(body))
	if !truncated || len(text) != maxRawPreviewBytes-1 || !utf8.ValidString(text) {
		t.Errorf("preview is %d bytes (truncated %v), want it cut before the split character", len(text), truncated)
	}

	text, truncated = rawPreview([]byte("line one\n\tline two\x00\x1b[31m\xff end"))
	if truncated || !storable(text) || strings.Contains(text, "\x1b") {
		t.Errorf("preview = %q (truncated %v), want control bytes replaced", text, truncated)
	}
	if !strings.HasPrefix(text, "line one\n\tline two") || !strings.HasSuffix(text, " end") {
		t.Errorf("preview = %q, want the readable text and its line breaks kept", text)
	}

	if text, truncated = rawPreview(nil); text != "" || truncated {
		t.Errorf("empty payload previewed as %q (truncated %v)", text, truncated)
	}
}

func TestIDIsStableAcrossRedeliveryAndDistinctAcrossBrokers(t *testing.T) {
	id := ID("7", deadLettered)
	if len(id) != 32 || strings.Trim(id, "0123456789abcdef") != "" {
		t.Fatalf("id = %q, want 32 hexadecimal characters", id)
	}
	if id != ID("7", deadLettered.In(time.FixedZone("x", 3600))) {
		t.Error("the same instant in another zone produced a different id")
	}
	// An emulator that restarts issues the same message IDs again.
	if id == ID("7", deadLettered.Add(time.Nanosecond)) {
		t.Error("the same message ID at another time collided")
	}
	if id == ID("8", deadLettered) {
		t.Error("different message IDs collided")
	}
	// The separator keeps ("1", t) apart from ("10", t') whatever the digits.
	if ID("1", time.Unix(0, 23)) == ID("12", time.Unix(0, 3)) {
		t.Error("id and time ran together")
	}
}

// storable reports whether PostgreSQL will accept the text as it is.
func storable(s string) bool { return utf8.ValidString(s) && !strings.ContainsRune(s, 0) }

// FuzzDescribe feeds the recorder what it exists to read: bytes that already
// failed somewhere. Whatever arrives, the entry must be storable and bounded,
// because an entry that cannot be written is redelivered forever.
func FuzzDescribe(f *testing.F) {
	valid, err := pubsubx.NewEnvelope(telemetry.Batch{
		ID: "b", TenantID: "acme", ReceivedAt: windowBase,
		Points: []telemetry.Point{{Metric: "m", Kind: telemetry.KindGauge, Value: 1, Timestamp: windowBase}},
	}).Encode()
	if err != nil {
		f.Fatal(err)
	}
	f.Add(valid, "acme", "b", "req", "5", "2026-11-03T12:04:10Z")
	f.Add([]byte("not json"), "acme", "", "", "", "")
	f.Add([]byte{0xff, 0x00, 0x1b}, "ac\x00me", "\xff", "r\nq", "-1", "nope")
	f.Add([]byte(`{"schema_version":"2"}`), " padded ", "b", "", "99999999999", "")
	f.Add([]byte(strings.Repeat("é", 2000)), "", "", "", "", "")

	f.Fuzz(func(t *testing.T, data []byte, tenant, batch, request, attempts, published string) {
		d := Describe(pubsubx.RawMessage{
			ID: "1", Data: data, PublishTime: deadLettered,
			Attributes: map[string]string{
				pubsubx.AttrTenantID:    tenant,
				pubsubx.AttrBatchID:     batch,
				pubsubx.AttrRequestID:   request,
				attrSourceDeliveryCount: attempts,
				attrSourcePublishTime:   published,
				attrSourceSubscription:  request,
			},
		}, time.Minute)

		for name, text := range map[string]string{
			"tenant": d.TenantID, "batch": d.BatchID, "request": d.RequestID, "detail": d.Detail,
			"subscription": d.SourceSubscription, "preview": d.RawPreview,
		} {
			if !storable(text) {
				t.Fatalf("%s = %q cannot be stored", name, text)
			}
		}
		if len(d.Detail) > maxDetailBytes || len(d.RequestID) > maxAttributeBytes ||
			len(d.SourceSubscription) > maxAttributeBytes || len(d.RawPreview) > maxRawPreviewBytes {
			t.Fatalf("an unbounded field: detail %d, request %d, subscription %d, preview %d bytes",
				len(d.Detail), len(d.RequestID), len(d.SourceSubscription), len(d.RawPreview))
		}
		if len(d.Metrics) > maxMetrics || len(d.Sample) > maxSamplePoints {
			t.Fatalf("kept %d metrics and %d sampled points", len(d.Metrics), len(d.Sample))
		}
		if d.DeliveryAttempts < 0 || d.PointCount < 0 || d.PayloadBytes != len(data) {
			t.Fatalf("counts: attempts %d, points %d, bytes %d of %d", d.DeliveryAttempts, d.PointCount, d.PayloadBytes, len(data))
		}

		switch d.Reason {
		case store.DeadLetterDeliveryExhausted:
			// Readable: attributed by its body, and it feeds at least one window.
			if d.TenantID == "" || d.BatchID == "" || len(d.Windows) == 0 || len(d.Sample) == 0 || d.PointCount == 0 {
				t.Fatalf("a readable payload is missing its description: %+v", d)
			}
			for i := 1; i < len(d.Windows); i++ {
				if !d.Windows[i-1].Before(d.Windows[i]) {
					t.Fatalf("windows are not distinct and ascending: %v", d.Windows)
				}
			}
		case store.DeadLetterInvalidEnvelope:
			if len(d.Windows) != 0 || len(d.Sample) != 0 || len(d.Metrics) != 0 || d.Detail == "" {
				t.Fatalf("an unreadable payload claims contents or gives no reason: %+v", d)
			}
			if d.TenantID != "" && !telemetry.ValidIdentity(d.TenantID) {
				t.Fatalf("attributed to %q, which is not an identity", d.TenantID)
			}
		default:
			t.Fatalf("unknown reason %q", d.Reason)
		}
	})
}
