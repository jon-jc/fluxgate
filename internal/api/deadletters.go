package api

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/jon-jc/fluxgate/internal/auth"
	"github.com/jon-jc/fluxgate/internal/httpx"
	"github.com/jon-jc/fluxgate/internal/store"
)

// DeadLetterReader is the read side of the dead-letter index. It is an
// interface so the handlers can be tested without a database.
type DeadLetterReader interface {
	DeadLetters(ctx context.Context, tenantID string, f store.DeadLetterFilter) ([]store.DeadLetter, error)
	DeadLetter(ctx context.Context, tenantID, id string) (store.DeadLetter, bool, error)
	DeadLetterSummary(ctx context.Context, tenantID string) (store.DeadLetterSummary, error)
}

// Page bounds for a dead-letter listing.
const (
	deadLetterDefaultLimit = 50
	deadLetterMaxLimit     = 200
)

// PathDeadLetters is the dead-letter collection. A single dead letter lives
// directly beneath it.
const PathDeadLetters = "/v1/dead-letters"

// deadLetterIDPattern is the shape of every ID the index issues. Anything
// else cannot name a dead letter, so it is answered without a query.
var deadLetterIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

// deadLetter is a dead letter as the API describes it.
//
// Absent means unknown throughout: the broker does not always say how often
// it tried, and a payload that could not be read has no received time or
// point timestamps to report.
type deadLetter struct {
	ID     string `json:"id"`
	State  string `json:"state"`
	Reason string `json:"reason"`
	Detail string `json:"detail"`

	BatchID   string `json:"batch_id,omitempty"`
	RequestID string `json:"request_id,omitempty"`

	DeadLetteredAt time.Time  `json:"dead_lettered_at"`
	PublishedAt    *time.Time `json:"published_at,omitempty"`
	ReceivedAt     *time.Time `json:"received_at,omitempty"`
	ResolvedAt     *time.Time `json:"resolved_at,omitempty"`

	DeliveryAttempts int `json:"delivery_attempts,omitempty"`
	PayloadBytes     int `json:"payload_bytes"`
	Points           int `json:"points"`

	FirstPointAt *time.Time `json:"first_point_at,omitempty"`
	LastPointAt  *time.Time `json:"last_point_at,omitempty"`

	Windows          int `json:"windows"`
	WindowsCommitted int `json:"windows_committed"`

	Metrics          []store.DeadLetterMetric `json:"metrics"`
	MetricsTruncated bool                     `json:"metrics_truncated,omitempty"`
}

// deadLetterDetail adds what only a single dead letter's view needs.
type deadLetterDetail struct {
	deadLetter
	// Sample is a prefix of the batch's points, in the order they were sent.
	Sample []store.DeadLetterPoint `json:"sample"`
	// WindowList names every window the batch feeds and whether it is stored.
	WindowList []deadLetterWindow `json:"window_list"`
	// RawPreview is the start of a payload that could not be decoded.
	RawPreview   string `json:"raw_preview,omitempty"`
	RawTruncated bool   `json:"raw_truncated,omitempty"`
}

type deadLetterWindow struct {
	Start     time.Time `json:"start"`
	Committed bool      `json:"committed"`
}

type deadLetterSummary struct {
	Open           int64      `json:"open"`
	Resolved       int64      `json:"resolved"`
	OpenUnreadable int64      `json:"open_unreadable"`
	OpenPoints     int64      `json:"open_points"`
	NewestAt       *time.Time `json:"newest_at,omitempty"`
	OldestOpenAt   *time.Time `json:"oldest_open_at,omitempty"`
	CheckedAt      *time.Time `json:"checked_at,omitempty"`
}

type deadLetterPage struct {
	DeadLetters []deadLetter      `json:"dead_letters"`
	NextCursor  string            `json:"next_cursor,omitempty"`
	Summary     deadLetterSummary `json:"summary"`
}

// handleDeadLetters lists the caller's dead letters, newest first.
func handleDeadLetters(deps QueryDeps) httpx.Handler {
	return func(w http.ResponseWriter, r *http.Request) error {
		principal, ok := auth.PrincipalFromContext(r.Context())
		if !ok {
			return httpx.Internal(errors.New("dead-letter handler reached without authentication"))
		}

		params := r.URL.Query()
		filter := store.DeadLetterFilter{
			State: params.Get("state"),
			// One more than the page, to learn whether another follows
			// without a second query.
			Limit: min(parseLimit(r, deadLetterDefaultLimit), deadLetterMaxLimit) + 1,
		}
		if filter.State != "" && filter.State != store.DeadLetterOpen && filter.State != store.DeadLetterResolved {
			return httpx.Invalid("The request is not valid.", httpx.FieldError{
				Field: "state", Message: `must be "open" or "resolved"; omit it for both`,
			})
		}
		if raw := params.Get("cursor"); raw != "" {
			position, err := parseDeadLetterCursor(raw)
			if err != nil {
				return httpx.Invalid("The request is not valid.", httpx.FieldError{
					Field: "cursor", Message: "is not a cursor this API issued; omit it to start from the newest",
				})
			}
			filter.After = &position
		}

		// The tenant comes from the credential, never from a parameter.
		rows, err := deps.DeadLetters.DeadLetters(r.Context(), principal.TenantID, filter)
		if err != nil {
			return httpx.Internal(fmt.Errorf("list dead letters: %w", err))
		}
		summary, err := deps.DeadLetters.DeadLetterSummary(r.Context(), principal.TenantID)
		if err != nil {
			return httpx.Internal(fmt.Errorf("summarize dead letters: %w", err))
		}

		page := deadLetterPage{
			DeadLetters: make([]deadLetter, 0, len(rows)),
			Summary: deadLetterSummary{
				Open:           summary.Open,
				Resolved:       summary.Resolved,
				OpenUnreadable: summary.OpenUnreadable,
				OpenPoints:     summary.OpenPoints,
				NewestAt:       optionalTime(summary.Newest),
				OldestOpenAt:   optionalTime(summary.OldestOpen),
				CheckedAt:      optionalTime(summary.CheckedAt),
			},
		}
		if len(rows) == filter.Limit {
			rows = rows[:filter.Limit-1]
			last := rows[len(rows)-1]
			page.NextCursor = formatDeadLetterCursor(store.DeadLetterPosition{
				DeadLetteredAt: last.DeadLetteredAt, ID: last.ID,
			})
		}
		for i := range rows {
			page.DeadLetters = append(page.DeadLetters, describeDeadLetter(&rows[i]))
		}
		return httpx.WriteJSON(w, r, http.StatusOK, page)
	}
}

// handleDeadLetter reads one of the caller's dead letters in full.
func handleDeadLetter(deps QueryDeps) httpx.Handler {
	return func(w http.ResponseWriter, r *http.Request) error {
		principal, ok := auth.PrincipalFromContext(r.Context())
		if !ok {
			return httpx.Internal(errors.New("dead-letter handler reached without authentication"))
		}

		// Another tenant's dead letter and one that never existed are the same
		// answer, so an ID cannot be probed for.
		const missing = "No dead letter has that ID."
		id := r.PathValue("id")
		if !deadLetterIDPattern.MatchString(id) {
			return httpx.NotFound(missing)
		}
		d, found, err := deps.DeadLetters.DeadLetter(r.Context(), principal.TenantID, id)
		if err != nil {
			return httpx.Internal(fmt.Errorf("read dead letter: %w", err))
		}
		if !found {
			return httpx.NotFound(missing)
		}

		committed := make(map[int64]bool, len(d.Committed))
		for _, start := range d.Committed {
			committed[start.UnixMicro()] = true
		}
		detail := deadLetterDetail{
			deadLetter:   describeDeadLetter(&d),
			Sample:       d.Sample,
			WindowList:   make([]deadLetterWindow, 0, len(d.Windows)),
			RawPreview:   d.RawPreview,
			RawTruncated: d.RawTruncated,
		}
		if detail.Sample == nil {
			detail.Sample = []store.DeadLetterPoint{}
		}
		for _, start := range d.Windows {
			detail.WindowList = append(detail.WindowList, deadLetterWindow{
				Start: start.UTC(), Committed: committed[start.UnixMicro()],
			})
		}
		return httpx.WriteJSON(w, r, http.StatusOK, detail)
	}
}

func describeDeadLetter(d *store.DeadLetter) deadLetter {
	state := store.DeadLetterOpen
	if d.Resolved() {
		state = store.DeadLetterResolved
	}
	metrics := d.Metrics
	if metrics == nil {
		metrics = []store.DeadLetterMetric{}
	}
	return deadLetter{
		ID:               d.ID,
		State:            state,
		Reason:           d.Reason,
		Detail:           d.Detail,
		BatchID:          d.BatchID,
		RequestID:        d.RequestID,
		DeadLetteredAt:   d.DeadLetteredAt.UTC(),
		PublishedAt:      optionalTime(d.PublishedAt),
		ReceivedAt:       optionalTime(d.ReceivedAt),
		ResolvedAt:       optionalTime(d.ResolvedAt),
		DeliveryAttempts: d.DeliveryAttempts,
		PayloadBytes:     d.PayloadBytes,
		Points:           d.PointCount,
		FirstPointAt:     optionalTime(d.OldestPoint),
		LastPointAt:      optionalTime(d.NewestPoint),
		Windows:          d.WindowCount,
		WindowsCommitted: d.CommittedCount,
		Metrics:          metrics,
		MetricsTruncated: d.MetricsTruncated,
	}
}

func optionalTime(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	utc := t.UTC()
	return &utc
}

// A cursor is the position of the last row of a page: its time, to the
// microsecond PostgreSQL stores, and its ID to break ties. It carries no
// authority -- the tenant is always the credential's -- so it is encoded to be
// opaque, not to be secret.
func formatDeadLetterCursor(p store.DeadLetterPosition) string {
	return base64.RawURLEncoding.EncodeToString(
		[]byte(strconv.FormatInt(p.DeadLetteredAt.UnixMicro(), 10) + "." + p.ID))
}

func parseDeadLetterCursor(raw string) (store.DeadLetterPosition, error) {
	if len(raw) > 128 {
		return store.DeadLetterPosition{}, errors.New("cursor is too long")
	}
	decoded, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return store.DeadLetterPosition{}, err
	}
	micros, id, ok := strings.Cut(string(decoded), ".")
	if !ok || !deadLetterIDPattern.MatchString(id) {
		return store.DeadLetterPosition{}, errors.New("cursor is malformed")
	}
	at, err := strconv.ParseInt(micros, 10, 64)
	if err != nil {
		return store.DeadLetterPosition{}, err
	}
	return store.DeadLetterPosition{DeadLetteredAt: time.UnixMicro(at).UTC(), ID: id}, nil
}
