package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jon-jc/fluxgate/internal/store"
)

// fakeDeadLetters models the index faithfully enough to page through: rows
// belong to tenants, and a listing filters, orders and bounds as the store
// does.
type fakeDeadLetters struct {
	mu      sync.Mutex
	rows    []store.DeadLetter
	summary store.DeadLetterSummary
	err     error

	lists      int
	reads      int
	lastTenant string
	lastFilter store.DeadLetterFilter
}

func (f *fakeDeadLetters) DeadLetters(_ context.Context, tenantID string, filter store.DeadLetterFilter) ([]store.DeadLetter, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lists++
	f.lastTenant, f.lastFilter = tenantID, filter
	if f.err != nil {
		return nil, f.err
	}

	var out []store.DeadLetter
	for i := range f.rows {
		row := f.rows[i]
		if row.TenantID != tenantID {
			continue
		}
		if filter.State != "" && (filter.State == store.DeadLetterOpen) == row.Resolved() {
			continue
		}
		if after := filter.After; after != nil {
			if row.DeadLetteredAt.After(after.DeadLetteredAt) ||
				(row.DeadLetteredAt.Equal(after.DeadLetteredAt) && row.ID >= after.ID) {
				continue
			}
		}
		out = append(out, row)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].DeadLetteredAt.Equal(out[j].DeadLetteredAt) {
			return out[i].DeadLetteredAt.After(out[j].DeadLetteredAt)
		}
		return out[i].ID > out[j].ID
	})
	if len(out) > filter.Limit {
		out = out[:filter.Limit]
	}
	return out, nil
}

func (f *fakeDeadLetters) DeadLetter(_ context.Context, tenantID, id string) (store.DeadLetter, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads++
	f.lastTenant = tenantID
	if f.err != nil {
		return store.DeadLetter{}, false, f.err
	}
	for i := range f.rows {
		if f.rows[i].TenantID == tenantID && f.rows[i].ID == id {
			return f.rows[i], true, nil
		}
	}
	return store.DeadLetter{}, false, nil
}

func (f *fakeDeadLetters) DeadLetterSummary(_ context.Context, tenantID string) (store.DeadLetterSummary, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastTenant = tenantID
	return f.summary, f.err
}

func withDeadLetters(reader DeadLetterReader) func(*api2Config) {
	return func(c *api2Config) { c.deadLetters = reader }
}

// deadLetterID is a well-formed ID distinguished by n.
func deadLetterID(n int) string { return fmt.Sprintf("%032x", n) }

// sampleDeadLetter is a readable, open dead letter n seconds before queryNow.
func sampleDeadLetter(tenant string, n int) store.DeadLetter {
	at := queryNow.Add(-time.Duration(n) * time.Second)
	return store.DeadLetter{
		ID:               deadLetterID(n),
		MessageID:        fmt.Sprintf("message-%d", n),
		TenantID:         tenant,
		BatchID:          fmt.Sprintf("batch-%d", n),
		RequestID:        fmt.Sprintf("req-%d", n),
		Reason:           store.DeadLetterDeliveryExhausted,
		Detail:           "The payload is valid; every delivery attempt failed before its data could be committed.",
		DeliveryAttempts: 5,
		DeadLetteredAt:   at,
		PublishedAt:      at.Add(-30 * time.Second),
		ReceivedAt:       at.Add(-31 * time.Second),
		PayloadBytes:     2048,
		PointCount:       3,
		OldestPoint:      at.Add(-2 * time.Minute),
		NewestPoint:      at.Add(-time.Minute),
		Metrics:          []store.DeadLetterMetric{{Metric: "http.requests", Kind: "counter", Points: 3}},
		WindowCount:      2,
	}
}

type deadLetterListing struct {
	DeadLetters []map[string]any `json:"dead_letters"`
	NextCursor  string           `json:"next_cursor"`
	Summary     map[string]any   `json:"summary"`
}

func decodeListing(t *testing.T, rec *httptest.ResponseRecorder) deadLetterListing {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body)
	}
	var page deadLetterListing
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		t.Fatalf("decode listing: %v\n%s", err, rec.Body)
	}
	return page
}

func problemCode(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var problem struct {
		Code   string `json:"code"`
		Errors []struct {
			Field string `json:"field"`
		} `json:"errors"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &problem); err != nil {
		t.Fatalf("decode problem: %v\n%s", err, rec.Body)
	}
	if len(problem.Errors) > 0 {
		return problem.Code + ":" + problem.Errors[0].Field
	}
	return problem.Code
}

func TestDeadLettersAreScopedToTheCredentialsTenant(t *testing.T) {
	fake := &fakeDeadLetters{rows: []store.DeadLetter{
		sampleDeadLetter(testTenant, 1),
		sampleDeadLetter("another-tenant", 2),
		sampleDeadLetter(testTenant, 3),
	}}
	h := newQueryHarness(t, withDeadLetters(fake))

	// A tenant parameter is not an API; naming one changes nothing.
	page := decodeListing(t, h.get(t, "/v1/dead-letters?tenant=another-tenant&tenant_id=another-tenant"))
	if len(page.DeadLetters) != 2 {
		t.Fatalf("listed %d dead letters, want the caller's 2", len(page.DeadLetters))
	}
	for _, d := range page.DeadLetters {
		if d["id"] == deadLetterID(2) {
			t.Fatal("another tenant's dead letter was listed")
		}
	}
	if fake.lastTenant != testTenant {
		t.Errorf("the store was asked for tenant %q, want the credential's %q", fake.lastTenant, testTenant)
	}

	// Nor can another tenant's dead letter be read by its ID.
	if rec := h.get(t, "/v1/dead-letters/"+deadLetterID(2)); rec.Code != http.StatusNotFound {
		t.Fatalf("reading another tenant's dead letter: status %d, want 404", rec.Code)
	}
}

func TestDeadLettersPageThroughACursor(t *testing.T) {
	fake := &fakeDeadLetters{}
	for n := 1; n <= 5; n++ {
		fake.rows = append(fake.rows, sampleDeadLetter(testTenant, n))
	}
	// Two share an instant, so a page boundary falls inside a tie.
	fake.rows[2].DeadLetteredAt = fake.rows[1].DeadLetteredAt
	h := newQueryHarness(t, withDeadLetters(fake))

	var ids []string
	path := "/v1/dead-letters?limit=2"
	for pages := 0; ; pages++ {
		if pages > 5 {
			t.Fatal("paging did not terminate")
		}
		page := decodeListing(t, h.get(t, path))
		if len(page.DeadLetters) > 2 {
			t.Fatalf("a page of %d exceeded its limit of 2", len(page.DeadLetters))
		}
		for _, d := range page.DeadLetters {
			ids = append(ids, d["id"].(string))
		}
		if page.NextCursor == "" {
			break
		}
		path = "/v1/dead-letters?limit=2&cursor=" + page.NextCursor
	}

	want := []string{deadLetterID(1), deadLetterID(3), deadLetterID(2), deadLetterID(4), deadLetterID(5)}
	if fmt.Sprint(ids) != fmt.Sprint(want) {
		t.Fatalf("paged through %v, want every dead letter once, newest first: %v", ids, want)
	}

	// Exactly a page's worth is the whole list, not a page with another behind it.
	if page := decodeListing(t, h.get(t, "/v1/dead-letters?limit=5")); len(page.DeadLetters) != 5 || page.NextCursor != "" {
		t.Errorf("a full final page returned %d rows and cursor %q, want 5 and none", len(page.DeadLetters), page.NextCursor)
	}
}

func TestDeadLettersBoundTheirPageSize(t *testing.T) {
	fake := &fakeDeadLetters{}
	h := newQueryHarness(t, withDeadLetters(fake))

	// The store is asked for one more than the page, to see whether more follow.
	for query, want := range map[string]int{
		"":              deadLetterDefaultLimit + 1,
		"?limit=10":     11,
		"?limit=100000": deadLetterMaxLimit + 1,
		"?limit=abc":    deadLetterDefaultLimit + 1,
		"?limit=-5":     deadLetterDefaultLimit + 1,
	} {
		decodeListing(t, h.get(t, "/v1/dead-letters"+query))
		if fake.lastFilter.Limit != want {
			t.Errorf("%q asked the store for %d rows, want %d", query, fake.lastFilter.Limit, want)
		}
	}
}

func TestDeadLettersFilterByState(t *testing.T) {
	resolved := sampleDeadLetter(testTenant, 2)
	resolved.ResolvedAt = queryNow
	resolved.CommittedCount = 2
	fake := &fakeDeadLetters{rows: []store.DeadLetter{sampleDeadLetter(testTenant, 1), resolved}}
	h := newQueryHarness(t, withDeadLetters(fake))

	for state, wantID := range map[string]string{"open": deadLetterID(1), "resolved": deadLetterID(2)} {
		page := decodeListing(t, h.get(t, "/v1/dead-letters?state="+state))
		if len(page.DeadLetters) != 1 || page.DeadLetters[0]["id"] != wantID || page.DeadLetters[0]["state"] != state {
			t.Errorf("state=%s listed %v", state, page.DeadLetters)
		}
	}

	rec := h.get(t, "/v1/dead-letters?state=lost")
	if rec.Code != http.StatusUnprocessableEntity || problemCode(t, rec) != "validation_failed:state" {
		t.Errorf("an unknown state: status %d, problem %q", rec.Code, problemCode(t, rec))
	}
}

func TestDeadLettersRejectACursorTheyDidNotIssue(t *testing.T) {
	fake := &fakeDeadLetters{}
	h := newQueryHarness(t, withDeadLetters(fake))

	encode := func(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }
	for name, cursor := range map[string]string{
		"not base64":       "!!!",
		"no separator":     encode("1700000000000000"),
		"not a time":       encode("soon." + deadLetterID(1)),
		"not an id":        encode("1700000000000000.DROP TABLE dead_letters"),
		"a short id":       encode("1700000000000000.abc"),
		"longer than any":  strings.Repeat("A", 200),
		"an sql fragment":  "'; --",
		"a padded variant": encode("1700000000000000."+deadLetterID(1)) + "==",
	} {
		t.Run(name, func(t *testing.T) {
			before := fake.lists
			rec := h.get(t, "/v1/dead-letters?cursor="+url.QueryEscape(cursor))
			if rec.Code != http.StatusUnprocessableEntity || problemCode(t, rec) != "validation_failed:cursor" {
				t.Fatalf("status %d, problem %q, want a 422 naming the cursor", rec.Code, problemCode(t, rec))
			}
			if fake.lists != before {
				t.Error("an invalid cursor reached the store")
			}
		})
	}

	// A cursor round-trips to the position it was made from, to the microsecond.
	position := store.DeadLetterPosition{
		DeadLetteredAt: time.Date(2026, 11, 3, 12, 0, 0, 123_456_000, time.UTC), ID: deadLetterID(7),
	}
	parsed, err := parseDeadLetterCursor(formatDeadLetterCursor(position))
	if err != nil || !parsed.DeadLetteredAt.Equal(position.DeadLetteredAt) || parsed.ID != position.ID {
		t.Errorf("cursor round trip = %+v, %v, want %+v", parsed, err, position)
	}
}

func TestDeadLetterListingShape(t *testing.T) {
	open := sampleDeadLetter(testTenant, 1)
	open.CommittedCount = 1

	unreadable := store.DeadLetter{
		ID: deadLetterID(2), MessageID: "m", TenantID: testTenant,
		Reason: store.DeadLetterInvalidEnvelope, Detail: `unsupported schema version "2"`,
		DeadLetteredAt: queryNow.Add(-2 * time.Second), PayloadBytes: 17,
	}
	fake := &fakeDeadLetters{
		rows: []store.DeadLetter{open, unreadable},
		summary: store.DeadLetterSummary{
			Open: 2, Resolved: 4, OpenUnreadable: 1, OpenPoints: 3,
			Newest: open.DeadLetteredAt, OldestOpen: unreadable.DeadLetteredAt, CheckedAt: queryNow,
		},
	}
	h := newQueryHarness(t, withDeadLetters(fake))
	page := decodeListing(t, h.get(t, "/v1/dead-letters"))

	first := page.DeadLetters[0]
	for field, want := range map[string]any{
		"id": deadLetterID(1), "state": "open", "reason": "delivery_exhausted",
		"batch_id": "batch-1", "request_id": "req-1",
		"dead_lettered_at": "2026-09-03T11:59:59Z", "published_at": "2026-09-03T11:59:29Z",
		"received_at": "2026-09-03T11:59:28Z", "first_point_at": "2026-09-03T11:57:59Z",
		"last_point_at":     "2026-09-03T11:58:59Z",
		"delivery_attempts": 5.0, "payload_bytes": 2048.0, "points": 3.0,
		"windows": 2.0, "windows_committed": 1.0,
	} {
		if first[field] != want {
			t.Errorf("%s = %v, want %v", field, first[field], want)
		}
	}
	if _, present := first["resolved_at"]; present {
		t.Error("an open dead letter reported a resolved_at")
	}
	// A listing stays light: the sample and window list belong to the detail.
	for _, field := range []string{"sample", "window_list", "raw_preview", "tenant_id", "message_id", "source_subscription"} {
		if _, present := first[field]; present {
			t.Errorf("a listing carried %q", field)
		}
	}

	// What is not known is absent, not zero or empty.
	second := page.DeadLetters[1]
	for _, field := range []string{"batch_id", "request_id", "published_at", "received_at", "delivery_attempts", "first_point_at", "last_point_at"} {
		if _, present := second[field]; present {
			t.Errorf("an unreadable dead letter reported %q = %v, which nothing knows", field, second[field])
		}
	}
	if metrics, ok := second["metrics"].([]any); !ok || len(metrics) != 0 {
		t.Errorf("metrics = %v, want an empty list a client can iterate", second["metrics"])
	}
	if second["reason"] != "invalid_envelope" || second["detail"] != `unsupported schema version "2"` || second["points"] != 0.0 {
		t.Errorf("unreadable dead letter = %v", second)
	}

	for field, want := range map[string]any{
		"open": 2.0, "resolved": 4.0, "open_unreadable": 1.0, "open_points": 3.0,
		"newest_at": "2026-09-03T11:59:59Z", "oldest_open_at": "2026-09-03T11:59:58Z",
		"checked_at": "2026-09-03T12:00:00Z",
	} {
		if page.Summary[field] != want {
			t.Errorf("summary.%s = %v, want %v", field, page.Summary[field], want)
		}
	}
}

func TestDeadLetterSummaryOmitsWhatHasNeverHappened(t *testing.T) {
	h := newQueryHarness(t, withDeadLetters(&fakeDeadLetters{}))
	rec := h.get(t, "/v1/dead-letters")
	page := decodeListing(t, rec)

	if !strings.Contains(rec.Body.String(), `"dead_letters":[]`) {
		t.Errorf("an empty listing must be an empty array, got %s", rec.Body)
	}
	if page.Summary["open"] != 0.0 || page.Summary["resolved"] != 0.0 {
		t.Errorf("summary = %v", page.Summary)
	}
	// No checked_at is how a client tells an index nothing feeds from one
	// that looked and found nothing.
	for _, field := range []string{"checked_at", "newest_at", "oldest_open_at"} {
		if _, present := page.Summary[field]; present {
			t.Errorf("summary carried %q for an index that has never run", field)
		}
	}
}

func TestDeadLetterDetail(t *testing.T) {
	d := sampleDeadLetter(testTenant, 1)
	first, second := queryNow.Add(-3*time.Minute), queryNow.Add(-2*time.Minute)
	d.Windows = []time.Time{first, second}
	d.Committed = []time.Time{second}
	d.CommittedCount = 1
	d.Sample = []store.DeadLetterPoint{{
		Metric: "http.requests", Kind: "counter", Value: 2, Timestamp: first,
		Labels: map[string]string{"route": "/checkout"},
	}}

	unreadable := store.DeadLetter{
		ID: deadLetterID(2), MessageID: "m", TenantID: testTenant,
		Reason: store.DeadLetterInvalidEnvelope, Detail: "decode envelope: unexpected end of JSON input",
		DeadLetteredAt: queryNow, PayloadBytes: 5000, RawPreview: `{"schema_version":`, RawTruncated: true,
	}
	fake := &fakeDeadLetters{rows: []store.DeadLetter{d, unreadable}}
	h := newQueryHarness(t, withDeadLetters(fake))

	var got struct {
		ID         string `json:"id"`
		State      string `json:"state"`
		Windows    int    `json:"windows"`
		WindowList []struct {
			Start     time.Time `json:"start"`
			Committed bool      `json:"committed"`
		} `json:"window_list"`
		Sample []struct {
			Metric string            `json:"metric"`
			Value  float64           `json:"value"`
			Labels map[string]string `json:"labels"`
		} `json:"sample"`
		RawPreview   *string `json:"raw_preview"`
		RawTruncated bool    `json:"raw_truncated"`
	}
	rec := h.get(t, "/v1/dead-letters/"+d.ID)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body)
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.ID != d.ID || got.State != "open" || got.Windows != 2 {
		t.Errorf("detail = %+v", got)
	}
	if len(got.WindowList) != 2 || got.WindowList[0].Committed || !got.WindowList[1].Committed ||
		!got.WindowList[0].Start.Equal(first) {
		t.Errorf("window list = %+v, want the first missing and the second stored", got.WindowList)
	}
	if len(got.Sample) != 1 || got.Sample[0].Metric != "http.requests" || got.Sample[0].Labels["route"] != "/checkout" {
		t.Errorf("sample = %+v", got.Sample)
	}
	if got.RawPreview != nil {
		t.Errorf("a readable dead letter carried a raw preview %q", *got.RawPreview)
	}

	rec = h.get(t, "/v1/dead-letters/"+unreadable.ID)
	body := rec.Body.String()
	if rec.Code != http.StatusOK || !strings.Contains(body, `"raw_preview":"{\"schema_version\":"`) ||
		!strings.Contains(body, `"raw_truncated":true`) ||
		!strings.Contains(body, `"sample":[]`) || !strings.Contains(body, `"window_list":[]`) {
		t.Errorf("unreadable detail: status %d, body %s", rec.Code, body)
	}
}

func TestDeadLetterThatDoesNotExistIsNotFound(t *testing.T) {
	fake := &fakeDeadLetters{rows: []store.DeadLetter{sampleDeadLetter(testTenant, 1)}}
	h := newQueryHarness(t, withDeadLetters(fake))

	rec := h.get(t, "/v1/dead-letters/"+deadLetterID(99))
	if rec.Code != http.StatusNotFound || problemCode(t, rec) != "not_found" {
		t.Fatalf("an unknown ID: status %d, problem %q", rec.Code, problemCode(t, rec))
	}
	missing := rec.Body.String()

	// An ID the index could not have issued is answered without a query, and
	// in the same words, so nothing distinguishes it from one that is absent.
	for _, id := range []string{"1", "DROP%20TABLE", strings.Repeat("a", 31), strings.Repeat("a", 33), strings.Repeat("G", 32), strings.ToUpper(deadLetterID(0xabcdef))} {
		before := fake.reads
		rec := h.get(t, "/v1/dead-letters/"+id)
		if rec.Code != http.StatusNotFound || problemCode(t, rec) != "not_found" {
			t.Errorf("%q: status %d, problem %q, want 404", id, rec.Code, problemCode(t, rec))
		}
		if fake.reads != before {
			t.Errorf("%q reached the store", id)
		}
		if detailOf(t, rec.Body.String()) != detailOf(t, missing) {
			t.Errorf("%q was answered differently from an absent ID", id)
		}
	}
}

func detailOf(t *testing.T, body string) string {
	t.Helper()
	var problem struct {
		Detail string `json:"detail"`
	}
	if err := json.Unmarshal([]byte(body), &problem); err != nil {
		t.Fatalf("decode problem: %v\n%s", err, body)
	}
	return problem.Detail
}

func TestDeadLettersRequireAuthentication(t *testing.T) {
	fake := &fakeDeadLetters{rows: []store.DeadLetter{sampleDeadLetter(testTenant, 1)}}
	h := newQueryHarness(t, withDeadLetters(fake))

	for _, path := range []string{"/v1/dead-letters", "/v1/dead-letters/" + deadLetterID(1)} {
		rec := httptest.NewRecorder()
		h.router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, http.NoBody))
		if rec.Code != http.StatusUnauthorized {
			t.Errorf("%s without a credential: status %d, want 401", path, rec.Code)
		}
	}
	if fake.lists != 0 || fake.reads != 0 {
		t.Error("an unauthenticated request reached the store")
	}
}

func TestDeadLetterStoreFailureIsInternalAndSaysNothing(t *testing.T) {
	fake := &fakeDeadLetters{err: errors.New(`pq: relation "dead_letters" does not exist`)}
	h := newQueryHarness(t, withDeadLetters(fake))

	for _, path := range []string{"/v1/dead-letters", "/v1/dead-letters/" + deadLetterID(1)} {
		rec := h.get(t, path)
		if rec.Code != http.StatusInternalServerError || problemCode(t, rec) != "internal_error" {
			t.Errorf("%s: status %d, problem %q", path, rec.Code, problemCode(t, rec))
		}
		if strings.Contains(rec.Body.String(), "relation") {
			t.Errorf("%s leaked the storage error: %s", path, rec.Body)
		}
	}
}

func TestDeadLetterRoutesAreReadOnly(t *testing.T) {
	h := newQueryHarness(t, withDeadLetters(&fakeDeadLetters{}))
	for _, method := range []string{http.MethodPost, http.MethodDelete, http.MethodPut} {
		for _, path := range []string{"/v1/dead-letters", "/v1/dead-letters/" + deadLetterID(1)} {
			r := httptest.NewRequest(method, path, http.NoBody)
			r.Header.Set("Authorization", "Bearer "+testToken)
			rec := httptest.NewRecorder()
			h.router.ServeHTTP(rec, r)
			if rec.Code != http.StatusMethodNotAllowed {
				t.Errorf("%s %s: status %d, want 405", method, path, rec.Code)
			}
		}
	}
}
