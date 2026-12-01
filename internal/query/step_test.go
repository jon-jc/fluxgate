package query

import (
	"strings"
	"testing"
	"time"

	"github.com/jon-jc/fluxgate/internal/store"
)

func TestStepIsOptionalAndValidated(t *testing.T) {
	req, v := parse(Params{Metric: "m", From: "-1h"})
	if len(v) != 0 || req.Step != 0 {
		t.Fatalf("no step: %+v %v", req, v)
	}
	for _, raw := range []string{"0s", "-5m", "1.5s", "500ms", "25h", "five", "1d"} {
		if _, v := parse(Params{Metric: "m", From: "-1h", Step: raw}); !hasField(v, "step") {
			t.Errorf("step %q accepted", raw)
		}
	}
	for _, tc := range []struct {
		raw  string
		want time.Duration
	}{
		{"5m", 5 * time.Minute},
		{" 1h ", time.Hour}, // surrounding space is trimmed
		{"90s", 90 * time.Second},
		{"24h", 24 * time.Hour},
	} {
		if req, v := parse(Params{Metric: "m", From: "-1h", Step: tc.raw}); len(v) != 0 || req.Step != tc.want {
			t.Errorf("step %q: %v %v, want %s", tc.raw, req.Step, v, tc.want)
		}
	}
}

// Every problem at once, as for the rest of the query.
func TestStepViolationIsReportedWithTheOthers(t *testing.T) {
	_, v := parse(Params{From: "-1h", Aggregation: "median", Step: "soon"})
	if !hasField(v, "metric") || !hasField(v, "agg") || !hasField(v, "step") {
		t.Fatalf("violations = %s", fieldsOf(v))
	}
}

// The range is widened to whole buckets, so neither edge bucket is clipped -- a
// clipped bucket would report a partial sum and every chart would dip at both
// ends -- and the boundaries are the store's: multiples of the step since the
// epoch.
func TestStepAlignsTheRangeOutwardToEpochBoundaries(t *testing.T) {
	req, v := parse(Params{Metric: "m", From: "2026-09-03T10:07:30Z", To: "2026-09-03T11:52:10Z", Step: "15m"})
	if len(v) != 0 {
		t.Fatal(v)
	}
	if got, want := req.From, time.Date(2026, 9, 3, 10, 0, 0, 0, time.UTC); !got.Equal(want) {
		t.Errorf("from = %s, want %s", got, want)
	}
	if got, want := req.To, time.Date(2026, 9, 3, 12, 0, 0, 0, time.UTC); !got.Equal(want) {
		t.Errorf("to = %s, want %s", got, want)
	}
	// Already aligned: unchanged, not widened by a whole extra step.
	req, _ = parse(Params{Metric: "m", From: "2026-09-03T10:00:00Z", To: "2026-09-03T11:00:00Z", Step: "1h"})
	if !req.From.Equal(time.Date(2026, 9, 3, 10, 0, 0, 0, time.UTC)) || !req.To.Equal(time.Date(2026, 9, 3, 11, 0, 0, 0, time.UTC)) {
		t.Errorf("an aligned range moved: %s .. %s", req.From, req.To)
	}
}

// step=auto picks the finest readable step that keeps a series near AutoPoints,
// and never merges a short range more finely than the default window.
func TestAutoStepSizesItselfToTheRange(t *testing.T) {
	for span, want := range map[string]time.Duration{
		"-15m":  time.Minute,
		"-12h":  time.Minute,
		"-24h":  2 * time.Minute,
		"-168h": 15 * time.Minute,
		"-744h": 2 * time.Hour, // 744h / 720 points is just over 1h
	} {
		req, v := parse(Params{Metric: "m", From: span, Step: "AUTO"})
		if len(v) != 0 || req.Step != want {
			t.Errorf("auto over %s: %s %v, want %s", span, req.Step, v, want)
			continue
		}
		if points := req.To.Sub(req.From) / req.Step; points > AutoPoints+1 {
			t.Errorf("auto over %s gives %d points per series", span, points)
		}
	}
}

func TestFormatStepReadsLikeAPersonWroteIt(t *testing.T) {
	for d, want := range map[time.Duration]string{
		time.Minute: "1m", 5 * time.Minute: "5m", time.Hour: "1h", 90 * time.Second: "1m30s",
		90 * time.Minute: "1h30m", 24 * time.Hour: "24h", 45 * time.Second: "45s",
	} {
		if got := FormatStep(d); got != want {
			t.Errorf("FormatStep(%s) = %q, want %q", d, got, want)
		}
	}
}

func TestBuildEchoesTheStepAndWarnsWhenWindowsStraddle(t *testing.T) {
	req, _ := parse(Params{Metric: "m", From: "-1h", Step: "90s"})
	rows := []store.StoredRollup{
		{Kind: "gauge", LabelHash: "h", WindowStart: now.Add(-3 * time.Minute), Count: 1, Sum: 1},
		{Kind: "gauge", LabelHash: "h", WindowStart: now.Add(-90 * time.Second), Count: 1, Sum: 2,
			Straddles: true, StoredWindow: time.Minute},
	}
	result := Build(req, rows, DefaultLimits())
	if result.Step != "1m30s" {
		t.Errorf("step echoed as %q", result.Step)
	}
	if len(result.Warnings) != 1 || !strings.Contains(result.Warnings[0], "1m") ||
		!strings.Contains(result.Warnings[0], "multiple of 1m") {
		t.Fatalf("warnings = %q", result.Warnings)
	}

	aligned, _ := parse(Params{Metric: "m", From: "-1h", Step: "5m"})
	if result := Build(aligned, rows[:1], DefaultLimits()); len(result.Warnings) != 0 {
		t.Fatalf("an aligned read warned: %q", result.Warnings)
	}
	if result := Build(Request{Metric: "m", From: now.Add(-time.Hour), To: now}, rows[:1], DefaultLimits()); result.Step != "" {
		t.Fatalf("a read of stored windows echoed a step: %q", result.Step)
	}
}

// FuzzParseStep: whatever arrives as step, an accepted query has a step the
// store can bucket by -- a whole number of seconds within bounds -- and a range
// aligned to it, still starting before it ends.
func FuzzParseStep(f *testing.F) {
	for _, seed := range []string{"", "auto", "5m", "1h30m", "90s", "0s", "-1m", "1ns", "25h", "1e3s", "9223372036s"} {
		f.Add(seed, "-1h", "")
	}
	f.Add("15m", "2026-09-03T10:07:30Z", "2026-09-03T11:52:10Z")
	f.Fuzz(func(t *testing.T, step, from, to string) {
		req, violations := parse(Params{Metric: "m", From: from, To: to, Step: step})
		if len(violations) > 0 {
			return
		}
		if req.Step == 0 {
			return
		}
		if req.Step < time.Second || req.Step%time.Second != 0 || req.Step > MaxStep {
			t.Fatalf("accepted step %s", req.Step)
		}
		if req.From.UnixNano()%int64(req.Step) != 0 || req.To.UnixNano()%int64(req.Step) != 0 {
			t.Fatalf("range %s..%s is not aligned to %s", req.From, req.To, req.Step)
		}
		if !req.From.Before(req.To) {
			t.Fatalf("aligned range is empty: %s..%s", req.From, req.To)
		}
	})
}
