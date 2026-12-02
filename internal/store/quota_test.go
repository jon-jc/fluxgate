package store_test

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The property everything above this table rests on: however many replicas
// lease concurrently, the bucket never grants more than it can emit -- and,
// so that the bound is not satisfied by a bucket that simply never refills,
// it grants close to what was within reach.
//
// What is within reach depends on the machine, and the test must not. Two
// things used to make it fail on a loaded runner with nothing wrong:
//
//   - A burst of 50 at 400 a second is an eighth of a second of refill. Any
//     pause longer than that, with every leaser waiting on the database,
//     refilled a bucket that was already full, and those tokens were gone.
//     The burst is now a second of refill, so a pause costs nothing.
//   - Leasers asking for one to seven tokens could ask for less in total than
//     the bucket emits. They now ask for five times as much, and the floor is
//     measured against what they asked for when that is the smaller amount: a
//     bucket that is not being drained grants everything asked of it.
//   - The floor counted what the bucket emitted up to the end of the test,
//     including after the last lease. Nothing emitted then can have been
//     granted, so it now counts up to the last time the bucket was asked.
func TestLeaseQuotaNeverGrantsMoreThanTheBucketEmits(t *testing.T) {
	db, tenant := openDB(t)
	ctx := context.Background()
	const (
		rate    = 400.0
		burst   = 400
		leasers = 32
	)

	// last is when the latest lease returned, as a duration since start.
	var granted, asked, last atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()
	deadline := start.Add(1500 * time.Millisecond)
	for w := range leasers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			want := 5 * (1 + w%7)
			for time.Now().Before(deadline) {
				g, err := db.LeaseQuota(ctx, tenant, want, rate, burst)
				if err != nil {
					t.Error(err)
					return
				}
				if g.Granted < 0 || g.Granted > want || g.Remaining < 0 {
					t.Errorf("impossible grant %+v for want %d", g, want)
					return
				}
				asked.Add(int64(want))
				granted.Add(int64(g.Granted))
				for at := int64(time.Since(start)); ; {
					seen := last.Load()
					if at <= seen || last.CompareAndSwap(seen, at) {
						break
					}
				}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()

	ceiling := float64(burst) + rate*elapsed
	got, demand := float64(granted.Load()), float64(asked.Load())
	if got > ceiling {
		t.Fatalf("granted %.0f tokens in %.3fs; the bucket can emit at most %.1f", got, elapsed, ceiling)
	}
	// A bucket that never refilled would grant its burst and stop. A run that
	// asked for little more than that, or stopped asking before the bucket had
	// emitted much more, could not tell the two apart.
	asking := time.Duration(last.Load()).Seconds()
	if demand <= 1.5*burst || asking < 0.5 {
		t.Fatalf("%d leasers asked for %.0f tokens, the last of them %.3fs in, against a burst of %d: too little to show whether the bucket refills",
			leasers, demand, asking, burst)
	}
	reach := math.Min(float64(burst)+rate*asking, demand)
	if got < 0.8*reach {
		t.Fatalf("granted only %.0f of %.1f within reach (asked for %.0f, the last time %.3fs in; could emit %.1f by the end): the bucket is not refilling",
			got, reach, demand, asking, ceiling)
	}
	t.Logf("granted %.0f of %.1f within reach (%.1f%%; asked for %.0f, could emit %.1f) across %d concurrent leasers",
		got, reach, 100*got/reach, demand, ceiling, leasers)
}

func TestLeaseQuotaStartsFullAndDoesNotBankPastBurst(t *testing.T) {
	db, tenant := openDB(t)
	ctx := context.Background()

	first, err := db.LeaseQuota(ctx, tenant, 1000, 1000, 50)
	if err != nil {
		t.Fatal(err)
	}
	if first.Granted != 50 {
		t.Fatalf("a new tenant's first lease granted %d, want its full burst of 50", first.Granted)
	}

	// Idle long enough to earn 300 tokens at this rate; the bucket holds 50.
	time.Sleep(300 * time.Millisecond)
	again, err := db.LeaseQuota(ctx, tenant, 1000, 1000, 50)
	if err != nil {
		t.Fatal(err)
	}
	if again.Granted != 50 {
		t.Fatalf("after idling, granted %d; burst caps it at 50", again.Granted)
	}
}

func TestLeaseQuotaTenantsAreIndependent(t *testing.T) {
	db, tenant := openDB(t)
	ctx := context.Background()
	other := tenant + "-other"

	// A token every hundred seconds: however long these three statements
	// take, the drained bucket has not earned one by the last.
	const rate = 0.01
	if g, err := db.LeaseQuota(ctx, tenant, 10, rate, 10); err != nil || g.Granted != 10 {
		t.Fatalf("drain: %+v %v", g, err)
	}
	if g, err := db.LeaseQuota(ctx, other, 10, rate, 10); err != nil || g.Granted != 10 {
		t.Fatalf("a drained tenant starved another: %+v %v", g, err)
	}
	if g, err := db.LeaseQuota(ctx, tenant, 10, rate, 10); err != nil || g.Granted != 0 {
		t.Fatalf("a drained bucket granted %+v (%v)", g, err)
	}
}
