package resilience

import (
	"math/rand/v2"
	"testing"
	"time"
)

func TestBackoffCeilingDoublesAndCaps(t *testing.T) {
	b := Backoff{Base: 100 * time.Millisecond, Cap: time.Second}
	want := []time.Duration{100, 200, 400, 800, 1000, 1000}
	for i, w := range want {
		if got := b.Ceiling(i); got != w*time.Millisecond {
			t.Errorf("Ceiling(%d) = %v want %v", i, got, w*time.Millisecond)
		}
	}
	if b.Ceiling(500) != time.Second {
		t.Error("huge attempt must cap, not overflow")
	}
}

func TestBackoffFullJitterBounds(t *testing.T) {
	b := Backoff{Base: 50 * time.Millisecond, Cap: 2 * time.Second}
	for attempt := 0; attempt < 8; attempt++ {
		for i := 0; i < 200; i++ {
			d := b.Next(attempt)
			if d < 0 || d > b.Ceiling(attempt) {
				t.Fatalf("attempt %d: %v out of [0,%v]", attempt, d, b.Ceiling(attempt))
			}
		}
	}
	fixed := Backoff{Base: time.Second, Cap: time.Minute, Rand: func() float64 { return 0.5 }}
	if fixed.Next(2) != 2*time.Second {
		t.Fatalf("got %v", fixed.Next(2))
	}
}

func TestBreakerLifecycle(t *testing.T) {
	now := time.Unix(0, 0)
	var states []State
	b := &Breaker{Window: 10, MinCalls: 4, Threshold: 0.5, Cooldown: time.Second, HalfOpenProbes: 1,
		Now: func() time.Time { return now }, OnState: func(s State) { states = append(states, s) }}

	for i := 0; i < 3; i++ { // below MinCalls: stays closed
		if b.Allow() != nil {
			t.Fatal("should allow")
		}
		b.Record(false)
	}
	if b.State() != Closed {
		t.Fatal("below MinCalls must stay closed")
	}
	_ = b.Allow()
	b.Record(false) // 4/4 failures -> open
	if b.State() != Open || b.Allow() != ErrOpen {
		t.Fatal("expected open")
	}
	now = now.Add(time.Second)
	if b.State() != HalfOpen {
		t.Fatal("expected half-open after cooldown")
	}
	if b.Allow() != nil {
		t.Fatal("first probe allowed")
	}
	if b.Allow() != ErrOpen {
		t.Fatal("second concurrent probe must be rejected")
	}
	b.Record(false) // probe fails -> open again
	if b.State() != Open {
		t.Fatal("failed probe re-opens")
	}
	now = now.Add(time.Second)
	_ = b.Allow()
	b.Record(true)
	if b.State() != Closed {
		t.Fatal("successful probe closes")
	}
	want := []State{Open, HalfOpen, Open, HalfOpen, Closed}
	if len(states) != len(want) {
		t.Fatalf("transitions %v", states)
	}
	for i := range want {
		if states[i] != want[i] {
			t.Fatalf("transitions %v want %v", states, want)
		}
	}
}

func TestBreakerSlidingWindowForgets(t *testing.T) {
	b := &Breaker{Window: 4, MinCalls: 4, Threshold: 0.75, Cooldown: time.Second, HalfOpenProbes: 1}
	seq := []bool{false, false, true, true, true, true, false, false}
	for _, ok := range seq {
		if b.Allow() != nil {
			t.Fatal("should stay closed")
		}
		b.Record(ok)
	}
	if b.State() != Closed {
		t.Fatal("old failures must roll out of the window")
	}
}

// A 30% random failure rate is noise the retries absorb; the default breaker
// must not trip on it, but must trip quickly on a hard outage.
func TestDefaultBreakerIgnoresNoiseTripsOnOutage(t *testing.T) {
	now := time.Unix(0, 0)
	trips := 0
	b := NewBreaker(func(s State) {
		if s == Open {
			trips++
		}
	})
	b.Now = func() time.Time { return now }
	r := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < 200000; i++ {
		now = now.Add(2 * time.Millisecond)
		if b.Allow() == nil {
			b.Record(r.Float64() >= 0.3)
		}
	}
	if trips != 0 {
		t.Fatalf("tripped %d times on 30%% noise", trips)
	}
	calls := 0
	for b.State() == Closed {
		_ = b.Allow()
		b.Record(false)
		calls++
	}
	if calls > 70 { // window still holds the 30%-noise history
		t.Fatalf("took %d calls to detect an outage", calls)
	}
}
