package resilience

import (
	"errors"
	"sync"
	"time"
)

// State of a circuit breaker.
type State int

// Breaker states.
const (
	Closed State = iota
	Open
	HalfOpen
)

func (s State) String() string {
	return [...]string{"closed", "open", "half_open"}[s]
}

// ErrOpen is returned by Allow while the breaker is open.
var ErrOpen = errors.New("circuit open")

// Breaker opens when the failure ratio over the last Window calls reaches
// Threshold (with at least MinCalls observed). After Cooldown it lets
// HalfOpenProbes calls through; one success closes it, one failure re-opens.
// A vendor that is hard-down therefore costs us a probe every Cooldown instead
// of every request burning its full retry budget.
type Breaker struct {
	Window         int
	MinCalls       int
	Threshold      float64
	Cooldown       time.Duration
	HalfOpenProbes int
	OnState        func(State)
	Now            func() time.Time

	mu       sync.Mutex
	state    State
	ring     []bool // true = failure
	pos, n   int
	fails    int
	openedAt time.Time
	inflight int
}

// NewBreaker returns a breaker tuned to detect outages, not noise: 70% failures
// over the last 100 calls (at least 50 seen). The first tuning (60% over 50,
// min 20) tripped a few times per minute under a steady 30% random error rate;
// with three vendors that occasionally meant all three open at once.
func NewBreaker(onState func(State)) *Breaker {
	return &Breaker{Window: 100, MinCalls: 50, Threshold: 0.7, Cooldown: 5 * time.Second, HalfOpenProbes: 2, OnState: onState}
}

func (b *Breaker) now() time.Time {
	if b.Now != nil {
		return b.Now()
	}
	return time.Now()
}

// State returns the current state (advancing Open->HalfOpen if due).
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.tick()
	return b.state
}

func (b *Breaker) tick() {
	if b.state == Open && b.now().Sub(b.openedAt) >= b.Cooldown {
		b.set(HalfOpen)
		b.inflight = 0
	}
}

func (b *Breaker) set(s State) {
	if b.state == s {
		return
	}
	b.state = s
	if b.OnState != nil {
		b.OnState(s)
	}
}

// Allow reports whether a call may proceed. Callers that get nil must call
// Record exactly once.
func (b *Breaker) Allow() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.tick()
	switch b.state {
	case Open:
		return ErrOpen
	case HalfOpen:
		if b.inflight >= b.HalfOpenProbes {
			return ErrOpen
		}
		b.inflight++
	}
	return nil
}

// Record reports the outcome of an allowed call.
func (b *Breaker) Record(success bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ring == nil {
		b.ring = make([]bool, b.Window)
	}
	switch b.state {
	case HalfOpen:
		b.inflight--
		if success {
			b.reset()
			b.set(Closed)
		} else {
			b.trip()
		}
		return
	case Open:
		return // late result from before the trip
	}
	if b.n == b.Window {
		if b.ring[b.pos] {
			b.fails--
		}
	} else {
		b.n++
	}
	b.ring[b.pos] = !success
	if !success {
		b.fails++
	}
	b.pos = (b.pos + 1) % b.Window
	if b.n >= b.MinCalls && float64(b.fails)/float64(b.n) >= b.Threshold {
		b.trip()
	}
}

func (b *Breaker) trip() {
	b.openedAt = b.now()
	b.reset()
	b.set(Open)
}

func (b *Breaker) reset() {
	for i := range b.ring {
		b.ring[i] = false
	}
	b.pos, b.n, b.fails = 0, 0, 0
}
