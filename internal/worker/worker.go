// Package worker consumes enrichment jobs with a bounded pool.
package worker

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/deepanshu1422/enrich-pipeline-go/internal/enrich"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/obs"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/queue"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/store"
)

// Config tunes the worker.
type Config struct {
	Consumer    string
	Concurrency int
	MaxAttempts int
	JobTimeout  time.Duration
	ReclaimIdle time.Duration // how long an unacked message sits before another consumer takes it (also the retry delay); must exceed JobTimeout+2s
	SweepEvery  time.Duration
	SweepAge    time.Duration
	MinConf     float64
	DefaultCC   string
	Trust       map[string]float64
	// ChaosSkipAck simulates a crash after the DB write but before XACK
	// (probability 0..1). The message is redelivered and must be a no-op.
	ChaosSkipAck float64
}

// Worker ties the queue, store and providers together.
type Worker struct {
	cfg       Config
	q         *queue.Queue
	st        *store.Store
	providers []enrich.Provider
	tracer    trace.Tracer
}

// New creates a worker.
func New(cfg Config, q *queue.Queue, st *store.Store, providers []enrich.Provider) *Worker {
	return &Worker{cfg: cfg, q: q, st: st, providers: providers, tracer: otel.Tracer("worker")}
}

// Run blocks until ctx is cancelled, then drains in-flight jobs. Jobs that
// do not finish are simply left unacked; another consumer reclaims them.
func (w *Worker) Run(ctx context.Context) error {
	if err := w.q.EnsureGroup(ctx); err != nil {
		return err
	}
	slots := make(chan struct{}, w.cfg.Concurrency)
	var wg sync.WaitGroup
	// Jobs get their own context so that SIGTERM stops *fetching* immediately
	// but lets in-flight jobs finish their DB write + ack (bounded by JobTimeout).
	jobCtx, cancelJobs := context.WithCancel(context.Background())
	defer cancelJobs()

	dispatch := func(msgs []queue.Msg, reclaimed bool) {
		for _, m := range msgs {
			slots <- struct{}{}
			wg.Add(1)
			if reclaimed {
				obs.Redeliveries.Inc()
			}
			go func(m queue.Msg) {
				defer func() { <-slots; wg.Done() }()
				obs.InFlight.Inc()
				defer obs.InFlight.Dec()
				w.handle(jobCtx, m)
			}(m)
		}
	}

	go w.statsLoop(ctx)
	go w.sweepLoop(ctx)

	lastReclaim := time.Time{}
	cursor := "0-0"      // XAUTOCLAIM scan position in the pending list
	reclaimMore := false // last scan did not finish the pending list
	for ctx.Err() == nil {
		free := cap(slots) - len(slots)
		if free == 0 {
			select {
			case <-ctx.Done():
			case <-time.After(5 * time.Millisecond):
			}
			continue
		}
		// Reclaim on a timer, and keep going while the scan has not wrapped.
		// The first version restarted every scan at 0-0 once per
		// ReclaimIdle/2. After a 20 s vendor stall parked ~12k jobs in the
		// pending list, recovery was capped at ~40 jobs/s, which turned a
		// 20 s incident into a 4-minute tail.
		if reclaimMore || time.Since(lastReclaim) > w.cfg.ReclaimIdle/2 {
			lastReclaim = time.Now()
			msgs, next, err := w.q.Reclaim(ctx, w.cfg.Consumer, w.cfg.ReclaimIdle, cursor, free)
			if err != nil && ctx.Err() == nil {
				slog.Warn("reclaim", "err", err)
			}
			cursor = next
			reclaimMore = next != "0-0" || len(msgs) == free
			dispatch(msgs, true)
			free = cap(slots) - len(slots)
			if free == 0 {
				continue
			}
		}
		block := time.Second
		if reclaimMore {
			block = 20 * time.Millisecond // don't park on XREADGROUP while the PEL has work
		}
		msgs, err := w.q.Read(ctx, w.cfg.Consumer, free, block)
		if err != nil {
			if ctx.Err() == nil {
				slog.Warn("read", "err", err)
				time.Sleep(500 * time.Millisecond)
			}
			continue
		}
		dispatch(msgs, false)
	}
	slog.Info("draining in-flight jobs", "inflight", len(slots))
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(w.cfg.JobTimeout + 2*time.Second):
		slog.Warn("drain timeout; unacked jobs will be reclaimed by peers")
	}
	return nil
}

func (w *Worker) handle(parent context.Context, m queue.Msg) {
	ctx := obs.Extract(parent, m.Trace)
	ctx, span := w.tracer.Start(ctx, "enrich.job", trace.WithAttributes(attribute.String("contact.id", m.ContactID), attribute.String("msg.id", m.ID)))
	defer span.End()
	ctx, cancel := context.WithTimeout(ctx, w.cfg.JobTimeout)
	defer cancel()

	id, err := uuid.Parse(m.ContactID)
	if err != nil {
		_ = w.q.DeadLetter(ctx, m, "bad contact id")
		obs.Processed.WithLabelValues("dead").Inc()
		return
	}
	start := time.Now()
	job, err := w.st.Claim(ctx, id, w.cfg.JobTimeout+2*time.Second)
	if errors.Is(err, store.ErrBusy) {
		obs.Processed.WithLabelValues("busy").Inc()
		return // unacked on purpose; see store.ErrBusy
	}
	if errors.Is(err, store.ErrNotClaimable) {
		// Duplicate delivery of something already finished: ack and move on.
		obs.Processed.WithLabelValues("dedup_skip").Inc()
		span.SetAttributes(attribute.Bool("dedup_skip", true))
		_ = w.q.Ack(ctx, m.ID)
		return
	}
	if err != nil {
		slog.Warn("claim", "id", id, "err", err)
		obs.Processed.WithLabelValues("retry").Inc()
		return // leave unacked -> reclaimed later
	}
	span.SetAttributes(attribute.Int("attempt", job.Attempts))
	if job.Attempts > w.cfg.MaxAttempts {
		w.dead(ctx, m, id, "max attempts exceeded")
		return
	}

	out, err := enrich.Waterfall(ctx, w.providers, job.Input, w.cfg.Trust, w.cfg.MinConf, w.cfg.DefaultCC)
	for _, p := range out.Called {
		obs.ProviderUsed.WithLabelValues(p).Inc()
	}
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		_ = w.st.RecordFailure(context.WithoutCancel(ctx), id, err.Error())
		if job.Attempts >= w.cfg.MaxAttempts {
			w.dead(ctx, m, id, err.Error())
			return
		}
		obs.Processed.WithLabelValues("retry").Inc()
		return // unacked: XAUTOCLAIM redelivers after ReclaimIdle
	}
	procMS := int(time.Since(start).Milliseconds())
	applied, err := w.st.SaveResult(context.WithoutCancel(ctx), id, out.Contact, procMS)
	if err != nil {
		slog.Warn("save", "id", id, "err", err)
		obs.Processed.WithLabelValues("retry").Inc()
		return
	}
	if applied {
		outcome := "enriched"
		if out.Contact.Partial {
			outcome = "partial"
		}
		obs.Processed.WithLabelValues(outcome).Inc()
		obs.ProcessingSeconds.Observe(time.Since(start).Seconds())
		obs.EndToEndSeconds.WithLabelValues("enriched").Observe(time.Since(job.CreatedAt).Seconds())
		obs.Confidence.Observe(out.Contact.Confidence)
	} else {
		obs.Processed.WithLabelValues("dedup_skip").Inc() // lost a race with a redelivered copy
	}
	span.SetAttributes(attribute.Float64("confidence", out.Contact.Confidence), attribute.StringSlice("providers", out.Called))
	if w.cfg.ChaosSkipAck > 0 && rand.Float64() < w.cfg.ChaosSkipAck {
		span.SetAttributes(attribute.Bool("chaos.skip_ack", true))
		return
	}
	if err := w.q.Ack(context.WithoutCancel(ctx), m.ID); err != nil {
		slog.Warn("ack", "err", err) // redelivery is harmless
	}
}

func (w *Worker) dead(ctx context.Context, m queue.Msg, id uuid.UUID, reason string) {
	ctx = context.WithoutCancel(ctx)
	if err := w.st.MarkDead(ctx, id, reason); err != nil {
		slog.Warn("mark dead", "err", err)
		return
	}
	if err := w.q.DeadLetter(ctx, m, reason); err != nil {
		slog.Warn("dlq", "err", err)
	}
	obs.Processed.WithLabelValues("dead").Inc()
}

func (w *Worker) statsLoop(ctx context.Context) {
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			b, p, d, err := w.q.Stats(ctx)
			if err == nil {
				obs.QueueBacklog.Set(float64(b))
				obs.QueuePending.Set(float64(p))
				obs.DLQLength.Set(float64(d))
			}
		}
	}
}

// sweepLoop re-enqueues contacts Postgres says are unfinished but that have
// not been touched for SweepAge. Only the advisory-lock holder sweeps.
func (w *Worker) sweepLoop(ctx context.Context) {
	t := time.NewTicker(w.cfg.SweepEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		ok, release, err := w.st.TryLeaderLock(ctx, 727002)
		if err != nil || !ok {
			continue
		}
		backlog, pending, _, qerr := w.q.Stats(ctx)
		drained := qerr == nil && backlog == 0 && pending == 0
		ids, err := w.st.StaleForSweep(ctx, w.cfg.SweepAge, drained, 5000)
		if err == nil && len(ids) > 0 {
			strs := make([]string, len(ids))
			for i, id := range ids {
				strs[i] = id.String()
			}
			if err := w.q.Enqueue(ctx, strs, nil); err == nil {
				_ = w.st.MarkEnqueued(ctx, ids)
				slog.Info("sweeper re-enqueued stale contacts", "n", len(ids))
			}
		}
		release()
	}
}

// Jitter returns d +/- 20% (exported for cmd use).
func Jitter(d time.Duration) time.Duration {
	return time.Duration(float64(d) * (0.8 + 0.4*rand.Float64()))
}
