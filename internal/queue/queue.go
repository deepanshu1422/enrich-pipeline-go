// Package queue implements the job queue on Redis Streams with a consumer
// group: at-least-once delivery, a pending-entries list (PEL) that remembers
// every unacked message, XAUTOCLAIM to steal work from dead consumers, and a
// dead-letter stream.
package queue

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// Queue is a stream + consumer group + DLQ stream.
type Queue struct {
	R      *redis.Client
	Stream string
	Group  string
	DLQ    string
}

// Msg is one delivered message.
type Msg struct {
	ID        string
	ContactID string
	Trace     map[string]string
}

// New builds a Queue.
func New(r *redis.Client, stream, group string) *Queue {
	return &Queue{R: r, Stream: stream, Group: group, DLQ: stream + ":dlq"}
}

// EnsureGroup creates the stream and group if missing.
func (q *Queue) EnsureGroup(ctx context.Context) error {
	err := q.R.XGroupCreateMkStream(ctx, q.Stream, q.Group, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return err
	}
	return nil
}

// Enqueue XADDs one message per contact in a single pipeline round trip.
func (q *Queue) Enqueue(ctx context.Context, contactIDs []string, trace map[string]string) error {
	if len(contactIDs) == 0 {
		return nil
	}
	tp := trace["traceparent"]
	const chunk = 1000
	for i := 0; i < len(contactIDs); i += chunk {
		end := min(i+chunk, len(contactIDs))
		pipe := q.R.Pipeline()
		for _, id := range contactIDs[i:end] {
			pipe.XAdd(ctx, &redis.XAddArgs{Stream: q.Stream, Values: []any{"c", id, "tp", tp}})
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return err
		}
	}
	return nil
}

func toMsgs(xs []redis.XMessage) []Msg {
	out := make([]Msg, 0, len(xs))
	for _, x := range xs {
		m := Msg{ID: x.ID, Trace: map[string]string{}}
		if v, ok := x.Values["c"].(string); ok {
			m.ContactID = v
		}
		if v, ok := x.Values["tp"].(string); ok && v != "" {
			m.Trace["traceparent"] = v
		}
		out = append(out, m)
	}
	return out
}

// Read fetches up to count new messages for consumer, blocking up to block.
// The caller only asks for as many as it has free worker slots: that is the
// backpressure - unclaimed work stays in Redis, not in process memory.
func (q *Queue) Read(ctx context.Context, consumer string, count int, block time.Duration) ([]Msg, error) {
	res, err := q.R.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: q.Group, Consumer: consumer, Streams: []string{q.Stream, ">"}, Count: int64(count), Block: block,
	}).Result()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if len(res) == 0 {
		return nil, nil
	}
	return toMsgs(res[0].Messages), nil
}

// Reclaim transfers messages idle for longer than minIdle (their consumer
// crashed, hung, or deliberately left them for retry) to consumer, scanning
// the pending list from cursor start. It returns the cursor to continue from;
// "0-0" means the scan wrapped around. Callers must follow the cursor:
// XAUTOCLAIM only examines about 10*count entries per call, so always
// restarting at 0-0 with a small count can keep re-scanning a head of
// in-flight entries and return nothing while thousands are eligible.
func (q *Queue) Reclaim(ctx context.Context, consumer string, minIdle time.Duration, start string, count int) ([]Msg, string, error) {
	if start == "" {
		start = "0-0"
	}
	msgs, next, err := q.R.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream: q.Stream, Group: q.Group, Consumer: consumer, MinIdle: minIdle, Start: start, Count: int64(count),
	}).Result()
	if err != nil {
		return nil, "0-0", err
	}
	return toMsgs(msgs), next, nil
}

// Ack acknowledges and deletes processed messages so XLEN == backlog.
func (q *Queue) Ack(ctx context.Context, ids ...string) error {
	if len(ids) == 0 {
		return nil
	}
	pipe := q.R.Pipeline()
	pipe.XAck(ctx, q.Stream, q.Group, ids...)
	pipe.XDel(ctx, q.Stream, ids...)
	_, err := pipe.Exec(ctx)
	return err
}

// DeadLetter copies a message to the DLQ with a reason and acks the original.
func (q *Queue) DeadLetter(ctx context.Context, m Msg, reason string) error {
	pipe := q.R.TxPipeline()
	pipe.XAdd(ctx, &redis.XAddArgs{Stream: q.DLQ, Values: []any{"c", m.ContactID, "reason", reason, "orig", m.ID}})
	pipe.XAck(ctx, q.Stream, q.Group, m.ID)
	pipe.XDel(ctx, q.Stream, m.ID)
	_, err := pipe.Exec(ctx)
	return err
}

// Stats returns stream length, pending count and DLQ length.
func (q *Queue) Stats(ctx context.Context) (backlog, pending, dlq int64, err error) {
	pipe := q.R.Pipeline()
	l := pipe.XLen(ctx, q.Stream)
	p := pipe.XPending(ctx, q.Stream, q.Group)
	d := pipe.XLen(ctx, q.DLQ)
	_, err = pipe.Exec(ctx)
	if err != nil && !errors.Is(err, redis.Nil) {
		return 0, 0, 0, err
	}
	if pr, e := p.Result(); e == nil {
		pending = pr.Count
	}
	return l.Val(), pending, d.Val(), nil
}
