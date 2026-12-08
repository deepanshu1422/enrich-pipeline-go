// Package providers is the client side of a data vendor: HTTP call wrapped in
// a client-side token bucket, a circuit breaker and bounded retries.
package providers

import (
	"bytes"
	"context"
	"io"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"golang.org/x/time/rate"

	"github.com/deepanshu1422/enrich-pipeline-go/internal/enrich"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/obs"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/resilience"
)

// Client calls one vendor.
type Client struct {
	name     string
	url      string
	http     *http.Client
	limiter  *rate.Limiter
	breaker  *resilience.Breaker
	backoff  resilience.Backoff
	attempts int
	sleep    func(context.Context, time.Duration) error
}

// Options configure a Client.
type Options struct {
	Name     string
	URL      string // e.g. http://mockproviders:9000/vendors/a/enrich
	RPS      float64
	Burst    int
	Timeout  time.Duration
	Attempts int
	HTTP     *http.Client
}

// New builds a client with its own limiter and breaker.
func New(o Options) *Client {
	if o.Attempts <= 0 {
		o.Attempts = 3
	}
	if o.Burst <= 0 {
		o.Burst = max(1, int(o.RPS/10))
	}
	hc := o.HTTP
	if hc == nil {
		hc = &http.Client{Timeout: o.Timeout, Transport: &http.Transport{
			MaxIdleConns: 512, MaxIdleConnsPerHost: 512, IdleConnTimeout: 90 * time.Second,
		}}
	}
	name := o.Name
	obs.BreakerState.WithLabelValues(name).Set(0)
	obs.InitProvider(name)
	return &Client{
		name: name, url: o.URL, http: hc,
		limiter:  rate.NewLimiter(rate.Limit(o.RPS), o.Burst),
		breaker:  resilience.NewBreaker(func(s resilience.State) { obs.BreakerState.WithLabelValues(name).Set(float64(s)) }),
		backoff:  resilience.Backoff{Base: 50 * time.Millisecond, Cap: 2 * time.Second},
		attempts: o.Attempts,
		sleep:    sleepCtx,
	}
}

// Name implements enrich.Provider.
func (c *Client) Name() string { return c.name }

// Breaker exposes the breaker (tests).
func (c *Client) Breaker() *resilience.Breaker { return c.breaker }

type retryable struct {
	err        error
	retryAfter time.Duration
}

func (r *retryable) Error() string { return r.err.Error() }
func (r *retryable) Unwrap() error { return r.err }

// Enrich implements enrich.Provider. 404 => (nil,nil). 429/5xx/timeouts are
// retried with full-jitter backoff (honouring Retry-After); 4xx are not.
func (c *Client) Enrich(ctx context.Context, in enrich.Input) (*enrich.ProviderResult, error) {
	ctx, span := otel.Tracer("providers").Start(ctx, "vendor."+c.name)
	defer span.End()
	var last error
	for attempt := 0; attempt < c.attempts; attempt++ {
		if attempt > 0 {
			obs.ProviderRetries.WithLabelValues(c.name).Inc()
			d := c.backoff.Next(attempt - 1)
			var r *retryable
			if errors.As(last, &r) && r.retryAfter > d {
				d = r.retryAfter
			}
			if err := c.sleep(ctx, d); err != nil {
				return nil, err
			}
		}
		if err := c.breaker.Allow(); err != nil {
			obs.ProviderRequests.WithLabelValues(c.name, "circuit_open").Inc()
			span.SetAttributes(attribute.Bool("circuit_open", true))
			return nil, err // fail fast; the waterfall moves to the next vendor
		}
		res, err := c.once(ctx, in)
		var r *retryable
		isRate := errors.As(err, &r) && errors.Is(r.err, errRateLimited)
		// 429 is the vendor protecting itself, not the vendor being broken:
		// it should slow us down, not trip the breaker.
		if !isRate {
			c.breaker.Record(err == nil || !errors.As(err, &r))
		} else {
			c.breaker.Record(true)
		}
		if err == nil {
			span.SetAttributes(attribute.Int("attempts", attempt+1))
			return res, nil
		}
		last = err
		if !errors.As(err, &r) {
			break // non-retryable
		}
	}
	span.RecordError(last)
	span.SetStatus(codes.Error, last.Error())
	return nil, fmt.Errorf("%s: %w", c.name, last)
}

var errRateLimited = errors.New("rate limited")

func (c *Client) once(ctx context.Context, in enrich.Input) (*enrich.ProviderResult, error) {
	t0 := time.Now()
	if err := c.limiter.Wait(ctx); err != nil {
		return nil, err
	}
	obs.ProviderRateWait.WithLabelValues(c.name).Observe(time.Since(t0).Seconds())

	body, _ := json.Marshal(in)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	otel.GetTextMapPropagator().Inject(ctx, propagationHeader(req.Header))
	start := time.Now()
	resp, err := c.http.Do(req)
	obs.ProviderLatency.WithLabelValues(c.name).Observe(time.Since(start).Seconds())
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		obs.ProviderRequests.WithLabelValues(c.name, "timeout").Inc()
		return nil, &retryable{err: err}
	}
	defer func() {
		// Drain before close so the keep-alive connection is reused. Without
		// this every 5xx/429 dropped its TCP connection; at 30% errors the
		// workers ran out of ephemeral ports in ~55 s (see README).
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		_ = resp.Body.Close()
	}()
	switch {
	case resp.StatusCode == http.StatusOK:
		var out struct {
			Fields map[string]string `json:"fields"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			obs.ProviderRequests.WithLabelValues(c.name, "error").Inc()
			return nil, &retryable{err: fmt.Errorf("decode: %w", err)}
		}
		obs.ProviderRequests.WithLabelValues(c.name, "ok").Inc()
		return &enrich.ProviderResult{Provider: c.name, Fields: out.Fields}, nil
	case resp.StatusCode == http.StatusNotFound:
		obs.ProviderRequests.WithLabelValues(c.name, "not_found").Inc()
		return nil, nil
	case resp.StatusCode == http.StatusTooManyRequests:
		obs.ProviderRequests.WithLabelValues(c.name, "rate_limited").Inc()
		ra, _ := strconv.Atoi(resp.Header.Get("Retry-After"))
		return nil, &retryable{err: errRateLimited, retryAfter: time.Duration(ra) * time.Second}
	case resp.StatusCode >= 500:
		obs.ProviderRequests.WithLabelValues(c.name, "error").Inc()
		return nil, &retryable{err: fmt.Errorf("status %d", resp.StatusCode)}
	default:
		obs.ProviderRequests.WithLabelValues(c.name, "error").Inc()
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}
}

type propagationHeader http.Header

func (h propagationHeader) Get(k string) string { return http.Header(h).Get(k) }
func (h propagationHeader) Set(k, v string)     { http.Header(h).Set(k, v) }
func (h propagationHeader) Keys() []string {
	out := make([]string, 0, len(h))
	for k := range h {
		out = append(out, k)
	}
	return out
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
