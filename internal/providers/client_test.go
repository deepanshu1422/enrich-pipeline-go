package providers

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deepanshu1422/enrich-pipeline-go/internal/enrich"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/resilience"
)

func noSleep(context.Context, time.Duration) error { return nil }

func TestRetriesThenSucceeds(t *testing.T) {
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch n.Add(1) {
		case 1:
			w.WriteHeader(503)
		case 2:
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(429)
		default:
			_, _ = w.Write([]byte(`{"fields":{"title":"CTO"}}`))
		}
	}))
	defer srv.Close()
	c := New(Options{Name: "a", URL: srv.URL, RPS: 1000, Timeout: time.Second, Attempts: 3})
	c.sleep = noSleep
	r, err := c.Enrich(context.Background(), enrich.Input{Name: "x", CompanyDomain: "acme.com"})
	if err != nil || r.Fields["title"] != "CTO" || n.Load() != 3 {
		t.Fatalf("r=%v err=%v calls=%d", r, err, n.Load())
	}
}

func TestNotFoundAndNonRetryable(t *testing.T) {
	code := 404
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		w.WriteHeader(code)
	}))
	defer srv.Close()
	c := New(Options{Name: "a", URL: srv.URL, RPS: 1000, Timeout: time.Second, Attempts: 3})
	c.sleep = noSleep
	r, err := c.Enrich(context.Background(), enrich.Input{})
	if r != nil || err != nil {
		t.Fatalf("404 should be (nil,nil): %v %v", r, err)
	}
	code = 400
	n.Store(0)
	if _, err := c.Enrich(context.Background(), enrich.Input{}); err == nil || n.Load() != 1 {
		t.Fatalf("400 must not be retried: calls=%d err=%v", n.Load(), err)
	}
}

func TestBreakerOpensOnHardDownVendor(t *testing.T) {
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		w.WriteHeader(500)
	}))
	defer srv.Close()
	c := New(Options{Name: "down", URL: srv.URL, RPS: 10000, Timeout: time.Second, Attempts: 3})
	c.sleep = noSleep
	for i := 0; i < 20; i++ {
		_, _ = c.Enrich(context.Background(), enrich.Input{})
	}
	if c.Breaker().State() != resilience.Open {
		t.Fatalf("breaker should be open, calls=%d", n.Load())
	}
	before := n.Load()
	_, err := c.Enrich(context.Background(), enrich.Input{})
	if !errors.Is(err, resilience.ErrOpen) || n.Load() != before {
		t.Fatalf("open breaker must fail fast without calling vendor: %v", err)
	}
}
