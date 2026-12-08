// Package obs wires Prometheus metrics and OpenTelemetry tracing.
package obs

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Latency buckets from 5 ms to ~10 min (end-to-end includes queueing).
var latencyBuckets = []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 20, 30, 60, 120, 300, 600}

// Metrics shared by all binaries (each binary only touches its own).
var (
	HTTPDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "http_server_duration_seconds", Help: "HTTP handler latency.",
		Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5},
	}, []string{"route", "code"})

	ContactsAccepted = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "enrich_contacts_accepted_total", Help: "Rows received by the API, by result.",
	}, []string{"result"}) // new|duplicate|rejected

	QueueBacklog = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "enrich_queue_backlog", Help: "Messages in the stream not yet acked (undelivered + pending).",
	})
	QueuePending = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "enrich_queue_pending", Help: "Messages delivered to a consumer but not yet acked.",
	})
	DLQLength = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "enrich_dlq_length", Help: "Messages in the dead-letter stream.",
	})

	Processed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "enrich_jobs_total", Help: "Job outcomes.",
	}, []string{"outcome"}) // enriched|partial|retry|dead|dedup_skip|busy
	ProcessingSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "enrich_processing_seconds", Help: "Worker time per job (waterfall + write).", Buckets: latencyBuckets,
	})
	EndToEndSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "enrich_end_to_end_seconds", Help: "Time from API accept to stage completion.", Buckets: latencyBuckets,
	}, []string{"stage"}) // enriched|synced
	Redeliveries = promauto.NewCounter(prometheus.CounterOpts{
		Name: "enrich_redeliveries_total", Help: "Messages reclaimed from crashed/slow consumers via XAUTOCLAIM.",
	})
	InFlight = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "enrich_worker_inflight", Help: "Jobs currently being processed.",
	})
	Confidence = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "enrich_confidence", Help: "Overall confidence of merged contacts.",
		Buckets: []float64{.1, .2, .3, .4, .5, .6, .7, .8, .9, .95, 1},
	})

	ProviderRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "provider_requests_total", Help: "Vendor HTTP calls by result.",
	}, []string{"provider", "result"}) // ok|not_found|rate_limited|error|timeout|circuit_open
	ProviderLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "provider_request_seconds", Help: "Vendor call latency.",
		Buckets: []float64{.01, .025, .05, .1, .2, .4, .8, 1.6, 3.2},
	}, []string{"provider"})
	ProviderRetries = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "provider_retries_total", Help: "Retries against a vendor.",
	}, []string{"provider"})
	ProviderRateWait = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "provider_ratelimit_wait_seconds", Help: "Time spent waiting on the client-side token bucket.",
		Buckets: []float64{.001, .01, .05, .1, .25, .5, 1, 2.5, 5},
	}, []string{"provider"})
	BreakerState = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "provider_circuit_state", Help: "0=closed 1=open 2=half_open.",
	}, []string{"provider"})
	ProviderUsed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "provider_waterfall_calls_total", Help: "Times a vendor was reached in the waterfall.",
	}, []string{"provider"})

	CRMBatches = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "crm_sync_batches_total", Help: "CRM batch upsert calls by result.",
	}, []string{"result"})
	CRMContacts = promauto.NewCounter(prometheus.CounterOpts{
		Name: "crm_synced_contacts_total", Help: "Contacts confirmed upserted in the CRM.",
	})
	CRMBatchSize = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "crm_sync_batch_size", Help: "Contacts per CRM upsert call.", Buckets: []float64{1, 5, 10, 25, 50, 75, 100},
	})
)

// Handler exposes /metrics.
func Handler() http.Handler { return promhttp.Handler() }

type statusWriter struct {
	http.ResponseWriter
	code int
}

func (w *statusWriter) WriteHeader(c int) { w.code = c; w.ResponseWriter.WriteHeader(c) }

// Instrument records latency per route pattern.
func Instrument(route string, h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sw := &statusWriter{ResponseWriter: w, code: 200}
		start := time.Now()
		h.ServeHTTP(sw, r)
		HTTPDuration.WithLabelValues(route, strconv.Itoa(sw.code)).Observe(time.Since(start).Seconds())
	})
}

// Pre-create known label values at 0 so the first increment after a restart
// is visible to rate()/increase() instead of appearing as the series' start.
func init() {
	for _, r := range []string{"new", "duplicate", "rejected"} {
		ContactsAccepted.WithLabelValues(r)
	}
	for _, o := range []string{"enriched", "partial", "retry", "dead", "dedup_skip", "busy"} {
		Processed.WithLabelValues(o)
	}
	for _, r := range []string{"ok", "error"} {
		CRMBatches.WithLabelValues(r)
	}
}

// InitProvider pre-creates a vendor's label values at 0.
func InitProvider(name string) {
	for _, r := range []string{"ok", "not_found", "rate_limited", "error", "timeout", "circuit_open"} {
		ProviderRequests.WithLabelValues(name, r)
	}
	ProviderRetries.WithLabelValues(name)
	ProviderUsed.WithLabelValues(name)
}
