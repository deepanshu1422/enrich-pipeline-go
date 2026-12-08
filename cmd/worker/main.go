// Command worker consumes enrichment jobs and syncs results to the CRM.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/deepanshu1422/enrich-pipeline-go/internal/config"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/crmsync"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/enrich"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/obs"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/providers"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/queue"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/store"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/worker"
)

func main() {
	if err := run(); err != nil {
		slog.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run() error {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdown := obs.InitTracing(ctx, "enrich-worker", config.String("OTEL_EXPORTER_OTLP_ENDPOINT", ""), config.Float("OTEL_SAMPLE_RATIO", 1))
	defer shutdown(context.Background()) //nolint:errcheck

	st, err := store.Open(ctx, config.String("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/enrich?sslmode=disable"), int32(config.Int("DB_MAX_CONNS", 40)))
	if err != nil {
		return fmt.Errorf("db: %w", err)
	}
	if err := st.Migrate(ctx); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	rdb := redis.NewClient(&redis.Options{Addr: config.String("REDIS_ADDR", "localhost:6379"), PoolSize: 64})
	q := queue.New(rdb, config.String("STREAM", "enrich:jobs"), config.String("GROUP", "enrichers"))

	base := strings.TrimRight(config.String("PROVIDERS_URL", "http://localhost:9000"), "/")
	order := strings.Split(config.String("PROVIDER_ORDER", "a,b,c"), ",")
	trust := map[string]float64{"input": 0.95, "a": 0.9, "b": 0.8, "c": 0.7}
	timeout := config.Duration("PROVIDER_TIMEOUT", 2*time.Second)
	transport := otelhttp.NewTransport(&http.Transport{MaxIdleConns: 1024, MaxIdleConnsPerHost: 512, IdleConnTimeout: 90 * time.Second})
	var provs []enrich.Provider
	for _, name := range order {
		up := strings.ToUpper(name)
		provs = append(provs, providers.New(providers.Options{
			Name: name, URL: base + "/vendors/" + name + "/enrich",
			RPS:      config.Float("PROVIDER_"+up+"_RPS", 1000),
			Timeout:  timeout,
			Attempts: config.Int("PROVIDER_ATTEMPTS", 3),
			HTTP:     &http.Client{Timeout: timeout, Transport: transport},
		}))
	}

	host, _ := os.Hostname()
	w := worker.New(worker.Config{
		Consumer:     config.String("CONSUMER", host),
		Concurrency:  config.Int("CONCURRENCY", 128),
		MaxAttempts:  config.Int("MAX_ATTEMPTS", 5),
		JobTimeout:   config.Duration("JOB_TIMEOUT", 10*time.Second),
		ReclaimIdle:  config.Duration("RECLAIM_IDLE", 15*time.Second),
		SweepEvery:   config.Duration("SWEEP_EVERY", 15*time.Second),
		SweepAge:     config.Duration("SWEEP_AGE", 2*time.Minute),
		MinConf:      config.Float("MIN_CONFIDENCE", 0.85),
		DefaultCC:    config.String("DEFAULT_COUNTRY_CODE", "1"),
		Trust:        trust,
		ChaosSkipAck: config.Float("CHAOS_SKIP_ACK", 0),
	}, q, st, provs)

	syncer := crmsync.New(crmsync.Config{
		URL:       config.String("CRM_URL", "http://localhost:9100/crm/v3/objects/contacts/batch/upsert"),
		BatchSize: config.Int("CRM_BATCH_SIZE", 100),
		Lease:     config.Duration("CRM_LEASE", 30*time.Second),
		Idle:      config.Duration("CRM_IDLE", 250*time.Millisecond),
		Loops:     config.Int("CRM_LOOPS", 4),
	}, st)

	mux := http.NewServeMux()
	mux.Handle("/metrics", obs.Handler())
	mux.HandleFunc("/debug/pprof/", pprof.Index) // internal port only
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	metrics := &http.Server{Addr: config.String("METRICS_ADDR", ":9091"), Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = metrics.ListenAndServe() }()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); syncer.Run(ctx) }()
	go func() {
		defer wg.Done()
		if err := w.Run(ctx); err != nil {
			slog.Error("worker", "err", err)
			stop()
		}
	}()
	slog.Info("worker started", "consumer", host)
	wg.Wait()
	_ = metrics.Close()
	st.DB.Close()
	slog.Info("worker stopped cleanly")
	return nil
}
