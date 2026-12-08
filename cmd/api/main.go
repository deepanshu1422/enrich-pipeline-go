// Command api serves the batch submission and lookup API.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/deepanshu1422/enrich-pipeline-go/internal/api"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/config"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/obs"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/queue"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/store"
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

	shutdown := obs.InitTracing(ctx, "enrich-api", config.String("OTEL_EXPORTER_OTLP_ENDPOINT", ""), config.Float("OTEL_SAMPLE_RATIO", 1))
	defer shutdown(context.Background()) //nolint:errcheck

	st, err := store.Open(ctx, config.String("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/enrich?sslmode=disable"), int32(config.Int("DB_MAX_CONNS", 20)))
	if err != nil {
		return fmt.Errorf("db: %w", err)
	}
	if err := st.Migrate(ctx); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	rdb := redis.NewClient(&redis.Options{Addr: config.String("REDIS_ADDR", "localhost:6379"), PoolSize: 64})
	q := queue.New(rdb, config.String("STREAM", "enrich:jobs"), config.String("GROUP", "enrichers"))
	if err := q.EnsureGroup(ctx); err != nil {
		return fmt.Errorf("redis: %w", err)
	}
	s := &api.Server{St: st, Q: q, MaxBacklog: int64(config.Int("MAX_BACKLOG", 2_000_000))}
	srv := &http.Server{Addr: config.String("ADDR", ":8080"), Handler: s.Routes(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		slog.Info("api listening", "addr", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("listen", "err", err)
			stop()
		}
	}()
	<-ctx.Done()
	sctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_ = srv.Shutdown(sctx) // stop accepting, finish in-flight requests
	st.DB.Close()
	return nil
}
