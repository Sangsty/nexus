// Command extractor consumes task.submitted events, extracts and chunks document text,
// and emits document.extracted via the transactional outbox.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Sangsty/nexus/services/extractor/internal/extract"
	"github.com/Sangsty/nexus/services/extractor/internal/kafka"
	"github.com/Sangsty/nexus/services/extractor/internal/metrics"
	"github.com/Sangsty/nexus/services/extractor/internal/pdfx"
	"github.com/Sangsty/nexus/services/extractor/internal/processor"
	"github.com/Sangsty/nexus/services/extractor/internal/repo"
	"github.com/Sangsty/nexus/services/extractor/internal/store"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := run(log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// The gateway's SQLAlchemy URL is reused so there is one source of truth for the DB.
	dbURL := strings.Replace(env("NEXUS_DATABASE_URL", "postgresql://nexus:nexus@localhost:5432/nexus"),
		"postgresql+asyncpg://", "postgresql://", 1)

	startupCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	db, err := retry(startupCtx, log, "postgres", func() (*repo.Postgres, error) { return repo.New(startupCtx, dbURL) })
	if err != nil {
		return err
	}
	defer db.Close()

	blobs, err := store.NewS3(ctx, store.Options{
		Endpoint:  env("NEXUS_S3_ENDPOINT_URL", ""),
		Region:    env("NEXUS_S3_REGION", "us-east-1"),
		AccessKey: env("NEXUS_S3_ACCESS_KEY", ""),
		SecretKey: env("NEXUS_S3_SECRET_KEY", ""),
		Bucket:    env("NEXUS_S3_BUCKET", "nexus-documents"),
	})
	if err != nil {
		return err
	}

	reg := metrics.NewRegistry()
	proc := processor.New(processor.Config{
		Consumer:       "extractor",
		ExtractedTopic: env("EXTRACTOR_OUTPUT_TOPIC", "nexus.documents.extracted"),
		DLQTopic:       env("EXTRACTOR_DLQ_TOPIC", "nexus.tasks.dlq"),
		ChunkWords:     envInt("EXTRACTOR_CHUNK_WORDS", 400),
		ChunkOverlap:   envInt("EXTRACTOR_CHUNK_OVERLAP", 50),
		MaxAttempts:    envInt("EXTRACTOR_MAX_ATTEMPTS", 5),
		BaseBackoff:    500 * time.Millisecond,
		MaxBackoff:     15 * time.Second,
		SlowDown:       time.Duration(envInt("EXTRACTOR_SLOWDOWN_MS", 0)) * time.Millisecond,
	}, blobs, db, extract.Extractor{PDF: pdfx.Reader{}}, reg, log)

	consumer, err := kafka.New(kafka.Options{
		Brokers:        strings.Split(env("NEXUS_KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"), ","),
		Group:          env("EXTRACTOR_GROUP", "nexus-extractor"),
		Topic:          env("NEXUS_TOPIC_TASKS_SUBMITTED", "nexus.tasks.submitted"),
		MaxPollRecords: envInt("EXTRACTOR_MAX_POLL_RECORDS", 50),
		SessionTimeout: time.Duration(envInt("EXTRACTOR_SESSION_TIMEOUT_MS", 10000)) * time.Millisecond,
		RetryBackoff:   2 * time.Second,
	}, proc, log)
	if err != nil {
		return err
	}
	defer consumer.Close()

	srv := &http.Server{Addr: env("EXTRACTOR_HTTP_ADDR", ":9100"), Handler: routes(reg, db, consumer), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server", "err", err)
		}
	}()

	log.Info("extractor started")
	consumer.Run(ctx)
	log.Info("shutting down")

	shutdownCtx, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	return srv.Shutdown(shutdownCtx)
}

func routes(reg *metrics.Registry, db *repo.Postgres, c *kafka.Consumer) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", reg.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := db.Ping(ctx); err != nil {
			http.Error(w, "postgres: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		if err := c.Ping(ctx); err != nil {
			http.Error(w, "kafka: "+err.Error(), http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ready"))
	})
	return mux
}

func retry[T any](ctx context.Context, log *slog.Logger, what string, fn func() (T, error)) (T, error) {
	for {
		v, err := fn()
		if err == nil {
			return v, nil
		}
		log.Info("waiting for dependency", "dependency", what, "err", err)
		select {
		case <-ctx.Done():
			return v, err
		case <-time.After(2 * time.Second):
		}
	}
}

func env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(key)); err == nil {
		return v
	}
	return def
}
