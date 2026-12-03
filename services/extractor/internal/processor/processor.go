// Package processor holds the extractor's business logic, independent of Kafka, Postgres and S3.
//
// # Delivery guarantees
//
// Kafka delivers at-least-once, so the same event can arrive twice (a worker crashes before
// committing its offset, a rebalance moves a partition mid-batch, the outbox relay re-sends).
// Effectively-once processing comes from three rules:
//
//  1. Side effects outside the database are idempotent: S3 keys are derived from the
//     document ID, so a redo overwrites identical bytes instead of creating new objects.
//  2. Side effects inside the database (task status, the next event) are committed in ONE
//     transaction together with a row in processed_events keyed by (consumer, event_id).
//     A redelivered event hits the primary key and the transaction is a no-op.
//  3. The Kafka offset is committed only after that transaction (see package kafka).
package processor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/Sangsty/nexus/services/extractor/internal/chunk"
	"github.com/Sangsty/nexus/services/extractor/internal/event"
	"github.com/Sangsty/nexus/services/extractor/internal/extract"
	"github.com/Sangsty/nexus/services/extractor/internal/fail"
)

// Message is one consumed Kafka record, decoupled from any client library.
type Message struct {
	Topic     string
	Partition int32
	Offset    int64
	Value     []byte
}

// BlobStore is object storage (S3 / SeaweedFS). Get must return a fail.Permanent error
// when the object does not exist.
type BlobStore interface {
	Get(ctx context.Context, key string) ([]byte, error)
	Put(ctx context.Context, key string, data []byte, contentType string) error
}

// OutboxEvent is written to outbox_events and published to Kafka by the outbox relay.
type OutboxEvent struct {
	Topic   string
	Key     string
	Payload []byte
}

type Completion struct {
	Consumer string
	EventID  string
	TaskID   string
	Outbox   OutboxEvent
}

type DeadLetter struct {
	Consumer string
	EventID  string
	TaskID   string // empty when the event was too malformed to identify a task
	Reason   string
	Outbox   OutboxEvent
}

// Repository is the transactional store. Complete and DeadLetter must be atomic and return
// applied=false (no error) when (consumer, event_id) was already processed.
type Repository interface {
	IsProcessed(ctx context.Context, consumer, eventID string) (bool, error)
	MarkExtracting(ctx context.Context, taskID string) error
	Complete(ctx context.Context, c Completion) (applied bool, err error)
	DeadLetter(ctx context.Context, d DeadLetter) (applied bool, err error)
}

// Metrics is satisfied by *metrics.Registry.
type Metrics interface {
	Result(result string)
	Observe(d time.Duration)
	InFlight(delta int64)
}

type Config struct {
	Consumer       string        // processed_events.consumer, e.g. "extractor"
	ExtractedTopic string        // nexus.documents.extracted
	DLQTopic       string        // nexus.tasks.dlq
	ChunkWords     int           // words per chunk
	ChunkOverlap   int           // words shared by neighbouring chunks
	MaxAttempts    int           // transient-failure attempts before dead-lettering
	BaseBackoff    time.Duration // first retry delay; doubles each attempt, with jitter
	MaxBackoff     time.Duration
	SlowDown       time.Duration // chaos testing only: widens the crash window before commit
}

type Processor struct {
	cfg     Config
	store   BlobStore
	repo    Repository
	ext     extract.Extractor
	metrics Metrics
	log     *slog.Logger
	now     func() time.Time
	sleep   func(ctx context.Context, d time.Duration) error
}

func New(cfg Config, store BlobStore, repo Repository, ext extract.Extractor, m Metrics, log *slog.Logger) *Processor {
	return &Processor{
		cfg: cfg, store: store, repo: repo, ext: ext, metrics: m, log: log,
		now: time.Now, sleep: sleepCtx,
	}
}

// Handle processes one message. A nil return means the message is fully handled
// (completed, duplicate, skipped or dead-lettered) and its offset may be committed.
// A non-nil return means infrastructure failed so badly that not even a dead letter
// could be recorded; the caller must retry and must NOT commit the offset.
func (p *Processor) Handle(ctx context.Context, msg Message) error {
	p.metrics.InFlight(1)
	defer p.metrics.InFlight(-1)

	env, err := event.Parse(msg.Value)
	if err != nil {
		// We can't trust any id inside the message, so derive one from its Kafka position.
		syntheticID := fmt.Sprintf("kafka:%s/%d/%d", msg.Topic, msg.Partition, msg.Offset)
		return p.deadLetter(ctx, syntheticID, "", msg.Value, 1, fmt.Errorf("malformed event: %w", err))
	}
	if env.EventType != event.TypeTaskSubmitted {
		p.log.Debug("ignoring event type", "event_type", env.EventType)
		p.metrics.Result("skipped")
		return nil
	}
	task, err := event.DecodeTaskSubmitted(env)
	if err != nil {
		return p.deadLetter(ctx, env.EventID, task.TaskID, msg.Value, 1, err)
	}
	log := p.log.With("task_id", task.TaskID, "event_id", env.EventID)

	// Fast path for redeliveries. The transactional check in Complete is what guarantees
	// correctness; this just avoids redoing the expensive work.
	done, err := p.repo.IsProcessed(ctx, p.cfg.Consumer, env.EventID)
	if err != nil {
		return fmt.Errorf("check processed: %w", err)
	}
	if done {
		log.Info("duplicate event skipped")
		p.metrics.Result("duplicate")
		return nil
	}

	if err := p.repo.MarkExtracting(ctx, task.TaskID); err != nil {
		log.Warn("could not mark task extracting", "err", err) // status is cosmetic; carry on
	}

	start := p.now()
	var out event.DocumentExtracted
	for attempt := 1; ; attempt++ {
		out, err = p.extractOnce(ctx, task)
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if fail.IsPermanent(err) {
			log.Warn("permanent failure", "err", err, "attempt", attempt)
			return p.deadLetter(ctx, env.EventID, task.TaskID, msg.Value, attempt, err)
		}
		if attempt >= p.cfg.MaxAttempts {
			log.Error("retries exhausted", "err", err, "attempt", attempt)
			return p.deadLetter(ctx, env.EventID, task.TaskID, msg.Value, attempt,
				fmt.Errorf("retries exhausted after %d attempts: %w", attempt, err))
		}
		delay := p.backoff(attempt)
		log.Warn("transient failure, retrying", "err", err, "attempt", attempt, "delay", delay)
		if err := p.sleep(ctx, delay); err != nil {
			return err
		}
	}
	elapsed := p.now().Sub(start)
	out.ExtractorMS = elapsed.Milliseconds()

	if p.cfg.SlowDown > 0 {
		if err := p.sleep(ctx, p.cfg.SlowDown); err != nil {
			return err
		}
	}

	payload, _, err := event.New(event.TypeDocumentExtracted, out, p.now())
	if err != nil {
		return fmt.Errorf("build event: %w", err)
	}
	applied, err := p.repo.Complete(ctx, Completion{
		Consumer: p.cfg.Consumer,
		EventID:  env.EventID,
		TaskID:   task.TaskID,
		Outbox:   OutboxEvent{Topic: p.cfg.ExtractedTopic, Key: task.TaskID, Payload: payload},
	})
	if err != nil {
		return fmt.Errorf("commit extraction: %w", err)
	}
	if !applied {
		// Another worker finished the same event first (e.g. during a rebalance).
		log.Info("duplicate detected at commit; no effects applied")
		p.metrics.Result("duplicate")
		return nil
	}
	p.metrics.Observe(elapsed)
	p.metrics.Result("ok")
	log.Info("extracted", "chunks", out.NumChunks, "pages", out.NumPages, "ms", out.ExtractorMS)
	return nil
}

func (p *Processor) extractOnce(ctx context.Context, t event.TaskSubmitted) (event.DocumentExtracted, error) {
	raw, err := p.store.Get(ctx, t.S3Key)
	if err != nil {
		return event.DocumentExtracted{}, fmt.Errorf("download %s: %w", t.S3Key, err)
	}
	doc, err := p.ext.Extract(t.ContentType, raw)
	if err != nil {
		return event.DocumentExtracted{}, err
	}
	chunks, err := chunk.Split(doc.Text, p.cfg.ChunkWords, p.cfg.ChunkOverlap)
	if err != nil {
		return event.DocumentExtracted{}, fail.Permanent(err)
	}

	// Deterministic keys: re-processing overwrites with identical content.
	textKey := fmt.Sprintf("extracted/%s/text.txt", t.DocumentID)
	chunksKey := fmt.Sprintf("extracted/%s/chunks.jsonl", t.DocumentID)

	if err := p.store.Put(ctx, textKey, []byte(doc.Text), "text/plain; charset=utf-8"); err != nil {
		return event.DocumentExtracted{}, fmt.Errorf("upload text: %w", err)
	}
	var jsonl strings.Builder
	enc := json.NewEncoder(&jsonl)
	for _, c := range chunks {
		if err := enc.Encode(c); err != nil {
			return event.DocumentExtracted{}, fail.Permanent(err)
		}
	}
	if err := p.store.Put(ctx, chunksKey, []byte(jsonl.String()), "application/x-ndjson"); err != nil {
		return event.DocumentExtracted{}, fmt.Errorf("upload chunks: %w", err)
	}

	return event.DocumentExtracted{
		TaskID: t.TaskID, OwnerID: t.OwnerID, DocumentID: t.DocumentID,
		Type: t.Type, Params: t.Params,
		TextKey: textKey, ChunksKey: chunksKey,
		NumChunks: len(chunks), NumPages: doc.Pages, NumChars: len([]rune(doc.Text)),
	}, nil
}

func (p *Processor) deadLetter(ctx context.Context, eventID, taskID string, original []byte, attempts int, cause error) error {
	// Keep the original only if it's valid JSON; otherwise embed it as a JSON string.
	orig := json.RawMessage(original)
	if !json.Valid(original) {
		orig, _ = json.Marshal(string(original))
	}
	payload, _, err := event.New(event.TypeTaskDeadLettered, event.DeadLettered{
		TaskID: taskID, Stage: p.cfg.Consumer, Reason: cause.Error(),
		Attempts: attempts, OriginalEvent: orig,
	}, p.now())
	if err != nil {
		return fmt.Errorf("build dead letter: %w", err)
	}
	key := taskID
	if key == "" {
		key = eventID
	}
	applied, err := p.repo.DeadLetter(ctx, DeadLetter{
		Consumer: p.cfg.Consumer, EventID: eventID, TaskID: taskID, Reason: cause.Error(),
		Outbox: OutboxEvent{Topic: p.cfg.DLQTopic, Key: key, Payload: payload},
	})
	if err != nil {
		return fmt.Errorf("record dead letter: %w", err)
	}
	if applied {
		p.metrics.Result("dead_lettered")
	} else {
		p.metrics.Result("duplicate")
	}
	return nil
}

// backoff is exponential with full jitter, capped at MaxBackoff.
func (p *Processor) backoff(attempt int) time.Duration {
	d := p.cfg.BaseBackoff << (attempt - 1)
	if d <= 0 || d > p.cfg.MaxBackoff {
		d = p.cfg.MaxBackoff
	}
	return time.Duration(rand.Int64N(int64(d)) + 1)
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

// ErrNotFound is a convenience for BlobStore implementations.
var ErrNotFound = fail.Permanent(errors.New("object not found"))
