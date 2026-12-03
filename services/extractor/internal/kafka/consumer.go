// Package kafka runs the consumer-group loop on franz-go.
//
// Offsets are committed manually, and only for records the processor has fully handled.
// Partitions in a fetch are processed concurrently (order preserved within a partition);
// rebalances are blocked while a batch is in flight so a partition can't be revoked
// halfway through and handed to another worker that would start from a stale offset.
package kafka

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Sangsty/nexus/services/extractor/internal/processor"
)

type Options struct {
	Brokers        []string
	Group          string
	Topic          string
	MaxPollRecords int
	SessionTimeout time.Duration // how fast the group notices a dead worker
	RetryBackoff   time.Duration // delay between Handle retries on infrastructure errors
}

type Consumer struct {
	cl   *kgo.Client
	opts Options
	h    *processor.Processor
	log  *slog.Logger
}

func New(o Options, h *processor.Processor, log *slog.Logger) (*Consumer, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(o.Brokers...),
		kgo.ConsumerGroup(o.Group),
		kgo.ConsumeTopics(o.Topic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.SessionTimeout(o.SessionTimeout),
		kgo.HeartbeatInterval(o.SessionTimeout/3),
		kgo.FetchMaxWait(time.Second),
	)
	if err != nil {
		return nil, err
	}
	return &Consumer{cl: cl, opts: o, h: h, log: log}, nil
}

func (c *Consumer) Ping(ctx context.Context) error { return c.cl.Ping(ctx) }

// Run consumes until ctx is cancelled.
func (c *Consumer) Run(ctx context.Context) {
	for {
		fetches := c.cl.PollRecords(ctx, c.opts.MaxPollRecords)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			if !errors.Is(err, context.Canceled) {
				c.log.Error("fetch error", "topic", topic, "partition", partition, "err", err)
			}
		})

		var (
			mu   sync.Mutex
			done []*kgo.Record
			wg   sync.WaitGroup
		)
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for _, r := range p.Records {
					if !c.handleUntilDone(ctx, r) {
						return // shutting down: stop this partition, don't commit the rest
					}
					mu.Lock()
					done = append(done, r)
					mu.Unlock()
				}
			}()
		})
		wg.Wait()

		if len(done) > 0 {
			// Fresh context so a shutdown signal doesn't abort committing finished work.
			commitCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			if err := c.cl.CommitRecords(commitCtx, done...); err != nil {
				// Not fatal: those records will be redelivered and deduplicated.
				c.log.Warn("offset commit failed", "err", err, "records", len(done))
			}
			cancel()
		}
		c.cl.AllowRebalance()
		if ctx.Err() != nil {
			return
		}
	}
}

// handleUntilDone retries infrastructure failures (DB down) until the record is handled
// or the worker is shutting down. Returns false on shutdown.
func (c *Consumer) handleUntilDone(ctx context.Context, r *kgo.Record) bool {
	msg := processor.Message{Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, Value: r.Value}
	for {
		err := c.h.Handle(ctx, msg)
		if err == nil {
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		c.log.Error("handle failed, will retry", "err", err,
			"partition", r.Partition, "offset", r.Offset)
		select {
		case <-ctx.Done():
			return false
		case <-time.After(c.opts.RetryBackoff):
		}
	}
}

// Close leaves the group cleanly so partitions are reassigned immediately rather than
// after the session timeout.
func (c *Consumer) Close() { c.cl.Close() }
