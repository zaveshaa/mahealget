package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	"mahealget/internal/config"
	"mahealget/internal/domain"

	"github.com/segmentio/kafka-go"
)

const consumerGroup = "mahealget-server"

type SnapshotHandler interface {
	Handle(ctx context.Context, snap domain.Snapshot) error
}

type Consumer struct {
	cfg     config.Config
	handler SnapshotHandler
	logger  *slog.Logger
	wg      sync.WaitGroup
}

func NewConsumer(cfg config.Config, handler SnapshotHandler, logger *slog.Logger) *Consumer {
	return &Consumer{cfg: cfg, handler: handler, logger: logger}
}

func (c *Consumer) Start(ctx context.Context) {
	for i := 0; i < c.cfg.Workers; i++ {
		c.wg.Add(1)
		go c.worker(ctx, i)
	}
}

func (c *Consumer) Wait() {
	c.wg.Wait()
}

func (c *Consumer) worker(ctx context.Context, id int) {
	defer c.wg.Done()

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  c.cfg.Brokers,
		Topic:    c.cfg.Topic,
		GroupID:  consumerGroup,
		MinBytes: 1,
		MaxBytes: 10e6,
		MaxWait:  250 * time.Millisecond,
	})
	defer func() {
		if err := reader.Close(); err != nil {
			c.logger.Error("close kafka reader", "worker", id, "error", err)
		}
	}()

	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) {
				return
			}
			c.logger.Error("fetch message", "worker", id, "error", err)
			if !sleepCtx(ctx, time.Second) {
				return
			}
			continue
		}

		var snap domain.Snapshot
		if err := json.Unmarshal(msg.Value, &snap); err != nil {
			c.logger.Error("decode snapshot", "worker", id, "error", err)
		} else if snap.Host == "" {
			c.logger.Warn("empty host in snapshot", "worker", id)
		} else if err := c.handler.Handle(ctx, snap); err != nil {
			c.logger.Error("handle snapshot", "worker", id, "host", snap.Host, "error", err)
			continue
		}

		if err := reader.CommitMessages(ctx, msg); err != nil {
			if ctx.Err() != nil {
				return
			}
			c.logger.Error("commit message", "worker", id, "error", err)
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
