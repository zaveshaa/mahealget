package agent

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"mahealget/internal/domain"

	"github.com/segmentio/kafka-go"
)

type Producer struct {
	writer *kafka.Writer
	queue  chan domain.Snapshot
	wg     sync.WaitGroup
	logger *slog.Logger
}

func NewProducer(brokers []string, topic string, queueSize int, logger *slog.Logger) *Producer {
	if queueSize < 1 {
		queueSize = 128
	}
	return &Producer{
		writer: &kafka.Writer{
			Addr:         kafka.TCP(brokers...),
			Topic:        topic,
			Balancer:     &kafka.LeastBytes{},
			RequiredAcks: kafka.RequireOne,
			BatchTimeout: 50 * time.Millisecond,
			BatchSize:    64,
		},
		queue:  make(chan domain.Snapshot, queueSize),
		logger: logger,
	}
}

func (p *Producer) Start() {
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		for snap := range p.queue {
			p.write(snap)
		}
	}()
}

func (p *Producer) Enqueue(ctx context.Context, snap domain.Snapshot) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case p.queue <- snap:
		return nil
	}
}

func (p *Producer) Close() error {
	close(p.queue)
	p.wg.Wait()
	return p.writer.Close()
}

func (p *Producer) write(snap domain.Snapshot) {
	data, err := json.Marshal(snap)
	if err != nil {
		p.logger.Error("encode snapshot", "host", snap.Host, "error", err)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	key := []byte(snap.Host)
	if err := p.writer.WriteMessages(ctx, kafka.Message{Key: key, Value: data}); err != nil {
		p.logger.Error("publish snapshot", "host", snap.Host, "error", err)
	}
}
