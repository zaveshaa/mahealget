package transport

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

const DefaultBroker = "wss://broker.emqx.io:8084/mqtt"

type Config struct {
	Broker   string
	ID       string
	Key      string
	ClientID string
	Will     bool
}

type Client struct {
	conn   mqtt.Client
	key    []byte
	id     string
	seq    atomic.Uint64
	logger *slog.Logger
}

func TopicPrefix(id string) string {
	return "mahealget/v1/" + id
}

func TelemetryTopic(id string) string { return TopicPrefix(id) + "/telemetry" }
func CommandTopic(id string) string   { return TopicPrefix(id) + "/cmd" }
func ReplyTopic(id string) string     { return TopicPrefix(id) + "/reply" }
func PresenceTopic(id string) string  { return TopicPrefix(id) + "/presence" }

func Connect(ctx context.Context, cfg Config, logger *slog.Logger) (*Client, error) {
	broker := normalizeBroker(cfg.Broker)
	clientID := cfg.ClientID
	if clientID == "" {
		clientID = randomHex(8)
	}

	opts := mqtt.NewClientOptions().
		AddBroker(broker).
		SetClientID("mahealget-" + clientID).
		SetAutoReconnect(true).
		SetResumeSubs(true).
		SetCleanSession(true).
		SetKeepAlive(60 * time.Second).
		SetPingTimeout(30 * time.Second)

	if cfg.Will {
		opts.SetWill(PresenceTopic(cfg.ID), "offline", 1, true)
	}
	opts.SetConnectionLostHandler(func(c mqtt.Client, err error) {
		logger.Warn("broker connection lost", "error", err)
	})
	opts.SetReconnectingHandler(func(c mqtt.Client, co *mqtt.ClientOptions) {
		logger.Info("broker reconnecting")
	})

	conn := mqtt.NewClient(opts)
	token := conn.Connect()
	done := make(chan struct{})
	go func() {
		token.Wait()
		close(done)
	}()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-done:
		if err := token.Error(); err != nil {
			return nil, fmt.Errorf("connect to %s: %w", broker, err)
		}
	case <-time.After(15 * time.Second):
		return nil, fmt.Errorf("connect to %s timed out", broker)
	}

	return &Client{
		conn:   conn,
		key:    DeriveKey(cfg.Key, cfg.ID),
		id:     cfg.ID,
		logger: logger,
	}, nil
}

func (c *Client) Publish(ctx context.Context, topic string, p Packet) error {
	p.SentAt = time.Now().UTC()
	p.Seq = c.seq.Add(1)
	data, err := Encode(p)
	if err != nil {
		return err
	}
	sealed, err := Seal(c.key, data)
	if err != nil {
		return err
	}
	return c.publishRaw(ctx, topic, sealed, false)
}

func (c *Client) publishRaw(ctx context.Context, topic string, payload []byte, retained bool) error {
	return c.withRetry(ctx, 3, 200*time.Millisecond, func() error {
		token := c.conn.Publish(topic, 1, retained, payload)
		if !token.WaitTimeout(2 * time.Second) {
			return errors.New("publish timed out")
		}
		return token.Error()
	})
}

func (c *Client) PublishPresence(ctx context.Context, state string) error {
	return c.publishRaw(ctx, PresenceTopic(c.id), []byte(state), true)
}

func (c *Client) Subscribe(ctx context.Context, topic string, handler func(Packet)) error {
	return c.withRetry(ctx, 20, 500*time.Millisecond, func() error {
		token := c.conn.Subscribe(topic, 1, func(_ mqtt.Client, m mqtt.Message) {
			data, err := Open(c.key, m.Payload())
			if err != nil {
				c.logger.Warn("decrypt packet", "topic", m.Topic(), "error", err)
				return
			}
			p, err := Decode(data)
			if err != nil {
				c.logger.Warn("decode packet", "topic", m.Topic(), "error", err)
				return
			}
			handler(p)
		})
		if !token.WaitTimeout(5 * time.Second) {
			return errors.New("subscribe timed out")
		}
		return token.Error()
	})
}

func (c *Client) SubscribeRaw(ctx context.Context, topic string, handler func(string)) error {
	return c.withRetry(ctx, 20, 500*time.Millisecond, func() error {
		token := c.conn.Subscribe(topic, 1, func(_ mqtt.Client, m mqtt.Message) {
			handler(string(m.Payload()))
		})
		if !token.WaitTimeout(5 * time.Second) {
			return errors.New("subscribe timed out")
		}
		return token.Error()
	})
}

func (c *Client) withRetry(ctx context.Context, attempts int, delay time.Duration, op func() error) error {
	var lastErr error
	for i := 0; i < attempts; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		lastErr = op()
		if lastErr == nil {
			return nil
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return lastErr
}

func (c *Client) Close() {
	c.conn.Disconnect(200)
}

func normalizeBroker(broker string) string {
	if broker == "" {
		return DefaultBroker
	}
	if strings.HasPrefix(broker, "tls://") {
		return "ssl://" + strings.TrimPrefix(broker, "tls://")
	}
	return broker
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}

func NewID() string     { return randomHex(6) }
func NewSecret() string { return randomHex(16) }
