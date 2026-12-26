package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"mahealget/internal/agent"
	"mahealget/internal/config"
)

func main() {
	cfg := config.Load()
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: parseLevel(cfg.LogLevel)}))
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	collector := agent.Collector{Host: cfg.Host, Thresholds: cfg.Thresholds}
	producer := agent.NewProducer(cfg.Brokers, cfg.Topic, 256, logger)
	producer.Start()

	health := &http.Server{
		Addr:              cfg.AgentAddr,
		Handler:           healthHandler(cfg.Host),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if err := health.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("agent health server", "error", err)
			stop()
		}
	}()

	logger.Info("agent started", "host", cfg.Host, "interval", cfg.Interval.String(), "topic", cfg.Topic)

	ticker := time.NewTicker(cfg.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			goto shutdown
		case <-ticker.C:
			snap, err := collector.Collect()
			if err != nil {
				logger.Error("collect metrics", "error", err)
				continue
			}
			if err := producer.Enqueue(ctx, snap); err != nil {
				if ctx.Err() != nil {
					continue
				}
				logger.Error("enqueue snapshot", "error", err)
				continue
			}
			logger.Info("snapshot collected",
				"status", snap.Status,
				"cpu_usage", snap.CPUUsage,
				"memory_usage", snap.MemoryUsage,
				"max_temp", snap.MaxTemp,
			)
		}
	}

shutdown:
	logger.Info("agent shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := health.Shutdown(shutdownCtx); err != nil {
		logger.Error("shutdown health server", "error", err)
	}

	done := make(chan error, 1)
	go func() { done <- producer.Close() }()
	select {
	case err := <-done:
		if err != nil {
			logger.Error("close producer", "error", err)
		}
	case <-time.After(10 * time.Second):
		logger.Warn("producer close timed out")
	}
	logger.Info("agent stopped")
}

func healthHandler(host string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok", "host": host})
	})
	return mux
}

func parseLevel(s string) slog.Level {
	var level slog.Level
	if err := level.UnmarshalText([]byte(s)); err != nil {
		return slog.LevelInfo
	}
	return level
}
