package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"mahealget/internal/config"
	"mahealget/internal/server"
)

func main() {
	cfg := config.Load()
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: parseLevel(cfg.LogLevel)}))
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	store, err := server.NewStorage(ctx, cfg, logger)
	if err != nil {
		logger.Error("init storage", "error", err)
		os.Exit(1)
	}

	if err := store.Migrate(ctx); err != nil {
		logger.Error("migrate database", "error", err)
		store.Close()
		os.Exit(1)
	}

	consumer := server.NewConsumer(cfg, store, logger)
	consumer.Start(ctx)

	httpServer := &http.Server{
		Addr:              cfg.ServerAddr,
		Handler:           server.NewHandler(store, store, cfg.APIKey, logger),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server", "error", err)
			stop()
		}
	}()

	logger.Info("server started", "addr", cfg.ServerAddr, "workers", cfg.Workers, "topic", cfg.Topic)
	<-ctx.Done()
	logger.Info("server shutting down")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Error("shutdown http server", "error", err)
	}

	stop()
	consumer.Wait()
	store.Close()
	logger.Info("server stopped")
}

func parseLevel(s string) slog.Level {
	var level slog.Level
	if err := level.UnmarshalText([]byte(s)); err != nil {
		return slog.LevelInfo
	}
	return level
}
