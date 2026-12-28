package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"mahealget/internal/config"
	"mahealget/internal/domain"
	"mahealget/migrations"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

const (
	latestKeyPrefix = "mahealget:latest:"
	nodesSetKey     = "mahealget:nodes"
)

type Storage struct {
	pool   *pgxpool.Pool
	rdb    *redis.Client
	logger *slog.Logger
	ttl    time.Duration
}

func NewStorage(ctx context.Context, cfg config.Config, logger *slog.Logger) (*Storage, error) {
	pool, err := pgxpool.New(ctx, cfg.PostgresURL)
	if err != nil {
		return nil, fmt.Errorf("postgres pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres ping: %w", err)
	}

	opts, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("redis url: %w", err)
	}
	rdb := redis.NewClient(opts)
	if err := rdb.Ping(ctx).Err(); err != nil {
		rdb.Close()
		pool.Close()
		return nil, fmt.Errorf("redis ping: %w", err)
	}

	return &Storage{pool: pool, rdb: rdb, logger: logger, ttl: cfg.CacheTTL}, nil
}

func (s *Storage) Close() {
	s.rdb.Close()
	s.pool.Close()
}

func (s *Storage) Migrate(ctx context.Context) error {
	if _, err := s.pool.Exec(ctx, migrations.InitSQL); err != nil {
		return fmt.Errorf("apply migration 001: %w", err)
	}
	if _, err := s.pool.Exec(ctx, migrations.AddCPUCountSQL); err != nil {
		return fmt.Errorf("apply migration 002: %w", err)
	}
	return nil
}

func (s *Storage) Handle(ctx context.Context, snap domain.Snapshot) error {
	prev, found, err := s.GetLatest(ctx, snap.Host)
	if err != nil {
		s.logger.Warn("read cached state", "host", snap.Host, "error", err)
		found = false
	}

	if err := s.SaveSnapshot(ctx, snap); err != nil {
		return err
	}

	if snap.Status != domain.StatusOK && (!found || prev.Status != snap.Status) {
		if err := s.OpenIncident(ctx, snap.Host, snap.Status, snap.Reason, snap.CollectedAt); err != nil {
			s.logger.Error("open incident", "host", snap.Host, "error", err)
		}
	} else if snap.Status == domain.StatusOK && found && prev.Status != domain.StatusOK {
		if err := s.ResolveIncident(ctx, snap.Host, snap.CollectedAt); err != nil {
			s.logger.Error("resolve incident", "host", snap.Host, "error", err)
		}
	}

	if err := s.SetLatest(ctx, snap, s.ttl); err != nil {
		s.logger.Warn("cache latest snapshot", "host", snap.Host, "error", err)
	}
	return nil
}

func (s *Storage) SaveSnapshot(ctx context.Context, snap domain.Snapshot) error {
	temps := snap.Temperatures
	if temps == nil {
		temps = map[string]float64{}
	}
	tempJSON, err := json.Marshal(temps)
	if err != nil {
		return fmt.Errorf("encode temperatures: %w", err)
	}

	const query = `INSERT INTO metrics_history
		(host, collected_at, status, reason, cpu_usage, cpu_count, memory_usage, memory_total, memory_used, uptime, load_avg, max_temp, temperatures)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)`

	_, err = s.pool.Exec(ctx, query,
		snap.Host, snap.CollectedAt, string(snap.Status), snap.Reason,
		snap.CPUUsage, snap.CPUCount, snap.MemoryUsage, snap.MemoryTotal, snap.MemoryUsed,
		snap.Uptime, snap.LoadAvg[:], snap.MaxTemp, string(tempJSON),
	)
	if err != nil {
		return fmt.Errorf("insert snapshot: %w", err)
	}
	return nil
}

func (s *Storage) History(ctx context.Context, host string, limit int) ([]domain.Snapshot, error) {
	const query = `SELECT host, collected_at, status, reason, cpu_usage, cpu_count, memory_usage,
		memory_total, memory_used, uptime, load_avg, max_temp, temperatures
		FROM metrics_history WHERE host = $1 ORDER BY collected_at DESC LIMIT $2`

	rows, err := s.pool.Query(ctx, query, host, limit)
	if err != nil {
		return nil, fmt.Errorf("query history: %w", err)
	}
	defer rows.Close()

	out := make([]domain.Snapshot, 0)
	for rows.Next() {
		snap, err := scanSnapshot(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, snap)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate history: %w", err)
	}
	return out, nil
}

func (s *Storage) OpenIncident(ctx context.Context, host string, status domain.Status, reason string, at time.Time) error {
	_, err := s.pool.Exec(ctx,
		`INSERT INTO incidents (host, status, reason, opened_at) VALUES ($1, $2, $3, $4)`,
		host, string(status), reason, at,
	)
	return err
}

func (s *Storage) ResolveIncident(ctx context.Context, host string, at time.Time) error {
	_, err := s.pool.Exec(ctx,
		`UPDATE incidents SET resolved_at = $2 WHERE host = $1 AND resolved_at IS NULL`,
		host, at,
	)
	return err
}

func (s *Storage) Incidents(ctx context.Context, host string, limit int) ([]domain.Alert, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id, host, status, reason, opened_at, resolved_at FROM incidents
		WHERE host = $1 ORDER BY opened_at DESC LIMIT $2`, host, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]domain.Alert, 0)
	for rows.Next() {
		var a domain.Alert
		var status string
		var resolved *time.Time
		if err := rows.Scan(&a.ID, &a.Host, &status, &a.Reason, &a.OpenedAt, &resolved); err != nil {
			return nil, err
		}
		a.Status = domain.Status(status)
		if resolved != nil {
			a.ResolvedAt = *resolved
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *Storage) SetLatest(ctx context.Context, snap domain.Snapshot, ttl time.Duration) error {
	data, err := json.Marshal(snap)
	if err != nil {
		return fmt.Errorf("encode snapshot: %w", err)
	}
	key := latestKeyPrefix + snap.Host
	pipe := s.rdb.Pipeline()
	pipe.Set(ctx, key, data, ttl)
	pipe.SAdd(ctx, nodesSetKey, snap.Host)
	_, err = pipe.Exec(ctx)
	return err
}

func (s *Storage) GetLatest(ctx context.Context, host string) (domain.Snapshot, bool, error) {
	data, err := s.rdb.Get(ctx, latestKeyPrefix+host).Bytes()
	if errors.Is(err, redis.Nil) {
		return domain.Snapshot{}, false, nil
	}
	if err != nil {
		return domain.Snapshot{}, false, err
	}
	var snap domain.Snapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return domain.Snapshot{}, false, err
	}
	return snap, true, nil
}

func (s *Storage) ListLatest(ctx context.Context) ([]domain.Snapshot, error) {
	hosts, err := s.rdb.SMembers(ctx, nodesSetKey).Result()
	if err != nil {
		return nil, err
	}
	if len(hosts) == 0 {
		return []domain.Snapshot{}, nil
	}

	keys := make([]string, len(hosts))
	for i, host := range hosts {
		keys[i] = latestKeyPrefix + host
	}
	values, err := s.rdb.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, err
	}

	out := make([]domain.Snapshot, 0, len(values))
	for _, v := range values {
		if v == nil {
			continue
		}
		var snap domain.Snapshot
		if err := json.Unmarshal([]byte(v.(string)), &snap); err != nil {
			s.logger.Warn("decode cached snapshot", "error", err)
			continue
		}
		out = append(out, snap)
	}
	return out, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanSnapshot(row rowScanner) (domain.Snapshot, error) {
	var snap domain.Snapshot
	var status string
	var load []float64
	var temps []byte

	err := row.Scan(
		&snap.Host, &snap.CollectedAt, &status, &snap.Reason,
		&snap.CPUUsage, &snap.CPUCount, &snap.MemoryUsage, &snap.MemoryTotal, &snap.MemoryUsed,
		&snap.Uptime, &load, &snap.MaxTemp, &temps,
	)
	if err != nil {
		return domain.Snapshot{}, fmt.Errorf("scan snapshot: %w", err)
	}
	snap.Status = domain.Status(status)
	copy(snap.LoadAvg[:], load)
	snap.Temperatures = map[string]float64{}
	if len(temps) > 0 && string(temps) != "null" {
		if err := json.Unmarshal(temps, &snap.Temperatures); err != nil {
			return domain.Snapshot{}, fmt.Errorf("decode temperatures: %w", err)
		}
	}
	return snap, nil
}
