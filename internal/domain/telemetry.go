package domain

import (
	"context"
	"time"
)

type Status string

const (
	StatusOK       Status = "OK"
	StatusWarning  Status = "WARNING"
	StatusCritical Status = "CRITICAL"
)

type Snapshot struct {
	Host         string             `json:"host"`
	CollectedAt  time.Time          `json:"collected_at"`
	Status       Status             `json:"status"`
	Reason       string             `json:"reason"`
	CPUUsage     float64            `json:"cpu_usage"`
	CPUCount     int                `json:"cpu_count"`
	MemoryUsage  float64            `json:"memory_usage"`
	MemoryTotal  uint64             `json:"memory_total"`
	MemoryUsed   uint64             `json:"memory_used"`
	Uptime       uint64             `json:"uptime"`
	LoadAvg      [3]float64         `json:"load_avg"`
	MaxTemp      float64            `json:"max_temp"`
	Temperatures map[string]float64 `json:"temperatures"`
}

type Alert struct {
	ID         int64     `json:"id"`
	Host       string    `json:"host"`
	Status     Status    `json:"status"`
	Reason     string    `json:"reason"`
	OpenedAt   time.Time `json:"opened_at"`
	ResolvedAt time.Time `json:"resolved_at,omitempty"`
}

type Repository interface {
	Migrate(ctx context.Context) error
	SaveSnapshot(ctx context.Context, s Snapshot) error
	History(ctx context.Context, host string, limit int) ([]Snapshot, error)
	OpenIncident(ctx context.Context, host string, status Status, reason string, at time.Time) error
	ResolveIncident(ctx context.Context, host string, at time.Time) error
	Incidents(ctx context.Context, host string, limit int) ([]Alert, error)
}

type Cache interface {
	SetLatest(ctx context.Context, s Snapshot, ttl time.Duration) error
	GetLatest(ctx context.Context, host string) (Snapshot, bool, error)
	ListLatest(ctx context.Context) ([]Snapshot, error)
}
