package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Host        string
	Interval    time.Duration
	AgentAddr   string
	Brokers     []string
	Topic       string
	Workers     int
	ServerAddr  string
	PostgresURL string
	RedisURL    string
	APIKey      string
	CacheTTL    time.Duration
	LogLevel    string
	Thresholds  Thresholds
}

type Thresholds struct {
	CPUWarning     float64
	CPUCritical    float64
	MemoryWarning  float64
	MemoryCritical float64
	TempWarning    float64
	TempCritical   float64
}

func Load() Config {
	host, err := os.Hostname()
	if err != nil {
		host = "unknown"
	}

	return Config{
		Host:        envString("MAHEALGET_HOST", host),
		Interval:    envDuration("MAHEALGET_INTERVAL", 10*time.Second),
		AgentAddr:   envString("MAHEALGET_AGENT_ADDR", ":9100"),
		Brokers:     envList("KAFKA_BROKERS", "localhost:9092"),
		Topic:       envString("KAFKA_TOPIC", "telemetry.snapshots"),
		Workers:     envInt("KAFKA_WORKERS", 4),
		ServerAddr:  envString("MAHEALGET_SERVER_ADDR", ":8080"),
		PostgresURL: envString("POSTGRES_URL", "postgres://mahealget:mahealget@localhost:5432/mahealget?sslmode=disable"),
		RedisURL:    envString("REDIS_URL", "redis://localhost:6379"),
		APIKey:      envString("MAHEALGET_API_KEY", "mahealget"),
		CacheTTL:    envDuration("MAHEALGET_CACHE_TTL", 5*time.Minute),
		LogLevel:    envString("LOG_LEVEL", "info"),
		Thresholds: Thresholds{
			CPUWarning:     envFloat("CPU_WARNING", 70),
			CPUCritical:    envFloat("CPU_CRITICAL", 90),
			MemoryWarning:  envFloat("MEMORY_WARNING", 75),
			MemoryCritical: envFloat("MEMORY_CRITICAL", 90),
			TempWarning:    envFloat("TEMP_WARNING", 75),
			TempCritical:   envFloat("TEMP_CRITICAL", 90),
		},
	}
}

func envString(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

func envList(key, def string) []string {
	raw := envString(key, def)
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func envInt(key string, def int) int {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 {
		return def
	}
	return n
}

func envFloat(key string, def float64) float64 {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return def
	}
	return f
}

func envDuration(key string, def time.Duration) time.Duration {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return def
	}
	return d
}
