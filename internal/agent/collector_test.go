package agent

import (
	"strings"
	"testing"

	"mahealget/internal/config"
	"mahealget/internal/domain"
)

func testThresholds() config.Thresholds {
	return config.Thresholds{
		CPUWarning:     70,
		CPUCritical:    90,
		MemoryWarning:  75,
		MemoryCritical: 90,
		TempWarning:    75,
		TempCritical:   90,
	}
}

func TestEvaluate(t *testing.T) {
	cases := []struct {
		name       string
		snap       domain.Snapshot
		wantStatus domain.Status
		wantReason string
	}{
		{
			name:       "ok below thresholds",
			snap:       domain.Snapshot{CPUUsage: 20, MemoryUsage: 50, MaxTemp: 40},
			wantStatus: domain.StatusOK,
			wantReason: "",
		},
		{
			name:       "warning cpu",
			snap:       domain.Snapshot{CPUUsage: 75, MemoryUsage: 50, MaxTemp: 40},
			wantStatus: domain.StatusWarning,
			wantReason: "cpu=75.0%",
		},
		{
			name:       "critical cpu keeps critical over warnings",
			snap:       domain.Snapshot{CPUUsage: 95, MemoryUsage: 80, MaxTemp: 80},
			wantStatus: domain.StatusCritical,
			wantReason: "cpu=95.0%,memory=80.0%,temp=80.0C",
		},
		{
			name:       "critical temp uses celsius unit",
			snap:       domain.Snapshot{CPUUsage: 10, MemoryUsage: 50, MaxTemp: 95},
			wantStatus: domain.StatusCritical,
			wantReason: "temp=95.0C",
		},
		{
			name:       "boundary warning equals warn",
			snap:       domain.Snapshot{CPUUsage: 70, MemoryUsage: 75, MaxTemp: 75},
			wantStatus: domain.StatusWarning,
			wantReason: "cpu=70.0%,memory=75.0%,temp=75.0C",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := tc.snap
			Evaluate(&s, testThresholds())
			if s.Status != tc.wantStatus {
				t.Fatalf("status = %s, want %s", s.Status, tc.wantStatus)
			}
			if tc.wantReason != "" && !strings.Contains(s.Reason, tc.wantReason) {
				t.Fatalf("reason = %q, want to contain %q", s.Reason, tc.wantReason)
			}
			if tc.wantReason == "" && s.Reason != "" {
				t.Fatalf("reason = %q, want empty", s.Reason)
			}
		})
	}
}

func TestEvaluateDisabledThreshold(t *testing.T) {
	s := domain.Snapshot{CPUUsage: 99, MaxTemp: 100}
	Evaluate(&s, config.Thresholds{})
	if s.Status != domain.StatusOK {
		t.Fatalf("status = %s, want %s when thresholds disabled", s.Status, domain.StatusOK)
	}
}

func TestValidTemperature(t *testing.T) {
	cases := []struct {
		in   float64
		want bool
	}{
		{0, false},
		{-5, false},
		{25, true},
		{47, true},
		{124.9, true},
		{125, false},
		{129, false},
	}
	for _, tc := range cases {
		if got := validTemperature(tc.in); got != tc.want {
			t.Errorf("validTemperature(%v) = %v, want %v", tc.in, got, tc.want)
		}
	}
}
