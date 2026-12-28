package agent

import (
	"fmt"
	"strings"
	"time"

	"mahealget/internal/config"
	"mahealget/internal/domain"

	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/host"
	"github.com/shirou/gopsutil/v4/load"
	"github.com/shirou/gopsutil/v4/mem"
	"github.com/shirou/gopsutil/v4/sensors"
)

type Collector struct {
	Host       string
	Thresholds config.Thresholds
}

func (c Collector) Collect() (domain.Snapshot, error) {
	cpuPercents, err := cpu.Percent(0, false)
	if err != nil {
		return domain.Snapshot{}, fmt.Errorf("cpu percent: %w", err)
	}

	vm, err := mem.VirtualMemory()
	if err != nil {
		return domain.Snapshot{}, fmt.Errorf("virtual memory: %w", err)
	}

	info, err := host.Info()
	if err != nil {
		return domain.Snapshot{}, fmt.Errorf("host info: %w", err)
	}

	avg, err := load.Avg()
	if err != nil {
		avg = &load.AvgStat{}
	}

	cpuCount, err := cpu.Counts(true)
	if err != nil {
		cpuCount = 0
	}

	temps, maxTemp := readTemperatures()

	snap := domain.Snapshot{
		Host:         c.Host,
		CollectedAt:  time.Now().UTC(),
		CPUUsage:     percent(cpuPercents),
		CPUCount:     cpuCount,
		MemoryUsage:  vm.UsedPercent,
		MemoryTotal:  vm.Total,
		MemoryUsed:   vm.Used,
		Uptime:       info.Uptime,
		LoadAvg:      [3]float64{avg.Load1, avg.Load5, avg.Load15},
		MaxTemp:      maxTemp,
		Temperatures: temps,
	}

	Evaluate(&snap, c.Thresholds)
	return snap, nil
}

func readTemperatures() (map[string]float64, float64) {
	temps := make(map[string]float64)
	stats, err := sensors.SensorsTemperatures()
	if err != nil || len(stats) == 0 {
		return temps, 0
	}

	maxTemp := 0.0
	for i, st := range stats {
		if !validTemperature(st.Temperature) {
			continue
		}
		key := st.SensorKey
		if _, exists := temps[key]; exists {
			key = fmt.Sprintf("%s_%d", st.SensorKey, i)
		}
		temps[key] = st.Temperature
		if st.Temperature > maxTemp {
			maxTemp = st.Temperature
		}
	}
	return temps, maxTemp
}

func validTemperature(v float64) bool {
	return v > 0 && v < 125
}

func percent(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	return values[0]
}

func Evaluate(s *domain.Snapshot, t config.Thresholds) {
	status := domain.StatusOK
	reasons := make([]string, 0, 3)

	check := func(name string, value, warn, crit float64) {
		unit := "%"
		if name == "temp" {
			unit = "C"
		}
		switch {
		case crit > 0 && value >= crit:
			status = domain.StatusCritical
			reasons = append(reasons, fmt.Sprintf("%s=%.1f%s", name, value, unit))
		case warn > 0 && value >= warn:
			if status != domain.StatusCritical {
				status = domain.StatusWarning
			}
			reasons = append(reasons, fmt.Sprintf("%s=%.1f%s", name, value, unit))
		}
	}

	check("cpu", s.CPUUsage, t.CPUWarning, t.CPUCritical)
	check("memory", s.MemoryUsage, t.MemoryWarning, t.MemoryCritical)
	check("temp", s.MaxTemp, t.TempWarning, t.TempCritical)

	s.Status = status
	s.Reason = strings.Join(reasons, ",")
}
