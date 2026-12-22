// Package quantity parses standard Kubernetes CPU and memory resource strings
// (e.g. "500m", "2", "1.5", "512Mi", "4Gi", "1000M") using only the Go standard library.
package quantity

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// ParseCPU parses a Kubernetes CPU quantity into positive millicores.
// Examples: "500m" -> 500, "2" -> 2000, "1.5" -> 1500.
func ParseCPU(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, errors.New("cpu quantity is empty")
	}
	if strings.HasSuffix(s, "m") {
		numStr := strings.TrimSuffix(s, "m")
		val, err := strconv.ParseInt(numStr, 10, 64)
		if err != nil || val <= 0 {
			return 0, fmt.Errorf("invalid cpu millicore quantity %q", raw)
		}
		return val, nil
	}
	cores, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(cores) || math.IsInf(cores, 0) || cores <= 0 {
		return 0, fmt.Errorf("invalid cpu quantity %q", raw)
	}
	millis := math.Round(cores * 1000)
	if millis <= 0 || millis > math.MaxInt64/2 {
		return 0, fmt.Errorf("cpu quantity %q out of range", raw)
	}
	return int64(millis), nil
}

type memUnit struct {
	suffix string
	mult   float64
}

// Ordered longest-suffix-first so "Gi" matches before "G".
var memoryUnits = []memUnit{
	{"Ti", 1024 * 1024 * 1024 * 1024},
	{"Gi", 1024 * 1024 * 1024},
	{"Mi", 1024 * 1024},
	{"Ki", 1024},
	{"T", 1e12},
	{"G", 1e9},
	{"M", 1e6},
	{"K", 1e3},
}

// ParseMemory parses a Kubernetes memory quantity into positive bytes.
// Examples: "512Mi" -> 536870912, "4Gi" -> 4294967296, "1.5Gi" -> 1610612736, "4294967296" -> 4294967296.
func ParseMemory(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, errors.New("memory quantity is empty")
	}
	mult := 1.0
	numStr := s
	for _, u := range memoryUnits {
		if strings.HasSuffix(s, u.suffix) {
			mult = u.mult
			numStr = strings.TrimSuffix(s, u.suffix)
			break
		}
	}
	val, err := strconv.ParseFloat(numStr, 64)
	if err != nil || math.IsNaN(val) || math.IsInf(val, 0) || val <= 0 {
		return 0, fmt.Errorf("invalid memory quantity %q", raw)
	}
	bytes := math.Round(val * mult)
	if bytes <= 0 || bytes > math.MaxInt64/2 {
		return 0, fmt.Errorf("memory quantity %q out of range", raw)
	}
	return int64(bytes), nil
}
