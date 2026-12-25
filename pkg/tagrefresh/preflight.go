package tagrefresh

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// PreflightCheck evaluates an instant PromQL expression against Prometheus
// before creating a maintenance actor. Every returned series value must be
// finite and >= MinValue; empty results or query errors fail closed so a
// refresh never starts an actor when host headroom cannot be confirmed.
type PreflightCheck struct {
	Name     string
	Query    string
	MinValue float64
}

// ParsePreflightCheck parses a CLI check spec formatted as
// "<name>=<min_value>:<promql>".
func ParsePreflightCheck(raw string) (PreflightCheck, error) {
	name, rest, ok := strings.Cut(strings.TrimSpace(raw), "=")
	name = strings.TrimSpace(name)
	if !ok || name == "" {
		return PreflightCheck{}, fmt.Errorf("invalid --preflight-check %q (want NAME=MIN_VALUE:PROMQL)", raw)
	}
	minStr, query, ok := strings.Cut(rest, ":")
	minStr = strings.TrimSpace(minStr)
	query = strings.TrimSpace(query)
	if !ok || minStr == "" || query == "" {
		return PreflightCheck{}, fmt.Errorf("invalid --preflight-check %q (want NAME=MIN_VALUE:PROMQL)", raw)
	}
	minVal, err := strconv.ParseFloat(minStr, 64)
	if err != nil || math.IsNaN(minVal) || math.IsInf(minVal, 0) {
		return PreflightCheck{}, fmt.Errorf("invalid min value in --preflight-check %q: %w", raw, err)
	}
	return PreflightCheck{
		Name:     name,
		Query:    query,
		MinValue: minVal,
	}, nil
}

type promQueryResponse struct {
	Status    string `json:"status"`
	ErrorType string `json:"errorType"`
	Error     string `json:"error"`
	Data      struct {
		ResultType string          `json:"resultType"`
		Result     json.RawMessage `json:"result"`
	} `json:"data"`
}

func (r *Reconciler) checkPreflight(ctx context.Context) (bool, string) {
	if len(r.cfg.PreflightChecks) == 0 {
		return true, ""
	}
	baseURL := r.cfg.PreflightPromURL
	if baseURL == "" {
		return false, "preflight checks configured without --preflight-prom-url"
	}

	checkCtx, cancel := context.WithTimeout(ctx, r.cfg.PreflightTimeout)
	defer cancel()

	for _, chk := range r.cfg.PreflightChecks {
		values, err := r.evalPromInstant(checkCtx, baseURL, chk.Query)
		if err != nil {
			return false, fmt.Sprintf("preflight %s failed: %v", chk.Name, err)
		}
		if len(values) == 0 {
			return false, fmt.Sprintf("preflight %s returned no series", chk.Name)
		}
		for _, val := range values {
			if math.IsNaN(val) || math.IsInf(val, 0) {
				return false, fmt.Sprintf("preflight %s returned non-finite value", chk.Name)
			}
			if val < chk.MinValue {
				return false, fmt.Sprintf("preflight %s below minimum: %.4g < %.4g", chk.Name, val, chk.MinValue)
			}
		}
		r.logger.Info("preflight check passed",
			slog.String("check", chk.Name),
			slog.Int("series", len(values)),
			slog.Float64("min_observed", minFloat(values)),
			slog.Float64("threshold", chk.MinValue),
		)
	}
	return true, ""
}

// queryScalar evaluates an instant query that must return exactly one finite value.
func (r *Reconciler) queryScalar(ctx context.Context, baseURL, query string) (float64, error) {
	values, err := r.evalPromInstant(ctx, baseURL, query)
	if err != nil {
		return 0, err
	}
	if len(values) != 1 {
		return 0, fmt.Errorf("prometheus returned %d series, want 1", len(values))
	}
	if math.IsNaN(values[0]) || math.IsInf(values[0], 0) {
		return 0, errors.New("prometheus returned a non-finite value")
	}
	return values[0], nil
}

func (r *Reconciler) evalPromInstant(ctx context.Context, baseURL, query string) ([]float64, error) {
	endpoint := baseURL + "/api/v1/query?query=" + url.QueryEscape(query)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("build prometheus request: %w", err)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := r.preflightHTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("query prometheus: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, fmt.Errorf("read prometheus response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("prometheus HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var parsed promQueryResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("decode prometheus response: %w", err)
	}
	if parsed.Status != "success" {
		msg := parsed.Error
		if msg == "" {
			msg = parsed.ErrorType
		}
		return nil, fmt.Errorf("prometheus status %q: %s", parsed.Status, msg)
	}

	switch parsed.Data.ResultType {
	case "vector":
		var samples []struct {
			Value []json.RawMessage `json:"value"`
		}
		if err := json.Unmarshal(parsed.Data.Result, &samples); err != nil {
			return nil, fmt.Errorf("decode vector result: %w", err)
		}
		out := make([]float64, 0, len(samples))
		for _, s := range samples {
			v, err := parsePromSampleValue(s.Value)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, nil
	case "scalar":
		var sample []json.RawMessage
		if err := json.Unmarshal(parsed.Data.Result, &sample); err != nil {
			return nil, fmt.Errorf("decode scalar result: %w", err)
		}
		v, err := parsePromSampleValue(sample)
		if err != nil {
			return nil, err
		}
		return []float64{v}, nil
	default:
		return nil, fmt.Errorf("unsupported prometheus resultType %q", parsed.Data.ResultType)
	}
}

func parsePromSampleValue(tuple []json.RawMessage) (float64, error) {
	if len(tuple) < 2 {
		return 0, errors.New("malformed prometheus sample tuple")
	}
	var strVal string
	if err := json.Unmarshal(tuple[1], &strVal); err != nil {
		return 0, fmt.Errorf("decode prometheus sample value: %w", err)
	}
	v, err := strconv.ParseFloat(strVal, 64)
	if err != nil {
		return 0, fmt.Errorf("parse prometheus sample value %q: %w", strVal, err)
	}
	return v, nil
}

func minFloat(vals []float64) float64 {
	m := vals[0]
	for _, v := range vals[1:] {
		if v < m {
			m = v
		}
	}
	return m
}
