// Package trigger serves a loopback-only HTTP endpoint that runs the configured refresh
// CronJobs on demand. Operators reach it with kubectl port-forward, so they need no
// batch/v1 write access of their own. Requests carry no parameters: the CronJob names are
// fixed at startup and each Job is a verbatim copy of the CronJob's jobTemplate.
package trigger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/k8s"
)

const (
	maxDrainBytes = 64 * 1024
	runTimeout    = 30 * time.Second
)

// Runner starts a Job from a CronJob (implemented by *k8s.CronJobRunner).
type Runner interface {
	Run(ctx context.Context, cronJobName string) (jobName string, err error)
}

// Config names the CronJob behind each endpoint; an empty name makes it return 404.
type Config struct {
	TagRefreshCronJob  string
	SeedRefreshCronJob string
}

// ValidateLoopbackAddr accepts only a literal loopback IP with a fixed port, so the
// unauthenticated endpoint can never listen on a pod or host address.
func ValidateLoopbackAddr(addr string) error {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return fmt.Errorf("%q must use a literal loopback IP address: %w", addr, err)
	}
	if !ip.IsLoopback() {
		return fmt.Errorf("%q is not a loopback address", addr)
	}
	if port, err := strconv.ParseUint(portStr, 10, 16); err != nil || port == 0 {
		return fmt.Errorf("%q has an invalid port", addr)
	}
	return nil
}

// NewHandler returns the HTTP handler for the trigger endpoint.
func NewHandler(cfg Config, runner Runner, logger *slog.Logger) http.Handler {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	h := &handler{
		targets: map[string]string{
			"/trigger/tag-refresh":  strings.TrimSpace(cfg.TagRefreshCronJob),
			"/trigger/seed-refresh": strings.TrimSpace(cfg.SeedRefreshCronJob),
		},
		runner: runner,
		logger: logger,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("/trigger/", h.handleTrigger)
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
	})
	// A port-forward puts this endpoint on the operator's own localhost, where any web
	// page they open could POST to it.
	return http.NewCrossOriginProtection().Handler(mux)
}

type handler struct {
	targets map[string]string // URL path -> CronJob name
	runner  Runner
	logger  *slog.Logger
}

func (h *handler) handleTrigger(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, maxDrainBytes))

	cronJob := h.targets[r.URL.Path]
	if cronJob == "" {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "trigger not configured"})
		return
	}

	// A client that disconnects must not cancel a create the API server may have applied.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), runTimeout)
	defer cancel()
	jobName, err := h.runner.Run(ctx, cronJob)
	var activeErr *k8s.ActiveJobError
	switch {
	case err == nil:
		h.logger.Info("started manual refresh job", slog.String("cronjob", cronJob), slog.String("job", jobName))
		writeJSON(w, http.StatusCreated, map[string]string{"cronjob": cronJob, "job": jobName})
	case errors.As(err, &activeErr):
		writeJSON(w, http.StatusConflict, map[string]string{
			"error":      "job already active",
			"cronjob":    cronJob,
			"active_job": activeErr.JobName,
		})
	case errors.Is(err, k8s.ErrCronJobNotFound):
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "cronjob not found", "cronjob": cronJob})
	default:
		h.logger.Error("start manual refresh job failed", slog.String("cronjob", cronJob), slog.String("error", err.Error()))
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error(), "cronjob": cronJob})
	}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	body, _ := json.Marshal(payload)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(append(body, '\n'))
}
