package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/k8s"
	"github.com/jomcgi-org/ate-ci-runner/pkg/trigger"
)

// runTrigger serves the refresh trigger in a pod of its own, so that the controller does not need
// permission to create Jobs. With --check it is the probe of that pod.
func runTrigger(ctx context.Context, args []string, logger *slog.Logger) error {
	fs := flag.NewFlagSet("trigger", flag.ContinueOnError)
	var (
		addr      = fs.String("addr", "127.0.0.1:8080", "Loopback IP:port to listen on (non-loopback addresses are rejected)")
		namespace = fs.String("namespace", "", "Kubernetes namespace holding the CronJobs (required)")
		tagCron   = fs.String("tag-refresh-cronjob", "", "CronJob run by POST /trigger/tag-refresh")
		seedCron  = fs.String("seed-refresh-cronjob", "", "CronJob run by POST /trigger/seed-refresh")
		apiURL    = fs.String("k8s-api-url", "", "Optional Kubernetes API server base URL (defaults to in-cluster KUBERNETES_SERVICE_HOST:PORT)")
		tokenFile = fs.String("k8s-token-file", "/var/run/k8s/token", "Projected Kubernetes ServiceAccount token file")
		caFile    = fs.String("k8s-ca-file", "/var/run/k8s/ca.crt", "Kubernetes API server CA bundle PEM path")
		check     = fs.Bool("check", false, "Instead of serving, exit 0 if GET /healthz on --addr returns 200 (for exec probes, because a kubelet cannot reach a loopback listener)")
	)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := trigger.ValidateLoopbackAddr(*addr); err != nil {
		return fmt.Errorf("invalid --addr: %w", err)
	}
	if *check {
		return checkTrigger(ctx, *addr)
	}
	if *namespace == "" {
		return errors.New("--namespace is required")
	}
	if *tagCron == "" && *seedCron == "" {
		return errors.New("--tag-refresh-cronjob or --seed-refresh-cronjob is required")
	}

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	shutdown, failed, err := startTrigger(*addr, k8s.CronJobRunnerConfig{
		APIBaseURL: *apiURL,
		Namespace:  *namespace,
		TokenFile:  *tokenFile,
		CAFile:     *caFile,
	}, trigger.Config{TagRefreshCronJob: *tagCron, SeedRefreshCronJob: *seedCron}, logger)
	if err != nil {
		return err
	}
	defer shutdown()
	select {
	case <-ctx.Done():
		return nil
	case err := <-failed:
		return fmt.Errorf("refresh trigger server failed: %w", err)
	}
}

// startTrigger serves the trigger endpoint until shutdown is called. The channel receives the
// error of a server that stops by itself.
func startTrigger(addr string, jobsCfg k8s.CronJobRunnerConfig, cfg trigger.Config, logger *slog.Logger) (shutdown func(), failed <-chan error, err error) {
	jobs, err := k8s.NewCronJobRunner(jobsCfg)
	if err != nil {
		return nil, nil, fmt.Errorf("create refresh trigger: %w", err)
	}
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, nil, fmt.Errorf("listen for the refresh trigger: %w", err)
	}
	srv := &http.Server{
		Handler:           trigger.NewHandler(cfg, jobs, logger.With("component", "trigger")),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
	}
	errs := make(chan error, 1)
	go func() {
		logger.Info("serving loopback refresh trigger", slog.String("addr", addr))
		if err := srv.Serve(lis); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("refresh trigger server failed", slog.String("error", err.Error()))
			errs <- err
		}
	}()
	return func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}, errs, nil
}

func checkTrigger(ctx context.Context, addr string) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/healthz", nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET /healthz returned HTTP %d", resp.StatusCode)
	}
	return nil
}
