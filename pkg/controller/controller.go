package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jomcgi-org/ate-ci-runner/pkg/provider"
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

// Config configures the provider-agnostic runner controller.
type Config struct {
	MinRunners       int
	MaxRunners       int
	RunnersPerWorker int
	ActorPrefix      string
	SpawnTimeout     time.Duration
}

type runnerStatus int

const (
	runnerIdle runnerStatus = iota
	runnerBusy
)

// Controller reconciles CI job demand from any provider.Provider onto Agent Substrate actors.
type Controller struct {
	mu               sync.Mutex
	runners          map[string]runnerStatus
	desiredTarget    int
	minRunners       int
	maxRunners       int
	runnersPerWorker int
	actorPrefix      string
	spawnTimeout     time.Duration
	provider         provider.Provider
	runtime          substrate.Runtime
	metrics          *Metrics
	logger           *slog.Logger
}

// New constructs a Controller binding a CI provider to an Agent Substrate Runtime.
func New(
	cfg Config,
	prov provider.Provider,
	rt substrate.Runtime,
	metrics *Metrics,
	logger *slog.Logger,
) *Controller {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	if metrics == nil {
		metrics = NewMetrics("", "")
	}
	if cfg.RunnersPerWorker < 1 {
		cfg.RunnersPerWorker = 1
	}
	if cfg.ActorPrefix == "" {
		cfg.ActorPrefix = "ci-runner-"
	}
	return &Controller{
		runners:          make(map[string]runnerStatus),
		minRunners:       cfg.MinRunners,
		maxRunners:       cfg.MaxRunners,
		runnersPerWorker: cfg.RunnersPerWorker,
		actorPrefix:      cfg.ActorPrefix,
		spawnTimeout:     cfg.SpawnTimeout,
		provider:         prov,
		runtime:          rt,
		metrics:          metrics,
		logger:           logger,
	}
}

// HandleEvent processes a batch of job lifecycle and demand notifications from the provider.
func (c *Controller) HandleEvent(ctx context.Context, ev provider.Event) error {
	for _, started := range ev.Started {
		c.handleJobStarted(started)
	}
	for _, completed := range ev.Completed {
		c.handleJobCompleted(ctx, completed)
	}
	if ev.AssignedJobs == nil {
		return nil
	}
	return c.reconcileDesiredCount(ctx, *ev.AssignedJobs)
}

func (c *Controller) handleJobStarted(job provider.JobStarted) {
	c.mu.Lock()
	if _, ok := c.runners[job.RunnerName]; ok {
		c.runners[job.RunnerName] = runnerBusy
	}
	c.mu.Unlock()
	c.logger.Info("job started",
		slog.String("job_id", job.JobID),
		slog.String("runner", job.RunnerName),
	)
}

func (c *Controller) handleJobCompleted(ctx context.Context, job provider.JobCompleted) {
	c.mu.Lock()
	_, tracked := c.runners[job.RunnerName]
	delete(c.runners, job.RunnerName)
	active := len(c.runners)
	desired := c.desiredTarget
	c.mu.Unlock()

	c.updateDemandMetrics(active, desired)
	result := job.Result
	if result == "" {
		result = "unknown"
	}
	c.metrics.jobsCompleted.WithLabelValues(result).Inc()

	c.logger.Info("job completed",
		slog.String("job_id", job.JobID),
		slog.String("runner", job.RunnerName),
		slog.String("result", result),
		slog.Bool("tracked", tracked),
	)

	if job.RunnerName != "" && (tracked || strings.HasPrefix(job.RunnerName, c.actorPrefix)) {
		delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		if err := c.runtime.DeleteRunner(delCtx, job.RunnerName); err != nil {
			c.logger.Warn("delete completed runner actor failed",
				slog.String("runner", job.RunnerName),
				slog.String("error", err.Error()),
			)
		}
	}
}

func (c *Controller) reconcileDesiredCount(ctx context.Context, assignedJobs int) error {
	desired := min(c.maxRunners, c.minRunners+assignedJobs)
	c.mu.Lock()
	current := len(c.runners)
	c.desiredTarget = desired
	c.mu.Unlock()
	c.updateDemandMetrics(current, desired)

	if desired <= current {
		return nil
	}

	scaleUp := desired - current
	c.logger.Info("scaling up ephemeral runners",
		slog.Int("current", current),
		slog.Int("desired", desired),
		slog.Int("scale_up", scaleUp),
	)

	for range scaleUp {
		if err := c.startRunner(ctx); err != nil {
			if isResourceExhausted(err) {
				c.logger.Warn("worker pool at capacity; keeping active runners and waiting for free slot",
					slog.Int("active_runners", c.activeCount()),
					slog.Int("desired", desired),
					slog.String("error", err.Error()),
				)
				return nil
			}
			return err
		}
	}
	return nil
}

func (c *Controller) workersForRunners(runners int) int {
	if runners <= 0 {
		return 0
	}
	return (runners + c.runnersPerWorker - 1) / c.runnersPerWorker
}

func (c *Controller) updateDemandMetrics(active, desired int) {
	c.metrics.runnersActive.Set(float64(active))
	actorWorkers := c.workersForRunners(active)
	desiredWorkers := c.workersForRunners(desired)
	pendingWorkers := max(0, desiredWorkers-actorWorkers)
	c.metrics.SetPoolDemand(actorWorkers, pendingWorkers)
}

func (c *Controller) activeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.runners)
}

func isResourceExhausted(err error) bool {
	type grpcStatus interface {
		GRPCStatus() *status.Status
	}
	var gs grpcStatus
	if errors.As(err, &gs) {
		return gs.GRPCStatus().Code() == codes.ResourceExhausted
	}
	return false
}

func (c *Controller) startRunner(ctx context.Context) error {
	spawnCtx := ctx
	var cancel context.CancelFunc
	if c.spawnTimeout > 0 {
		spawnCtx, cancel = context.WithTimeout(ctx, c.spawnTimeout)
		defer cancel()
	}

	tpl, err := c.runtime.ActiveSeedTemplate(spawnCtx)
	if err != nil {
		c.metrics.spawnsTotal.WithLabelValues("no_seed").Inc()
		return fmt.Errorf("find warm seed: %w", err)
	}

	name := c.actorPrefix + strings.ReplaceAll(uuid.NewString()[:8], "-", "")
	bootstrap, err := c.provider.MintBootstrap(spawnCtx, name)
	if err != nil {
		c.metrics.spawnsTotal.WithLabelValues("bootstrap_error").Inc()
		return fmt.Errorf("mint bootstrap for %s: %w", name, err)
	}

	dur, err := c.runtime.SpawnRunner(spawnCtx, name, tpl, bootstrap)
	if err != nil {
		c.metrics.spawnsTotal.WithLabelValues("spawn_error").Inc()
		return fmt.Errorf("spawn runner %s from %s: %w", name, tpl, err)
	}

	c.mu.Lock()
	c.runners[name] = runnerIdle
	active := len(c.runners)
	desired := c.desiredTarget
	c.mu.Unlock()

	c.updateDemandMetrics(active, desired)
	c.metrics.spawnsTotal.WithLabelValues("ok").Inc()
	c.metrics.spawnDuration.Observe(dur.Seconds())

	c.logger.Info("ephemeral runner started",
		slog.String("provider", c.provider.Name()),
		slog.String("runner", name),
		slog.String("template", tpl),
		slog.Duration("spawn_duration", dur),
		slog.Int("active_runners", active),
	)
	return nil
}

// Reap deletes exited/crashed actors and prunes vanished runners from local tracking.
func (c *Controller) Reap(ctx context.Context) {
	activeOnCluster, exited, err := c.runtime.ListActiveRunners(ctx)
	if err != nil {
		c.logger.Warn("reap list actors failed", slog.String("error", err.Error()))
		return
	}

	for _, name := range exited {
		if err := c.runtime.DeleteRunner(ctx, name); err != nil {
			c.logger.Warn("reap delete exited actor failed",
				slog.String("runner", name),
				slog.String("error", err.Error()),
			)
		} else {
			c.logger.Info("reaped exited runner actor", slog.String("runner", name))
			c.metrics.reapedTotal.Inc()
		}
	}

	c.mu.Lock()
	for name := range c.runners {
		if !activeOnCluster[name] {
			delete(c.runners, name)
		}
	}
	active := len(c.runners)
	desired := c.desiredTarget
	c.mu.Unlock()
	c.updateDemandMetrics(active, desired)
}

// Shutdown deletes any remaining tracked actors when the controller terminates.
func (c *Controller) Shutdown(ctx context.Context) {
	c.mu.Lock()
	names := make([]string, 0, len(c.runners))
	for name := range c.runners {
		names = append(names, name)
	}
	clear(c.runners)
	c.desiredTarget = 0
	c.mu.Unlock()
	c.updateDemandMetrics(0, 0)

	for _, name := range names {
		if err := c.runtime.DeleteRunner(ctx, name); err != nil {
			c.logger.Warn("shutdown delete actor failed",
				slog.String("runner", name),
				slog.String("error", err.Error()),
			)
		}
	}
}

var _ provider.Handler = (*Controller)(nil)
