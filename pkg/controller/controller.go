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

// PodProtector marks WorkerPool pods hosting active actors with a higher Kubernetes
// pod-deletion-cost annotation so HPA/KEDA scale-downs evict idle workers first.
type PodProtector interface {
	ProtectBusyWorkers(ctx context.Context, busyPods map[string]struct{}) error
}

// Config configures the provider-agnostic runner controller.
type Config struct {
	MinRunners       int
	MaxRunners       int
	RunnersPerWorker int
	ActorPrefix      string
	SpawnTimeout     time.Duration
	// DeleteOnShutdown controls whether running jobs are deleted when the controller exits.
	// Defaults to false so routine controller upgrades do not abort active CI jobs.
	DeleteOnShutdown bool
	// SuspendedGracePeriod prevents reaping an untracked SUSPENDED actor that may have been
	// created seconds ago before ResumeActor completed.
	SuspendedGracePeriod time.Duration
	// PodProtector optionally annotates busy WorkerPool pods with controller.kubernetes.io/pod-deletion-cost.
	PodProtector PodProtector
}

type runnerState int

const (
	stateCreating runnerState = iota
	stateIdle
	stateBusy
	stateDeleting
)

type runnerRecord struct {
	state      runnerState
	uid        string
	sourceTag  string
	createdAt  time.Time
	edgeDriven bool // true for webhook/edge spawns; false for level-triggered scale sets
}

// Controller reconciles CI job demand from any provider.Provider onto Agent Substrate actors.
type Controller struct {
	mu                   sync.Mutex
	runners              map[string]*runnerRecord
	externalActive       int
	levelAssignedJobs    int
	hasLevelDemand       bool
	minRunners           int
	maxRunners           int
	runnersPerWorker     int
	actorPrefix          string
	spawnTimeout         time.Duration
	deleteOnShutdown     bool
	suspendedGracePeriod time.Duration
	provider             provider.Provider
	runtime              substrate.Runtime
	podProtector         PodProtector
	metrics              *Metrics
	logger               *slog.Logger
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
	if cfg.SuspendedGracePeriod <= 0 {
		cfg.SuspendedGracePeriod = 2 * time.Minute
	}
	return &Controller{
		runners:              make(map[string]*runnerRecord),
		minRunners:           cfg.MinRunners,
		maxRunners:           cfg.MaxRunners,
		runnersPerWorker:     cfg.RunnersPerWorker,
		actorPrefix:          cfg.ActorPrefix,
		spawnTimeout:         cfg.SpawnTimeout,
		deleteOnShutdown:     cfg.DeleteOnShutdown,
		suspendedGracePeriod: cfg.SuspendedGracePeriod,
		provider:             prov,
		runtime:              rt,
		podProtector:         cfg.PodProtector,
		metrics:              metrics,
		logger:               logger,
	}
}

// HandleEvent processes a batch of job lifecycle and demand notifications from the provider.
func (c *Controller) HandleEvent(ctx context.Context, ev provider.Event) error {
	for _, started := range ev.Started {
		c.handleJobStarted(started)
	}
	var firstDeleteErr error
	for _, completed := range ev.Completed {
		if err := c.handleJobCompleted(ctx, completed); err != nil && firstDeleteErr == nil {
			firstDeleteErr = err
		}
	}
	if ev.SpawnRequests > 0 {
		if err := c.spawnEdge(ctx, ev.SpawnRequests); err != nil {
			return err
		}
	}
	if ev.AssignedJobs != nil {
		if err := c.reconcileLevelDemand(ctx, *ev.AssignedJobs); err != nil {
			return err
		}
	} else if ev.RetryPending {
		if err := c.retryLevelDemand(ctx); err != nil {
			return err
		}
	}
	return firstDeleteErr
}

func normalizeResult(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "succeeded", "success":
		return "succeeded"
	case "failed", "failure", "error":
		return "failed"
	case "cancelled", "canceled":
		return "cancelled"
	default:
		return "unknown"
	}
}

func (c *Controller) handleJobStarted(job provider.JobStarted) {
	c.mu.Lock()
	if rec, ok := c.runners[job.RunnerName]; ok && rec.state == stateIdle {
		rec.state = stateBusy
	}
	c.mu.Unlock()
	c.logger.Info("job started",
		slog.String("job_id", job.JobID),
		slog.String("runner", job.RunnerName),
	)
}

func (c *Controller) handleJobCompleted(ctx context.Context, job provider.JobCompleted) error {
	if job.RunnerName == "" {
		return nil
	}

	c.mu.Lock()
	rec, tracked := c.runners[job.RunnerName]
	var uid string
	shouldRecordMetric := false
	shouldDelete := false
	if tracked {
		uid = rec.uid
		if rec.state == stateCreating {
			// Still mid-creation; let the creation path handle cleanup if needed.
			c.mu.Unlock()
			return nil
		}
		if rec.state != stateDeleting {
			rec.state = stateDeleting
			shouldRecordMetric = true
		}
		shouldDelete = true
	} else if strings.HasPrefix(job.RunnerName, c.actorPrefix) {
		// Unadopted actor from before restart; track in stateDeleting so Reap
		// retries deletion if DeleteRunner fails transiently.
		c.runners[job.RunnerName] = &runnerRecord{
			state:     stateDeleting,
			createdAt: time.Now(),
		}
		shouldDelete = true
	}
	c.publishMetricsLocked()
	c.mu.Unlock()

	result := normalizeResult(job.Result)
	if shouldRecordMetric {
		c.metrics.jobsCompleted.WithLabelValues(result).Inc()
	}

	c.logger.Info("job completed",
		slog.String("job_id", job.JobID),
		slog.String("runner", job.RunnerName),
		slog.String("result", result),
		slog.Bool("tracked", tracked),
	)

	if !shouldDelete {
		return nil
	}

	delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if err := c.runtime.DeleteRunner(delCtx, job.RunnerName, uid); err != nil {
		c.logger.Warn("delete completed runner actor failed; will retry on reap",
			slog.String("runner", job.RunnerName),
			slog.String("error", err.Error()),
		)
		if isTransientActorRPCError(ctx, err) {
			return nil
		}
		return err
	}

	c.mu.Lock()
	delete(c.runners, job.RunnerName)
	c.publishMetricsLocked()
	c.mu.Unlock()
	return nil
}

func (c *Controller) spawnEdge(ctx context.Context, count int) error {
	for range count {
		if err := c.reserveAndStartRunner(ctx, true); err != nil {
			return err
		}
	}
	return nil
}

func (c *Controller) reconcileLevelDemand(ctx context.Context, assignedJobs int) error {
	c.mu.Lock()
	c.hasLevelDemand = true
	c.levelAssignedJobs = max(0, assignedJobs)
	effectiveMax := c.effectiveMaxRunnersLocked()
	desired := min(effectiveMax, c.minRunners+c.levelAssignedJobs)
	current := c.nonDeletingCountLocked()
	// Level demand is clamped to effectiveMax and never reaches reserveAndStartRunner's limit
	// check, so count jobs that wait for a slot here (idle standbys alone do not count).
	if current >= effectiveMax && c.levelAssignedJobs > effectiveMax {
		c.metrics.capacityExhausted.WithLabelValues(capacityReasonMaxRunners).Inc()
	}
	c.publishMetricsLocked()
	c.mu.Unlock()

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
		if err := c.reserveAndStartRunner(ctx, false); err != nil {
			if errors.Is(err, provider.ErrAtCapacity) || isResourceExhausted(err) {
				c.logger.Warn("worker pool at capacity; keeping active runners and retrying later",
					slog.Int("active_runners", c.activeCount()),
					slog.Int("desired", desired),
					slog.String("error", err.Error()),
				)
				return nil
			}
			if isTransientActorRPCError(ctx, err) {
				c.logger.Warn("transient runner spawn failure; keeping session alive and retrying on reap",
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

func (c *Controller) retryLevelDemand(ctx context.Context) error {
	c.mu.Lock()
	if !c.hasLevelDemand {
		c.mu.Unlock()
		return nil
	}
	assigned := c.levelAssignedJobs
	c.mu.Unlock()
	return c.reconcileLevelDemand(ctx, assigned)
}

func (c *Controller) nonDeletingCountLocked() int {
	n := 0
	for _, rec := range c.runners {
		if rec.state != stateDeleting {
			n++
		}
	}
	return n
}

func (c *Controller) effectiveMaxRunnersLocked() int {
	return max(0, c.maxRunners-c.externalActive)
}

func (c *Controller) desiredCountLocked() int {
	active := c.nonDeletingCountLocked()
	if c.hasLevelDemand {
		return max(active, min(c.effectiveMaxRunnersLocked(), c.minRunners+c.levelAssignedJobs))
	}
	return active
}

func (c *Controller) workersForRunners(runners int) int {
	if runners <= 0 {
		return 0
	}
	return (runners + c.runnersPerWorker - 1) / c.runnersPerWorker
}

func (c *Controller) publishMetricsLocked() {
	active := c.nonDeletingCountLocked()
	desired := c.desiredCountLocked()
	c.metrics.SetActorCounts(active, desired)
	c.metrics.SetExternalActors(c.externalActive)
	actorWorkers := c.workersForRunners(active + c.externalActive)
	desiredWorkers := c.workersForRunners(desired + c.externalActive)
	pendingWorkers := max(0, desiredWorkers-actorWorkers)
	c.metrics.SetPoolDemand(actorWorkers, pendingWorkers)
}

func (c *Controller) activeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nonDeletingCountLocked()
}

func grpcCode(err error) (codes.Code, bool) {
	type grpcStatus interface {
		GRPCStatus() *status.Status
	}
	var gs grpcStatus
	if errors.As(err, &gs) {
		return gs.GRPCStatus().Code(), true
	}
	return codes.OK, false
}

func isResourceExhausted(err error) bool {
	code, ok := grpcCode(err)
	return ok && code == codes.ResourceExhausted
}

// isTransientActorRPCError reports whether err is a transient per-actor RPC
// timeout or contention error (DeadlineExceeded, Aborted, ResourceExhausted, or
// a local context.DeadlineExceeded while parentCtx is still live) that should
// be logged and retried asynchronously rather than tearing down the provider
// listener session.
func isTransientActorRPCError(parentCtx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if parentCtx != nil && parentCtx.Err() != nil {
		return false
	}
	if code, ok := grpcCode(err); ok {
		switch code {
		case codes.DeadlineExceeded, codes.Aborted, codes.ResourceExhausted:
			return true
		default:
			return false
		}
	}
	return errors.Is(err, context.DeadlineExceeded)
}

func (c *Controller) reserveAndStartRunner(ctx context.Context, edgeDriven bool) error {
	name := c.actorPrefix + strings.ReplaceAll(uuid.NewString()[:8], "-", "")

	// Reserve capacity & runner name BEFORE any remote calls (fixes H5 & H6 races).
	c.mu.Lock()
	if c.nonDeletingCountLocked() >= c.effectiveMaxRunnersLocked() {
		c.mu.Unlock()
		c.metrics.capacityExhausted.WithLabelValues(capacityReasonMaxRunners).Inc()
		return provider.ErrAtCapacity
	}
	c.runners[name] = &runnerRecord{
		state:      stateCreating,
		createdAt:  time.Now(),
		edgeDriven: edgeDriven,
	}
	c.publishMetricsLocked()
	c.mu.Unlock()

	releaseReservation := true
	defer func() {
		if releaseReservation {
			c.mu.Lock()
			delete(c.runners, name)
			c.publishMetricsLocked()
			c.mu.Unlock()
		}
	}()

	spawnCtx := ctx
	var cancel context.CancelFunc
	if c.spawnTimeout > 0 {
		spawnCtx, cancel = context.WithTimeout(ctx, c.spawnTimeout)
		defer cancel()
	}

	seed, err := c.runtime.ActiveSeed(spawnCtx)
	if err != nil {
		c.metrics.spawnsTotal.WithLabelValues("no_seed").Inc()
		return fmt.Errorf("find warm seed: %w", err)
	}
	c.metrics.SetWarmTagTimestamp(seed.TagCreateTime)

	bootstrap, err := c.provider.MintBootstrap(spawnCtx, name)
	if err != nil {
		c.metrics.spawnsTotal.WithLabelValues("bootstrap_error").Inc()
		return fmt.Errorf("mint bootstrap for %s: %w", name, err)
	}

	res, err := c.runtime.SpawnRunner(spawnCtx, name, seed, bootstrap)
	if err != nil {
		if isResourceExhausted(err) {
			c.metrics.spawnsTotal.WithLabelValues("at_capacity").Inc()
			c.metrics.capacityExhausted.WithLabelValues(capacityReasonWorkerPool).Inc()
		} else {
			c.metrics.spawnsTotal.WithLabelValues("spawn_error").Inc()
		}
		// If SpawnRunner failed with a transient RPC timeout or abort,
		// CreateActor may have succeeded and the inline rollback delete may
		// also have timed out. Keep the actor tracked in stateDeleting so Reap
		// confirms cleanup asynchronously and never mistakenly adopts it.
		if isTransientActorRPCError(ctx, err) && !isResourceExhausted(err) {
			c.mu.Lock()
			if rec, ok := c.runners[name]; ok {
				rec.state = stateDeleting
			}
			c.publishMetricsLocked()
			c.mu.Unlock()
			releaseReservation = false
		}
		return fmt.Errorf("spawn runner %s from %s: %w", name, seed.TemplateName, err)
	}

	c.mu.Lock()
	if rec, ok := c.runners[name]; ok {
		rec.state = stateIdle
		rec.uid = res.UID
		rec.sourceTag = seed.SourceTag
	}
	active := c.nonDeletingCountLocked()
	c.publishMetricsLocked()
	c.mu.Unlock()
	releaseReservation = false

	c.metrics.spawnsTotal.WithLabelValues("ok").Inc()
	c.metrics.spawnDuration.Observe(res.Duration.Seconds())

	c.logger.Info("ephemeral runner started",
		slog.String("provider", c.provider.Name()),
		slog.String("runner", name),
		slog.String("template", seed.TemplateName),
		slog.String("source_tag", seed.SourceTag),
		slog.Duration("spawn_duration", res.Duration),
		slog.Int("active_runners", active),
	)
	return nil
}

// Reap deletes exited/crashed actors (never killing in-flight creating actors), retries
// failed deletions, adopts running actors after controller restart, prunes vanished runners
// created before the sweep began, and retries unsatisfied level-triggered demand.
func (c *Controller) Reap(ctx context.Context) {
	sweepStart := time.Now()
	reapCtx, reapCancel := context.WithTimeout(ctx, 15*time.Second)
	defer reapCancel()
	clusterState, err := c.runtime.ListActiveRunners(reapCtx)
	if err != nil {
		c.logger.Warn("reap list actors failed", slog.String("error", err.Error()))
		return
	}
	activeOnCluster := clusterState.Active
	exited := clusterState.Exited
	externalActive := clusterState.ExternalActive

	if c.podProtector != nil {
		if err := c.podProtector.ProtectBusyWorkers(reapCtx, clusterState.BusyWorkerPods); err != nil {
			c.logger.Warn("protect busy worker pods failed", slog.String("error", err.Error()))
		}
	}

	// Retry any pending stateDeleting records first.
	c.mu.Lock()
	var retryDeletes []substrate.ActorInfo
	for name, rec := range c.runners {
		if rec.state == stateDeleting {
			retryDeletes = append(retryDeletes, substrate.ActorInfo{Name: name, UID: rec.uid})
		}
	}
	c.mu.Unlock()

	handledDeletes := make(map[string]struct{}, len(retryDeletes))
	for _, info := range retryDeletes {
		handledDeletes[info.Name] = struct{}{}
		if err := c.runtime.DeleteRunner(reapCtx, info.Name, info.UID); err != nil {
			c.logger.Warn("reap retry delete failed", slog.String("runner", info.Name), slog.String("error", err.Error()))
		} else {
			c.mu.Lock()
			delete(c.runners, info.Name)
			c.publishMetricsLocked()
			c.mu.Unlock()
		}
	}

	// Delete exited/crashed/old-suspended actors, skipping anything currently being created
	// or already handled by retryDeletes in this sweep.
	for _, info := range exited {
		if _, handled := handledDeletes[info.Name]; handled {
			continue
		}
		c.mu.Lock()
		rec, tracked := c.runners[info.Name]
		isCreating := tracked && rec.state == stateCreating
		c.mu.Unlock()
		if isCreating {
			continue
		}
		if !tracked && !info.CreateTime.IsZero() && sweepStart.Sub(info.CreateTime) < c.suspendedGracePeriod {
			// Untracked recently-created actor in SUSPENDED state: allow Create->Resume to finish.
			continue
		}
		if err := c.runtime.DeleteRunner(reapCtx, info.Name, info.UID); err != nil {
			c.logger.Warn("reap delete exited actor failed",
				slog.String("runner", info.Name),
				slog.String("error", err.Error()),
			)
		} else {
			c.logger.Info("reaped exited runner actor", slog.String("runner", info.Name))
			c.metrics.reapedTotal.Inc()
			c.mu.Lock()
			delete(c.runners, info.Name)
			c.publishMetricsLocked()
			c.mu.Unlock()
		}
	}

	c.mu.Lock()
	// Adopt running actors left over from a previous controller pod instance (H6),
	// skipping any actor already handled by retryDeletes in this sweep.
	for name, info := range activeOnCluster {
		if _, handled := handledDeletes[name]; handled {
			continue
		}
		if _, exists := c.runners[name]; !exists {
			createdAt := info.CreateTime
			if createdAt.IsZero() {
				createdAt = sweepStart
			}
			c.runners[name] = &runnerRecord{
				state:     stateBusy,
				uid:       info.UID,
				sourceTag: info.SourceTag,
				createdAt: createdAt,
			}
			c.logger.Info("adopted running runner actor", slog.String("runner", name))
		}
	}
	// Prune only runners created BEFORE sweepStart that are absent from cluster state (H5).
	for name, rec := range c.runners {
		if rec.state == stateCreating || rec.state == stateDeleting {
			continue
		}
		if !rec.createdAt.Before(sweepStart) {
			continue
		}
		if _, ok := activeOnCluster[name]; !ok {
			delete(c.runners, name)
		}
	}
	c.externalActive = externalActive
	c.publishMetricsLocked()
	c.mu.Unlock()

	if seed, err := c.runtime.ActiveSeed(reapCtx); err == nil {
		c.metrics.SetWarmTagTimestamp(seed.TagCreateTime)
		c.recycleStaleIdleRunner(reapCtx, seed.SourceTag)
	}

	// Retry unsatisfied level-triggered demand in case HPA added worker capacity
	// or a stale idle runner was just recycled onto a newer warm tag (H12).
	if err := c.retryLevelDemand(ctx); err != nil {
		c.logger.Warn("reap retry demand failed", slog.String("error", err.Error()))
	}
}

// recycleStaleIdleRunner lazily recycles at most one idle level-triggered runner
// whose sourceTag lags latestTag. Busy runners, adopted runners, and edge-driven
// runners are never touched, and recycling is skipped when a spawn or delete is
// already in flight, when acquired jobs have not yet reported JobStarted, or
// when current capacity is unsatisfied. Callers invoke retryLevelDemand
// immediately afterward to replenish the recycled slot on the new warm tag.
func (c *Controller) recycleStaleIdleRunner(ctx context.Context, latestTag string) {
	if latestTag == "" {
		return
	}

	c.mu.Lock()
	if !c.hasLevelDemand {
		c.mu.Unlock()
		return
	}
	busyCount := 0
	var candidateName string
	var candidate *runnerRecord
	for name, rec := range c.runners {
		switch rec.state {
		case stateCreating, stateDeleting:
			c.mu.Unlock()
			return
		case stateBusy:
			busyCount++
		case stateIdle:
			if rec.edgeDriven || rec.sourceTag == latestTag {
				continue
			}
			if candidate == nil || rec.createdAt.Before(candidate.createdAt) ||
				(rec.createdAt.Equal(candidate.createdAt) && name < candidateName) {
				candidateName = name
				candidate = rec
			}
		}
	}
	if candidate == nil {
		c.mu.Unlock()
		return
	}
	if busyCount < c.levelAssignedJobs {
		c.mu.Unlock()
		return
	}
	current := c.nonDeletingCountLocked()
	targetDemand := c.minRunners + c.levelAssignedJobs
	desired := min(c.effectiveMaxRunnersLocked(), targetDemand)
	if current < desired {
		c.mu.Unlock()
		return
	}
	if c.minRunners > 0 && c.effectiveMaxRunnersLocked() < min(current, targetDemand) {
		c.mu.Unlock()
		return
	}

	oldTag := candidate.sourceTag
	uid := candidate.uid
	candidate.state = stateDeleting
	c.publishMetricsLocked()
	c.mu.Unlock()

	c.logger.Info("recycling stale idle runner for new warm tag",
		slog.String("runner", candidateName),
		slog.String("old_source_tag", oldTag),
		slog.String("new_source_tag", latestTag),
	)

	if err := c.runtime.DeleteRunner(ctx, candidateName, uid); err != nil {
		c.logger.Warn("recycle stale idle runner delete failed; will retry on reap",
			slog.String("runner", candidateName),
			slog.String("old_source_tag", oldTag),
			slog.String("new_source_tag", latestTag),
			slog.String("error", err.Error()),
		)
		return
	}

	c.mu.Lock()
	delete(c.runners, candidateName)
	c.publishMetricsLocked()
	c.mu.Unlock()
	c.metrics.recycledTotal.Inc()
}

// Shutdown optionally deletes tracked actors when the controller terminates.
// When DeleteOnShutdown is false (default), running jobs continue uninterrupted across rollouts.
func (c *Controller) Shutdown(ctx context.Context) {
	if !c.deleteOnShutdown {
		return
	}
	c.mu.Lock()
	toDelete := make([]substrate.ActorInfo, 0, len(c.runners))
	for name, rec := range c.runners {
		toDelete = append(toDelete, substrate.ActorInfo{Name: name, UID: rec.uid})
	}
	clear(c.runners)
	c.hasLevelDemand = false
	c.levelAssignedJobs = 0
	c.publishMetricsLocked()
	c.mu.Unlock()

	for _, info := range toDelete {
		if err := c.runtime.DeleteRunner(ctx, info.Name, info.UID); err != nil {
			c.logger.Warn("shutdown delete actor failed",
				slog.String("runner", info.Name),
				slog.String("error", err.Error()),
			)
		}
	}
}

var _ provider.Handler = (*Controller)(nil)
