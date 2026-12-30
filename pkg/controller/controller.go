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

// DefaultMaxConcurrentSpawns is used when Config.MaxConcurrentSpawns is not positive.
const DefaultMaxConcurrentSpawns = 4

// Config configures the provider-agnostic runner controller.
type Config struct {
	MinRunners       int
	MaxRunners       int
	RunnersPerWorker int
	ActorPrefix      string
	// ExcludeActorPrefix names actors of another controller in the atespace whose prefix starts with
	// ActorPrefix. The controller never deletes them.
	ExcludeActorPrefix string
	SpawnTimeout       time.Duration
	// MaxConcurrentSpawns bounds how many runners the controller starts at the same time,
	// across all overlapping scale-ups.
	// Defaults to DefaultMaxConcurrentSpawns.
	MaxConcurrentSpawns int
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
	createdAt  time.Time // when the slot was reserved, or the actor's create time when adopted
	readyAt    time.Time // when stateCreating became stateIdle; zero until then and when adopted
	edgeDriven bool      // true for webhook/edge spawns; false for level-triggered scale sets
}

// startedDuringSweep reports whether the runner was still starting at some point since
// sweepStart. A cluster listing from that sweep can predate the start, so it is no evidence that
// the runner exited or vanished.
func (r *runnerRecord) startedDuringSweep(sweepStart time.Time) bool {
	return r.state == stateCreating || (!r.readyAt.IsZero() && !r.readyAt.Before(sweepStart))
}

// Controller reconciles CI job demand from any provider.Provider onto Agent Substrate actors.
type Controller struct {
	mu                   sync.Mutex
	runners              map[string]*runnerRecord
	externalActive       int
	deletingSince        DeletionTracker
	levelAssignedJobs    int
	hasLevelDemand       bool
	minRunners           int
	maxRunners           int
	runnersPerWorker     int
	actorPrefix          string
	excludeActorPrefix   string
	spawnTimeout         time.Duration
	maxConcurrentSpawns  int
	spawnSem             chan struct{} // one element per spawn in flight, controller-wide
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
	if cfg.MaxConcurrentSpawns <= 0 {
		cfg.MaxConcurrentSpawns = DefaultMaxConcurrentSpawns
	}
	return &Controller{
		runners:              make(map[string]*runnerRecord),
		minRunners:           cfg.MinRunners,
		maxRunners:           cfg.MaxRunners,
		runnersPerWorker:     cfg.RunnersPerWorker,
		actorPrefix:          cfg.ActorPrefix,
		excludeActorPrefix:   cfg.ExcludeActorPrefix,
		spawnTimeout:         cfg.SpawnTimeout,
		maxConcurrentSpawns:  cfg.MaxConcurrentSpawns,
		spawnSem:             make(chan struct{}, cfg.MaxConcurrentSpawns),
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
	// Record the new demand before the blocking deletes below. Otherwise a concurrent Reap
	// replaces the completed runners for jobs that no longer exist.
	c.applyStartedAndDemand(ev)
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
	if ev.AssignedJobs != nil || ev.RetryPending {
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

// applyStartedAndDemand records the started jobs and the assigned-job count of ev in one step.
func (c *Controller) applyStartedAndDemand(ev provider.Event) {
	c.mu.Lock()
	for _, job := range ev.Started {
		if rec, ok := c.runners[job.RunnerName]; ok && rec.state == stateIdle {
			rec.state = stateBusy
		}
	}
	if ev.AssignedJobs != nil {
		c.hasLevelDemand = true
		c.levelAssignedJobs = max(0, *ev.AssignedJobs)
		c.publishMetricsLocked()
	}
	c.mu.Unlock()

	for _, job := range ev.Started {
		c.logger.Info("job started",
			slog.String("job_id", job.JobID),
			slog.String("runner", job.RunnerName),
		)
	}
}

// ownsActor reports whether an actor name belongs to this controller. Job events can name any actor
// in the atespace, such as a session of the remote pod.
func (c *Controller) ownsActor(name string) bool {
	return strings.HasPrefix(name, c.actorPrefix) &&
		(c.excludeActorPrefix == "" || !strings.HasPrefix(name, c.excludeActorPrefix))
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
	} else if c.ownsActor(job.RunnerName) {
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
	c.mu.Lock()
	free := max(0, c.effectiveMaxRunnersLocked()-c.nonDeletingCountLocked())
	names := c.reserveRunnersLocked(min(count, free), true)
	c.mu.Unlock()

	fatal, retryable := c.startReservedRunners(ctx, names)
	if fatal != nil {
		return fatal
	}
	if retryable != nil {
		return retryable
	}
	if len(names) < count {
		c.metrics.capacityExhausted.WithLabelValues(capacityReasonMaxRunners).Inc()
		return provider.ErrAtCapacity
	}
	return nil
}

// retryLevelDemand starts the runners missing from the last known demand. It reads the demand
// and reserves under one lock, so it always uses the newest value.
func (c *Controller) retryLevelDemand(ctx context.Context) error {
	c.mu.Lock()
	if !c.hasLevelDemand {
		c.mu.Unlock()
		return nil
	}
	plan := c.reserveLevelDemandLocked()
	c.mu.Unlock()
	return c.startLevelScaleUp(ctx, plan)
}

// levelScaleUp is the outcome of one locked level-demand reservation.
type levelScaleUp struct {
	current int
	desired int
	names   []string // reserved in stateCreating, not started yet
}

// reserveLevelDemandLocked reserves every runner missing from the current level demand. All
// slots are taken before the lock is released, so a concurrent reconcile counts them and does
// not spawn for the same jobs.
func (c *Controller) reserveLevelDemandLocked() levelScaleUp {
	effectiveMax := c.effectiveMaxRunnersLocked()
	plan := levelScaleUp{
		current: c.nonDeletingCountLocked(),
		desired: min(effectiveMax, c.minRunners+c.levelAssignedJobs),
	}
	// Level demand is clamped to effectiveMax, so count jobs that wait for a slot here
	// (idle standbys alone do not count).
	if plan.current >= effectiveMax && c.levelAssignedJobs > effectiveMax {
		c.metrics.capacityExhausted.WithLabelValues(capacityReasonMaxRunners).Inc()
	}
	plan.names = c.reserveRunnersLocked(plan.desired-plan.current, false)
	return plan
}

func (c *Controller) startLevelScaleUp(ctx context.Context, plan levelScaleUp) error {
	if len(plan.names) == 0 {
		return nil
	}
	c.logger.Info("scaling up ephemeral runners",
		slog.Int("current", plan.current),
		slog.Int("desired", plan.desired),
		slog.Int("scale_up", len(plan.names)),
	)

	fatal, retryable := c.startReservedRunners(ctx, plan.names)
	if fatal != nil {
		return fatal
	}
	if retryable != nil {
		msg := "transient runner spawn failure; keeping session alive and retrying on reap"
		if isAtCapacity(retryable) {
			msg = "worker pool at capacity; keeping active runners and retrying later"
		}
		c.logger.Warn(msg,
			slog.Int("active_runners", c.activeCount()),
			slog.Int("desired", plan.desired),
			slog.String("error", retryable.Error()),
		)
	}
	return nil
}

// reserveRunnersLocked records n new runners in stateCreating and returns their names. Callers
// must pass the names to startReservedRunners, which starts or releases each of them.
func (c *Controller) reserveRunnersLocked(n int, edgeDriven bool) []string {
	var names []string
	for range n {
		name := c.actorPrefix + strings.ReplaceAll(uuid.NewString()[:8], "-", "")
		c.runners[name] = &runnerRecord{
			state:      stateCreating,
			createdAt:  time.Now(),
			edgeDriven: edgeDriven,
		}
		names = append(names, name)
	}
	c.publishMetricsLocked()
	return names
}

func (c *Controller) releaseReservations(names []string) {
	if len(names) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, name := range names {
		delete(c.runners, name)
	}
	c.publishMetricsLocked()
}

// acquireSpawnSlot waits for a controller-wide spawn slot. It returns false, without a slot, once
// ctx is done.
func (c *Controller) acquireSpawnSlot(ctx context.Context) bool {
	select {
	case c.spawnSem <- struct{}{}:
	case <-ctx.Done():
		return false
	}
	// select picks at random when both cases are ready.
	if ctx.Err() != nil {
		c.releaseSpawnSlot()
		return false
	}
	return true
}

func (c *Controller) releaseSpawnSlot() { <-c.spawnSem }

// startReservedRunners starts reserved runners. Overlapping calls share maxConcurrentSpawns
// slots. The first error, or a cancelled ctx, releases every reservation that has not started.
// Spawns already in flight run to completion before the call returns. It reports the first
// fatal error and the first error that a later retry can clear.
func (c *Controller) startReservedRunners(ctx context.Context, names []string) (fatal, retryable error) {
	var (
		mu   sync.Mutex // guards next, fatal, and retryable
		next int
		wg   sync.WaitGroup
	)
	// claimCtx ends when ctx does or when no reservation is left to claim, so that workers do
	// not wait for a slot they cannot use.
	claimCtx, stopClaims := context.WithCancel(ctx)
	defer stopClaims()

	claim := func() (string, bool) {
		mu.Lock()
		defer mu.Unlock()
		if next == len(names) {
			return "", false
		}
		name := names[next]
		next++
		if next == len(names) {
			stopClaims()
		}
		return name, true
	}
	// releaseUnstarted reports whether any reservation was left to release.
	releaseUnstarted := func() bool {
		mu.Lock()
		unstarted := names[next:]
		next = len(names)
		mu.Unlock()
		stopClaims()
		c.releaseReservations(unstarted)
		return len(unstarted) > 0
	}
	record := func(err error) {
		mu.Lock()
		defer mu.Unlock()
		if isAtCapacity(err) || isTransientActorRPCError(ctx, err) {
			if retryable == nil {
				retryable = err
			}
		} else if fatal == nil {
			fatal = err
		}
	}
	for range min(c.maxConcurrentSpawns, len(names)) {
		wg.Go(func() {
			for {
				if !c.acquireSpawnSlot(claimCtx) {
					// Reservations can only be left here when ctx itself was cancelled.
					if releaseUnstarted() {
						record(fmt.Errorf("start reserved runners: %w", ctx.Err()))
					}
					return
				}
				name, ok := claim()
				if !ok {
					c.releaseSpawnSlot()
					return
				}
				err := c.startRunner(ctx, name)
				if err != nil {
					record(err)
					releaseUnstarted()
				}
				c.releaseSpawnSlot()
				if err != nil {
					return
				}
			}
		})
	}
	wg.Wait()
	return fatal, retryable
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

// isAtCapacity reports whether err means that no runner slot or worker is free right now.
func isAtCapacity(err error) bool {
	return errors.Is(err, provider.ErrAtCapacity) || isResourceExhausted(err)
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

// startRunner spawns the runner reserved as name. On failure it releases the reservation, or
// keeps it in stateDeleting when the actor may still exist.
func (c *Controller) startRunner(ctx context.Context, name string) error {
	releaseReservation := true
	defer func() {
		if releaseReservation {
			c.releaseReservations([]string{name})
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
		rec.readyAt = time.Now()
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

// Reap deletes exited/crashed actors (never killing actors that were still starting when the
// sweep began), retries failed deletions, adopts running actors after controller restart, prunes
// vanished runners that were ready before the sweep began, yields an idle runner's slot to a
// waiting external actor, and retries unsatisfied level-triggered demand.
func (c *Controller) Reap(ctx context.Context) {
	sweepStart := time.Now()
	reapCtx, reapCancel := context.WithTimeout(ctx, reapStepTimeout)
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

	c.mu.Lock()
	c.metrics.SetDeletingActors(c.deletingSince.Observe(exited, sweepStart))
	// Retry any pending stateDeleting records first.
	var deletes []reapDelete
	for name, rec := range c.runners {
		if rec.state == stateDeleting {
			deletes = append(deletes, reapDelete{name: name, uid: rec.uid, retry: true})
		}
	}
	handledDeletes := make(map[string]struct{}, len(deletes))
	for _, d := range deletes {
		handledDeletes[d.name] = struct{}{}
	}
	// Delete exited/crashed/old-suspended actors, skipping anything that was still starting
	// when the sweep began or that is already in deletes.
	for _, info := range exited {
		if _, handled := handledDeletes[info.Name]; handled {
			continue
		}
		rec, tracked := c.runners[info.Name]
		if tracked && rec.startedDuringSweep(sweepStart) {
			continue
		}
		if !tracked && !info.CreateTime.IsZero() && sweepStart.Sub(info.CreateTime) < c.suspendedGracePeriod {
			// Untracked recently-created actor in SUSPENDED state: allow Create->Resume to finish.
			continue
		}
		deletes = append(deletes, reapDelete{name: info.Name, uid: info.UID})
	}
	c.mu.Unlock()
	deleteCtx, deleteCancel := context.WithTimeout(ctx, reapDeletesTimeout)
	ForEachDelete(deleteCtx, len(deletes), func(i int) { c.reapActor(deleteCtx, deletes[i]) })
	deleteCancel()

	c.mu.Lock()
	// Adopt running actors left over from a previous controller pod instance,
	// skipping any actor whose pending delete was retried in this sweep.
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
	// Prune only runners created and ready BEFORE sweepStart that are absent from cluster state.
	for name, rec := range c.runners {
		if rec.state == stateDeleting || rec.startedDuringSweep(sweepStart) {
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

	// Slow deletes can have used up reapCtx.
	idleCtx, idleCancel := context.WithTimeout(ctx, reapStepTimeout)
	defer idleCancel()
	yielded := c.yieldIdleRunnerForExternal(idleCtx)

	if seed, err := c.runtime.ActiveSeed(idleCtx); err == nil {
		c.metrics.SetWarmTagTimestamp(seed.TagCreateTime)
		if !yielded {
			c.recycleStaleIdleRunner(idleCtx, seed.SourceTag)
		}
	}

	// Retry unsatisfied level-triggered demand in case HPA added worker capacity
	// or a stale idle runner was just recycled onto a newer warm tag.
	if err := c.retryLevelDemand(ctx); err != nil {
		c.logger.Warn("reap retry demand failed", slog.String("error", err.Error()))
	}
}

// reapDelete is one delete of a sweep.
type reapDelete struct {
	name, uid string
	retry     bool // repeats an earlier delete of a tracked runner, instead of reaping an exited actor
}

// reapActor deletes one actor and forgets its runner. It has a timeout of its own, so that one
// slow delete does not use up the time of the others.
func (c *Controller) reapActor(ctx context.Context, d reapDelete) {
	ctx, cancel := context.WithTimeout(ctx, reapStepTimeout)
	defer cancel()
	if err := c.runtime.DeleteRunner(ctx, d.name, d.uid); err != nil {
		msg := "reap delete exited actor failed"
		if d.retry {
			msg = "reap retry delete failed"
		}
		c.logger.Warn(msg, slog.String("runner", d.name), slog.String("error", err.Error()))
		return
	}
	if !d.retry {
		c.logger.Info("reaped exited runner actor", slog.String("runner", d.name))
		c.metrics.reapedTotal.Inc()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.runners, d.name)
	c.publishMetricsLocked()
}

// yieldIdleRunnerForExternal deletes at most one idle level-triggered runner when the tracked
// runners exceed the capacity left by external actors (such as tag-refresh maintenance).
// Without it, idle standbys that already fill every slot starve an external actor that waits
// for a worker. Busy, adopted, and edge-driven runners are never touched, and nothing is
// deleted while a spawn or delete is in flight or while acquired jobs have not yet reported
// JobStarted. It reports whether it attempted an eviction. A failed delete stays in
// stateDeleting, so the next Reap retries it.
func (c *Controller) yieldIdleRunnerForExternal(ctx context.Context) bool {
	c.mu.Lock()
	if !c.hasLevelDemand || c.externalActive <= 0 {
		c.mu.Unlock()
		return false
	}
	busyCount := 0
	var candidateName string
	var candidate *runnerRecord
	for name, rec := range c.runners {
		switch rec.state {
		case stateCreating, stateDeleting:
			c.mu.Unlock()
			return false
		case stateBusy:
			busyCount++
		case stateIdle:
			if rec.edgeDriven {
				continue
			}
			if candidate == nil || rec.createdAt.Before(candidate.createdAt) ||
				(rec.createdAt.Equal(candidate.createdAt) && name < candidateName) {
				candidateName = name
				candidate = rec
			}
		}
	}
	current := c.nonDeletingCountLocked()
	effectiveMax := c.effectiveMaxRunnersLocked()
	if candidate == nil || busyCount < c.levelAssignedJobs || current <= effectiveMax {
		c.mu.Unlock()
		return false
	}

	externalActive := c.externalActive
	uid := candidate.uid
	candidate.state = stateDeleting
	c.publishMetricsLocked()
	c.mu.Unlock()

	c.logger.Info("yielding idle runner for external actor",
		slog.String("runner", candidateName),
		slog.Int("external_active", externalActive),
		slog.Int("effective_max", effectiveMax),
		slog.Int("current", current),
	)

	if err := c.runtime.DeleteRunner(ctx, candidateName, uid); err != nil {
		c.logger.Warn("yield idle runner delete failed; will retry on reap",
			slog.String("runner", candidateName),
			slog.String("error", err.Error()),
		)
		return true
	}

	c.mu.Lock()
	delete(c.runners, candidateName)
	c.publishMetricsLocked()
	c.mu.Unlock()
	return true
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
