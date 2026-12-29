package remote

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/jomcgi-org/ate-ci-runner/pkg/controller"
	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
	"github.com/jomcgi-org/ate-ci-runner/pkg/provider/webhook"
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

// State is the lifecycle state of a session.
type State string

// Session states. Every state except StateSuspended holds a worker.
const (
	StateCreating   State = "creating" // forking a new actor or resuming a suspended one
	StateRunning    State = "running"  // idle
	StateExecuting  State = "executing"
	StateSuspending State = "suspending"
	StateSuspended  State = "suspended"
)

var allStates = []State{StateCreating, StateRunning, StateExecuting, StateSuspending, StateSuspended}

func (s State) active() bool { return s != StateSuspended }

var (
	errSessionBusy = errors.New("another exec is running in this session")
	errAtCapacity  = errors.New("all session slots are busy")
	errNotFound    = errors.New("no such session")
)

const deleteTimeout = 15 * time.Second

// session is one sticky actor. Controller.mu guards all fields. In StateCreating,
// StateExecuting, and StateSuspending it belongs to the goroutine that set the state, and no
// other goroutine changes or removes it.
type session struct {
	id           string
	actor        string
	uid          string
	state        State
	settled      chan struct{} // closed when StateSuspending ends
	templateName string
	sourceTag    string
	revision     string
	baseSHA      string
	createdAt    time.Time
	lastUsedAt   time.Time
	changedAt    time.Time // last change of state or actor
}

// Controller owns the sessions and serves the HTTP API.
type Controller struct {
	cfg     Config
	rt      SessionRuntime
	auth    *webhook.Authenticator // nil if AllowUnauthenticated
	metrics *sessionMetrics
	logger  *slog.Logger
	now     func() time.Time
	uploads chan struct{} // bounds the request bodies on disk

	mu       sync.Mutex
	sessions map[string]*session
	deleting map[string]string // actor name -> UID of actors whose deletion is not confirmed
}

// New constructs a Controller. It fails if authentication is on and SecretDir has no secret.
func New(cfg Config, rt SessionRuntime, metrics *controller.Metrics, logger *slog.Logger) (*Controller, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	if metrics == nil {
		metrics = controller.NewMetrics("", "")
	}
	c := &Controller{
		cfg:      cfg,
		rt:       rt,
		metrics:  newSessionMetrics(metrics),
		logger:   logger,
		now:      time.Now,
		uploads:  make(chan struct{}, cfg.MaxActive+2),
		sessions: make(map[string]*session),
		deleting: make(map[string]string),
	}
	if cfg.AllowUnauthenticated {
		logger.Warn("remote exec API accepts unauthenticated requests; restrict access with a network policy")
	} else {
		auth, err := webhook.LoadAuth(cfg.SecretDir)
		if err != nil {
			return nil, fmt.Errorf("load remote API credentials: %w", err)
		}
		c.auth = webhook.NewAuthenticator(auth)
	}
	c.publishLocked()
	return c, nil
}

func (c *Controller) publishLocked() {
	counts := make(map[State]int)
	for _, s := range c.sessions {
		counts[s.state]++
	}
	c.metrics.publish(counts, c.cfg.RunnersPerWorker)
}

func (c *Controller) setStateLocked(s *session, state State) {
	if s.settled != nil {
		close(s.settled)
		s.settled = nil
	}
	if state == StateSuspending {
		s.settled = make(chan struct{})
	}
	s.state = state
	s.changedAt = c.now()
	c.publishLocked()
}

// detachLocked forgets a session and records its actor for deletion.
func (c *Controller) detachLocked(s *session) {
	if s.settled != nil {
		close(s.settled)
		s.settled = nil
	}
	if c.sessions[s.id] == s {
		delete(c.sessions, s.id)
	}
	c.deleting[s.actor] = s.uid
	c.publishLocked()
}

// deleteActor deletes an actor that is in c.deleting. After a failure the entry stays, and the
// next Reap tries again.
func (c *Controller) deleteActor(ctx context.Context, actor string) error {
	c.mu.Lock()
	uid, ok := c.deleting[actor]
	c.mu.Unlock()
	if !ok {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), deleteTimeout)
	defer cancel()
	if err := c.rt.DeleteRunner(ctx, actor, uid); err != nil {
		c.logger.Warn("delete session actor failed; will retry", slog.String("actor", actor), slog.String("error", err.Error()))
		return err
	}
	c.mu.Lock()
	delete(c.deleting, actor)
	c.mu.Unlock()
	return nil
}

// drop removes a session that the caller owns, together with its actor.
func (c *Controller) drop(ctx context.Context, s *session) error {
	c.mu.Lock()
	c.detachLocked(s)
	actor := s.actor
	c.mu.Unlock()
	return c.deleteActor(ctx, actor)
}

// startMode says how an exec gets its actor.
type startMode int

const (
	modeReuse  startMode = iota // running actor
	modeResume                  // suspended actor
	modeFork                    // new actor
)

// claim is a session that belongs to one exec request.
type claim struct {
	s    *session
	mode startMode
	seed substrate.SeedRef
	// victim is an idle session that must be suspended first to free its slot.
	victim *session
	// replaced is the old actor of the session, which must be deleted first.
	replaced string
	reason   string // why the old actor is replaced
}

// staleReason returns why s must not be reused, or "".
func (c *Controller) staleReason(s *session, meta execapi.Meta, seed substrate.SeedRef) string {
	if meta.ForceFresh {
		return "a fresh runner was requested"
	}
	if !newerSeed(s, seed) {
		return ""
	}
	switch c.cfg.InvalidateOnNewTag {
	case InvalidateAlways:
		return "a newer warm snapshot exists"
	case InvalidateOnRebase:
		if meta.BaseSHA != "" && meta.BaseSHA != s.baseSHA {
			return "the base commit changed and a newer warm snapshot exists"
		}
	}
	return ""
}

// newerSeed reports whether new forks use another snapshot than s. ActiveSeed also returns no
// tag when it cannot list tags, so a missing tag says nothing about a session with a tag.
func newerSeed(s *session, seed substrate.SeedRef) bool {
	if seed.SourceTag == "" && s.sourceTag == "" {
		return seed.TemplateName != "" && seed.TemplateName != s.templateName
	}
	return seed.SourceTag != "" && seed.SourceTag != s.sourceTag
}

func (c *Controller) newActorName() string {
	return c.cfg.ActorPrefix + strings.ReplaceAll(uuid.NewString(), "-", "")[:10]
}

// claim takes the session for one exec: it decides between reuse, resume, and fork, and
// reserves a slot. seedErr matters only if a new actor is necessary.
func (c *Controller) claim(ctx context.Context, id string, meta execapi.Meta, seed substrate.SeedRef, seedErr error) (*claim, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s, err := c.settledLocked(ctx, id)
	if err != nil && !errors.Is(err, errNotFound) {
		return nil, err
	}

	cl := &claim{s: s, seed: seed, mode: modeFork}
	needsSlot := s == nil || s.state == StateSuspended
	if s != nil {
		if cl.reason = c.staleReason(s, meta, seed); cl.reason == "" {
			cl.mode = modeReuse
			if s.state == StateSuspended {
				cl.mode = modeResume
			}
		}
	}
	if cl.mode == modeFork && seedErr != nil {
		return nil, fmt.Errorf("find warm snapshot: %w", seedErr)
	}
	if needsSlot {
		if cl.victim, err = c.reserveSlotLocked(); err != nil {
			return nil, err
		}
	}

	if cl.mode == modeReuse {
		c.setStateLocked(s, StateExecuting)
		return cl, nil
	}
	if cl.s == nil {
		cl.s = &session{id: id}
		c.sessions[id] = cl.s
	} else if cl.mode == modeFork {
		cl.replaced = s.actor
		c.deleting[s.actor] = s.uid
	}
	if cl.mode == modeFork {
		c.newForkLocked(cl.s)
	}
	c.setStateLocked(cl.s, StateCreating)
	return cl, nil
}

// newForkLocked gives the session the name of an actor that does not exist yet.
func (c *Controller) newForkLocked(s *session) {
	*s = session{id: s.id, state: s.state, settled: s.settled, actor: c.newActorName(), createdAt: c.now(), lastUsedAt: c.now()}
}

// settledLocked returns an idle or suspended session. It waits while the session is being
// suspended, and fails if the session is in use. It releases c.mu while it waits.
func (c *Controller) settledLocked(ctx context.Context, id string) (*session, error) {
	for {
		s := c.sessions[id]
		if s == nil {
			return nil, errNotFound
		}
		switch s.state {
		case StateRunning, StateSuspended:
			return s, nil
		case StateSuspending:
			settled := s.settled
			c.mu.Unlock()
			select {
			case <-settled:
			case <-ctx.Done():
			}
			c.mu.Lock()
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
		default:
			return nil, errSessionBusy
		}
	}
}

// reserveSlotLocked makes room for one more active session. It returns the least recently used
// idle session, already in StateSuspending, if that one must give up its slot.
func (c *Controller) reserveSlotLocked() (*session, error) {
	active := 0
	var victim *session
	for _, s := range c.sessions {
		if s.state.active() {
			active++
		}
		if s.state == StateRunning && (victim == nil || s.lastUsedAt.Before(victim.lastUsedAt)) {
			victim = s
		}
	}
	if active < c.cfg.MaxActive {
		return nil, nil
	}
	if victim == nil {
		return nil, errAtCapacity
	}
	c.setStateLocked(victim, StateSuspending)
	return victim, nil
}

// suspend finishes the suspension of a session that is in StateSuspending. If the checkpoint
// fails, it deletes the session, because the state of the actor is then unknown.
func (c *Controller) suspend(ctx context.Context, s *session) {
	if c.cfg.MaxSuspended == 0 {
		_ = c.drop(ctx, s)
		return
	}
	suspendCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.cfg.SpawnTimeout)
	defer cancel()
	if err := c.rt.SuspendSessionActor(suspendCtx, s.actor); err != nil {
		c.logger.Warn("suspend session failed; deleting it", slog.String("session", s.id), slog.String("error", err.Error()))
		_ = c.drop(ctx, s)
		return
	}
	c.mu.Lock()
	c.setStateLocked(s, StateSuspended)
	c.mu.Unlock()
	c.logger.Info("suspended idle session", slog.String("session", s.id), slog.String("actor", s.actor))
	c.evictSuspended(ctx)
}

// evictSuspended deletes the least recently used suspended sessions above MaxSuspended.
func (c *Controller) evictSuspended(ctx context.Context) {
	for {
		c.mu.Lock()
		count := 0
		var oldest *session
		for _, s := range c.sessions {
			if s.state != StateSuspended {
				continue
			}
			count++
			if oldest == nil || s.lastUsedAt.Before(oldest.lastUsedAt) {
				oldest = s
			}
		}
		if count <= c.cfg.MaxSuspended {
			c.mu.Unlock()
			return
		}
		c.detachLocked(oldest)
		c.mu.Unlock()
		c.logger.Info("evicting suspended session", slog.String("session", oldest.id))
		_ = c.deleteActor(ctx, oldest.actor)
	}
}

// provision makes the actor of a claim ready. Afterwards the session is in StateExecuting. On
// error the claim has ended: the session is suspended again or deleted.
func (c *Controller) provision(ctx context.Context, cl *claim, status func(string)) error {
	err := c.startActor(ctx, cl, status)
	if err == nil {
		return nil
	}
	if cl.mode == modeResume && substrate.IsResourceExhausted(err) {
		// No worker was free, so the actor never left its checkpoint. Keep the warm state.
		c.mu.Lock()
		c.setStateLocked(cl.s, StateSuspended)
		c.mu.Unlock()
		return err
	}
	_ = c.drop(ctx, cl.s)
	return err
}

func (c *Controller) startActor(ctx context.Context, cl *claim, status func(string)) error {
	if cl.victim != nil {
		status("suspending an idle session to free a slot")
		c.suspend(ctx, cl.victim)
	}
	if cl.replaced != "" {
		status("replacing the session runner: " + cl.reason)
		_ = c.deleteActor(ctx, cl.replaced) // Reap retries a failure
	}
	switch cl.mode {
	case modeReuse:
		status(fmt.Sprintf("reusing warm runner %s (%s)", cl.s.actor, describeSeed(cl.s.templateName, cl.s.sourceTag)))
		return nil
	case modeResume:
		status("resuming suspended runner " + cl.s.actor)
		resumeCtx, cancel := context.WithTimeout(ctx, c.cfg.SpawnTimeout)
		_, err := c.rt.ResumeSessionActor(resumeCtx, cl.s.actor)
		cancel()
		if err == nil {
			c.mu.Lock()
			c.setStateLocked(cl.s, StateExecuting)
			c.mu.Unlock()
			return nil
		}
		c.noteStartError(err)
		if ctx.Err() != nil || substrate.IsResourceExhausted(err) {
			return err
		}
		return c.replace(ctx, cl, "resume failed: "+err.Error(), status)
	default:
		return c.fork(ctx, cl, status)
	}
}

// replace deletes the actor of a claimed session and forks a new one.
func (c *Controller) replace(ctx context.Context, cl *claim, reason string, status func(string)) error {
	c.logger.Info("replacing session actor", slog.String("session", cl.s.id), slog.String("actor", cl.s.actor), slog.String("reason", reason))
	status("the session runner is not usable; forking a new one")
	if cl.seed.TemplateName == "" {
		return errors.New("no warm snapshot is available for a new runner")
	}
	c.mu.Lock()
	old := cl.s.actor
	c.deleting[old] = cl.s.uid
	c.newForkLocked(cl.s)
	c.setStateLocked(cl.s, StateCreating)
	c.mu.Unlock()
	_ = c.deleteActor(ctx, old)
	cl.mode = modeFork
	return c.fork(ctx, cl, status)
}

func (c *Controller) fork(ctx context.Context, cl *claim, status func(string)) error {
	status("forking warm runner from " + describeSeed(cl.seed.TemplateName, cl.seed.SourceTag))
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, c.cfg.SpawnTimeout)
	defer cancel()
	info, err := c.rt.CreateSessionActor(ctx, cl.s.actor, cl.seed)
	if err != nil {
		c.noteStartError(err)
		return err
	}
	c.metrics.ObserveSpawn("ok", time.Since(start))
	c.metrics.SetWarmTagTimestamp(cl.seed.TagCreateTime)
	c.mu.Lock()
	cl.s.uid = info.UID
	cl.s.templateName = cl.seed.TemplateName
	cl.s.sourceTag = cl.seed.SourceTag
	cl.s.revision = info.Revision
	c.setStateLocked(cl.s, StateExecuting)
	c.mu.Unlock()
	return nil
}

func (c *Controller) noteStartError(err error) {
	if substrate.IsResourceExhausted(err) {
		c.metrics.ObserveSpawn("at_capacity", 0)
		c.metrics.ObserveCapacityExhausted(true)
		return
	}
	c.metrics.ObserveSpawn("spawn_error", 0)
}

func describeSeed(template, tag string) string {
	if tag == "" {
		return "template " + template
	}
	return "tag " + tag
}

// release ends a claim. A session that is not reusable is deleted with its actor.
func (c *Controller) release(ctx context.Context, s *session, reusable bool) {
	if !reusable {
		_ = c.drop(ctx, s)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	s.lastUsedAt = c.now()
	c.setStateLocked(s, StateRunning)
}

// remove deletes a session on request of a client.
func (c *Controller) remove(ctx context.Context, id string) error {
	c.mu.Lock()
	s, err := c.settledLocked(ctx, id)
	if err != nil {
		c.mu.Unlock()
		return err
	}
	c.detachLocked(s)
	c.mu.Unlock()
	return c.deleteActor(ctx, s.actor)
}

// Reap runs one background sweep: it retries deletions, reconciles the sessions with the
// cluster, deletes expired sessions, and suspends idle ones.
func (c *Controller) Reap(ctx context.Context) {
	sweepStart := c.now()
	c.retryDeletes(ctx)

	listCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	state, err := c.rt.ListActiveRunners(listCtx)
	cancel()
	if err != nil {
		c.logger.Warn("list session actors failed", slog.String("error", err.Error()))
	} else {
		if c.cfg.PodProtector != nil {
			if err := c.cfg.PodProtector.ProtectBusyWorkers(ctx, state.BusyWorkerPods); err != nil {
				c.logger.Warn("protect busy worker pods failed", slog.String("error", err.Error()))
			}
		}
		c.reconcile(ctx, state, sweepStart)
	}

	seed, err := c.rt.ActiveSeed(ctx)
	if err != nil {
		c.logger.Warn("find warm snapshot failed", slog.String("error", err.Error()))
	} else {
		c.metrics.SetWarmTagTimestamp(seed.TagCreateTime)
	}
	c.expire(ctx, seed)
	c.evictSuspended(ctx)
}

func (c *Controller) retryDeletes(ctx context.Context) {
	c.mu.Lock()
	actors := make([]string, 0, len(c.deleting))
	for actor := range c.deleting {
		actors = append(actors, actor)
	}
	c.mu.Unlock()
	for _, actor := range actors {
		_ = c.deleteActor(ctx, actor)
	}
}

// reconcile compares the sessions with the actors that existed at some point after sweepStart.
func (c *Controller) reconcile(ctx context.Context, state substrate.ClusterState, sweepStart time.Time) {
	type observed struct {
		uid              string
		active, reusable bool
	}
	seen := make(map[string]observed, len(state.Active)+len(state.Exited))
	for name, info := range state.Active {
		seen[name] = observed{uid: info.UID, active: true, reusable: true}
	}
	for _, info := range state.Exited {
		seen[info.Name] = observed{uid: info.UID, reusable: info.Suspended}
	}

	var doomed []string
	c.mu.Lock()
	owned := make(map[string]bool, len(c.sessions))
	for _, s := range c.sessions {
		owned[s.actor] = true
		// Skip sessions in use, and those that changed since the listing.
		if (s.state != StateRunning && s.state != StateSuspended) || !s.changedAt.Before(sweepStart) {
			continue
		}
		obs, exists := seen[s.actor]
		switch {
		case !exists || !obs.reusable:
			c.logger.Warn("session actor is gone", slog.String("session", s.id), slog.String("actor", s.actor))
			c.detachLocked(s)
			doomed = append(doomed, s.actor)
		case s.state == StateRunning && !obs.active:
			c.setStateLocked(s, StateSuspended)
		case s.state == StateSuspended && obs.active:
			c.setStateLocked(s, StateRunning)
		}
	}
	for name, obs := range seen {
		_, pending := c.deleting[name]
		if owned[name] || pending {
			continue
		}
		// Left over from an earlier controller instance or a failed fork. The list also has
		// actors of other owners, but only those that are stuck in deletion already.
		c.logger.Info("deleting orphaned session actor", slog.String("actor", name))
		c.deleting[name] = obs.uid
		doomed = append(doomed, name)
	}
	c.mu.Unlock()
	for _, actor := range doomed {
		_ = c.deleteActor(ctx, actor)
	}
}

// expire deletes sessions past their TTL and suspends idle ones. An empty seed means that the
// newest snapshot is not known.
func (c *Controller) expire(ctx context.Context, seed substrate.SeedRef) {
	var doomed []string
	var idle []*session
	c.mu.Lock()
	now := c.now()
	for _, s := range c.sessions {
		unused := now.Sub(s.lastUsedAt)
		switch s.state {
		case StateRunning, StateSuspended:
			// A session on an old tag keeps tagRefresh from deleting that tag.
			stale := s.state == StateSuspended && newerSeed(s, seed) && unused >= c.cfg.StaleSuspendedTTL
			if unused >= c.cfg.SessionTTL || stale {
				c.logger.Info("deleting expired session", slog.String("session", s.id), slog.Bool("stale_snapshot", stale))
				c.detachLocked(s)
				doomed = append(doomed, s.actor)
			} else if s.state == StateRunning && unused >= c.cfg.IdleSuspend {
				c.setStateLocked(s, StateSuspending)
				idle = append(idle, s)
			}
		}
	}
	c.mu.Unlock()
	for _, actor := range doomed {
		_ = c.deleteActor(ctx, actor)
	}
	var wg sync.WaitGroup
	for _, s := range idle {
		wg.Go(func() { c.suspend(ctx, s) })
	}
	wg.Wait()
}

// deleteAll deletes every session actor, because the next controller instance cannot adopt
// sessions that exist only in memory.
func (c *Controller) deleteAll(ctx context.Context) {
	c.mu.Lock()
	for _, s := range c.sessions {
		c.detachLocked(s)
	}
	c.mu.Unlock()
	var wg sync.WaitGroup
	c.mu.Lock()
	for actor := range c.deleting {
		wg.Go(func() { _ = c.deleteActor(ctx, actor) })
	}
	c.mu.Unlock()
	wg.Wait()
}
