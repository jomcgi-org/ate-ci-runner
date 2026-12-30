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
	errStopping    = errors.New("the server is shutting down")
)

const deleteTimeout = 15 * time.Second

// session is one sticky actor. Controller.mu guards all fields. In StateCreating,
// StateExecuting, and StateSuspending it belongs to the goroutine that set the state, and no
// other goroutine changes or removes it. Once that goroutine leaves these states, it must not
// read the fields again without the lock.
type session struct {
	id    string
	actor string // empty until the first fork, and between two actors
	uid   string
	// parked is a suspended actor that is kept until the fork that replaces it has a worker.
	parked       doomedActor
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

// doomedActor is an actor whose deletion is not confirmed.
type doomedActor struct {
	name, uid string
	// holdsSlot is true if the actor can still occupy a worker. It then counts against
	// Config.MaxActive until its deletion is confirmed.
	holdsSlot bool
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

	// stopping ends when the controller shuts down. It bounds work that must outlive the
	// request of a client.
	stopping context.Context
	stop     context.CancelFunc
	handlers sync.WaitGroup // requests in progress; see beginRequest

	mu       sync.Mutex
	closed   bool // no new request may start
	sessions map[string]*session
	deleting map[string]doomedActor // by actor name

	deletingSince controller.DeletionTracker // every actor in DELETING, also those of other owners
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
		deleting: make(map[string]doomedActor),
	}
	c.stopping, c.stop = context.WithCancel(context.Background())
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
	c.metrics.publish(counts, c.doomedSlotsLocked(), c.cfg.RunnersPerWorker)
}

// doomedSlotsLocked counts the actors that can still occupy a worker although no session owns
// them any more.
func (c *Controller) doomedSlotsLocked() int {
	n := 0
	for _, d := range c.deleting {
		if d.holdsSlot {
			n++
		}
	}
	return n
}

// detach returns a context that ignores the cancellation of a client request, but ends after
// timeout and when the controller stops.
func (c *Controller) detach(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	unlink := context.AfterFunc(c.stopping, cancel)
	return ctx, func() {
		unlink()
		cancel()
	}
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

// detachLocked forgets a session, records its actors for deletion, and returns their names.
func (c *Controller) detachLocked(s *session) []string {
	if s.settled != nil {
		close(s.settled)
		s.settled = nil
	}
	if c.sessions[s.id] == s {
		delete(c.sessions, s.id)
	}
	var names []string
	for _, d := range []doomedActor{{s.actor, s.uid, s.state.active()}, s.parked} {
		if d.name != "" {
			c.deleting[d.name] = d
			names = append(names, d.name)
		}
	}
	c.publishLocked()
	return names
}

func (c *Controller) deleteRunner(ctx context.Context, actor, uid string) error {
	// A shutdown must not stop this, because it is what a shutdown waits for.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), deleteTimeout)
	defer cancel()
	return c.rt.DeleteRunner(ctx, actor, uid)
}

// deleteActor deletes an actor that is in c.deleting. After a failure the entry stays, and the
// next Reap tries again. Until then, the actor keeps its slot.
func (c *Controller) deleteActor(ctx context.Context, actor string) error {
	c.mu.Lock()
	doomed, ok := c.deleting[actor]
	c.mu.Unlock()
	if !ok {
		return nil
	}
	if err := c.deleteRunner(ctx, actor, doomed.uid); err != nil {
		c.logger.Warn("delete session actor failed; will retry", slog.String("actor", actor), slog.String("error", err.Error()))
		return err
	}
	c.mu.Lock()
	delete(c.deleting, actor)
	c.publishLocked()
	c.mu.Unlock()
	return nil
}

func (c *Controller) deleteActors(ctx context.Context, actors []string) error {
	errs := make([]error, len(actors))
	// Decouple from caller cancellation (e.g. client disconnect or shutdown) just like deleteRunner.
	controller.ForEachDelete(context.WithoutCancel(ctx), len(actors), func(i int) { errs[i] = c.deleteActor(ctx, actors[i]) })
	return errors.Join(errs...)
}

// drop removes a session that the caller owns, together with its actor.
func (c *Controller) drop(ctx context.Context, s *session) error {
	c.mu.Lock()
	actors := c.detachLocked(s)
	c.mu.Unlock()
	return c.deleteActors(ctx, actors)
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
	reason string // why the old actor of the session is replaced
	// suspended is true as long as the session still has the intact suspended actor that it
	// had before the claim.
	suspended bool
	ended     bool // the session does not belong to the claim any more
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

	cl := &claim{s: s, seed: seed, mode: modeFork, suspended: s != nil && s.state == StateSuspended}
	needsSlot := s == nil || cl.suspended
	if s != nil {
		if cl.reason = c.staleReason(s, meta, seed); cl.reason == "" {
			cl.mode = modeReuse
			if cl.suspended {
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
		cl.s = &session{id: id, createdAt: c.now(), lastUsedAt: c.now()}
		c.sessions[id] = cl.s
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
// idle session, already in StateSuspending, if that one must give up its slot. Actors whose
// deletion is not confirmed keep their slots.
func (c *Controller) reserveSlotLocked() (*session, error) {
	active := c.doomedSlotsLocked()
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
	// Above the limit, the slot of one idle session is not enough.
	if victim == nil || active > c.cfg.MaxActive {
		return nil, errAtCapacity
	}
	c.setStateLocked(victim, StateSuspending)
	return victim, nil
}

// suspend finishes the suspension of a session that is in StateSuspending. If the checkpoint
// fails, it deletes the session, because the state of the actor is then unknown. An error means
// that the actor can still occupy its worker.
func (c *Controller) suspend(ctx context.Context, s *session) error {
	if c.cfg.MaxSuspended == 0 {
		return c.drop(ctx, s)
	}
	suspendCtx, cancel := c.detach(ctx, c.cfg.SpawnTimeout)
	defer cancel()
	if err := c.rt.SuspendSessionActor(suspendCtx, s.actor); err != nil {
		c.logger.Warn("suspend session failed; deleting it", slog.String("session", s.id), slog.String("error", err.Error()))
		return c.drop(ctx, s)
	}
	c.mu.Lock()
	// From StateSuspended on, another request can claim the session and change its actor.
	id, actor := s.id, s.actor
	c.setStateLocked(s, StateSuspended)
	c.mu.Unlock()
	c.logger.Info("suspended idle session", slog.String("session", id), slog.String("actor", actor))
	c.evictSuspended(ctx)
	return nil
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
		id, actors := oldest.id, c.detachLocked(oldest)
		c.mu.Unlock()
		c.logger.Info("evicting suspended session", slog.String("session", id))
		_ = c.deleteActors(ctx, actors)
	}
}

// provision makes the actor of a claim ready. Afterwards the session is in StateExecuting. On
// error the claim has ended: the session is suspended again or deleted.
func (c *Controller) provision(ctx context.Context, cl *claim, status func(string)) error {
	err := c.startActor(ctx, cl, status)
	if err != nil && !cl.ended {
		_ = c.drop(ctx, cl.s)
	}
	return err
}

// parkLocked ends a claim whose suspended actor never left its checkpoint. The session keeps it.
func (c *Controller) parkLocked(cl *claim) {
	c.setStateLocked(cl.s, StateSuspended)
	cl.ended = true
}

func (c *Controller) startActor(ctx context.Context, cl *claim, status func(string)) error {
	if cl.victim != nil {
		status("suspending an idle session to free a slot")
		if err := c.suspend(ctx, cl.victim); err != nil {
			if cl.suspended {
				c.mu.Lock()
				c.parkLocked(cl)
				c.mu.Unlock()
			}
			return fmt.Errorf("free the slot of an idle session: %w", err)
		}
	}
	switch cl.mode {
	case modeReuse:
		status(fmt.Sprintf("reusing warm runner %s (%s)", cl.s.actor, describeSeed(cl.s.templateName, cl.s.sourceTag)))
		return nil
	case modeResume:
		status("resuming suspended runner " + cl.s.actor)
		resumeCtx, cancel := context.WithTimeout(ctx, c.cfg.SpawnTimeout)
		_, err := c.rt.ResumeSessionActor(resumeCtx, cl.s.actor, c.cfg.resumeCapacityWait)
		cancel()
		if err == nil {
			c.mu.Lock()
			c.setStateLocked(cl.s, StateExecuting)
			c.mu.Unlock()
			return nil
		}
		if substrate.IsResourceExhausted(err) {
			return c.forkBesideParked(ctx, cl, err, status)
		}
		c.noteStartError(err)
		if ctx.Err() != nil {
			return err
		}
		return c.replace(ctx, cl, "resume failed: "+err.Error(), status)
	default:
		if cl.s.actor != "" {
			status("replacing the session runner: " + cl.reason)
			if err := c.retire(ctx, cl.s); err != nil {
				return err
			}
		}
		return c.fork(ctx, cl, status)
	}
}

// forkBesideParked forks a new actor for a session whose suspended actor found no free worker.
//
// A runner controller in the same atespace fills idle workers with standbys. It gives one up for
// an actor that waits for a worker, but it cannot tell a suspended actor that wants to resume
// from one that is only parked (see substrate.ClusterState). A new actor has no checkpoint of its
// own, so it counts as waiting. The suspended actor, which holds no worker, stays until the new
// one runs: if every worker is busy, the session keeps its warm state.
func (c *Controller) forkBesideParked(ctx context.Context, cl *claim, resumeErr error, status func(string)) error {
	s := cl.s
	c.mu.Lock()
	if ctx.Err() != nil || cl.seed.TemplateName == "" {
		c.noteStartError(resumeErr)
		c.parkLocked(cl)
		c.mu.Unlock()
		return resumeErr
	}
	parked := *s
	c.newForkLocked(s)
	s.parked = doomedActor{name: parked.actor, uid: parked.uid}
	c.mu.Unlock()

	status("no worker is free for the suspended runner; forking a new one")
	err := c.fork(ctx, cl, status)
	c.mu.Lock()
	unused := s.parked
	if err != nil {
		// CreateSessionActor deletes the actor, but it can fail to.
		unused = doomedActor{name: s.actor, uid: s.uid, holdsSlot: true}
		*s = parked
		c.parkLocked(cl)
	} else {
		s.parked = doomedActor{}
		cl.mode, cl.suspended = modeFork, false
	}
	c.deleting[unused.name] = unused
	c.publishLocked()
	c.mu.Unlock()
	_ = c.deleteActor(ctx, unused.name) // Reap retries a failure
	return err
}

// retire deletes the actor of a claimed session, so that the session can get another one. The
// session holds its slot only once, so no new actor may start before the deletion is confirmed.
func (c *Controller) retire(ctx context.Context, s *session) error {
	if err := c.deleteRunner(ctx, s.actor, s.uid); err != nil {
		return fmt.Errorf("delete the old session runner: %w", err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	s.actor, s.uid = "", ""
	c.setStateLocked(s, StateCreating)
	return nil
}

// replace deletes the actor of a claimed session and forks a new one. On error, the caller must
// drop the session.
func (c *Controller) replace(ctx context.Context, cl *claim, reason string, status func(string)) error {
	c.logger.Info("replacing session actor", slog.String("session", cl.s.id), slog.String("actor", cl.s.actor), slog.String("reason", reason))
	status("the session runner is not usable; forking a new one")
	if cl.seed.TemplateName == "" {
		return errors.New("no warm snapshot is available for a new runner")
	}
	if err := c.retire(ctx, cl.s); err != nil {
		return err
	}
	cl.mode = modeFork
	return c.fork(ctx, cl, status)
}

func (c *Controller) fork(ctx context.Context, cl *claim, status func(string)) error {
	status("forking warm runner from " + describeSeed(cl.seed.TemplateName, cl.seed.SourceTag))
	if cl.s.actor == "" {
		c.mu.Lock()
		c.newForkLocked(cl.s)
		c.mu.Unlock()
	}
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
	actors := c.detachLocked(s)
	c.mu.Unlock()
	return c.deleteActors(ctx, actors)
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
	_ = c.deleteActors(ctx, actors)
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
	c.metrics.SetDeletingActors(c.deletingSince.Observe(state.Exited, sweepStart))
	owned := make(map[string]bool, len(c.sessions))
	for _, s := range c.sessions {
		owned[s.actor] = true
		owned[s.parked.name] = true
		// Skip sessions in use, and those that changed since the listing.
		if (s.state != StateRunning && s.state != StateSuspended) || !s.changedAt.Before(sweepStart) {
			continue
		}
		obs, exists := seen[s.actor]
		switch {
		case !exists || !obs.reusable:
			c.logger.Warn("session actor is gone", slog.String("session", s.id), slog.String("actor", s.actor))
			doomed = append(doomed, c.detachLocked(s)...)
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
		c.deleting[name] = doomedActor{
			name: name, uid: obs.uid,
			holdsSlot: strings.HasPrefix(name, c.cfg.ActorPrefix) && (obs.active || !obs.reusable),
		}
		doomed = append(doomed, name)
	}
	c.publishLocked()
	c.mu.Unlock()
	_ = c.deleteActors(ctx, doomed)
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
				doomed = append(doomed, c.detachLocked(s)...)
			} else if s.state == StateRunning && unused >= c.cfg.IdleSuspend {
				c.setStateLocked(s, StateSuspending)
				idle = append(idle, s)
			}
		}
	}
	c.mu.Unlock()
	_ = c.deleteActors(ctx, doomed)
	var wg sync.WaitGroup
	for _, s := range idle {
		wg.Go(func() { _ = c.suspend(ctx, s) })
	}
	wg.Wait()
}

// deleteAll deletes every session actor, because the next controller instance cannot adopt
// sessions that exist only in memory. No request or sweep may be in progress.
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
