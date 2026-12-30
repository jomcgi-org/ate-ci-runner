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
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

// State is the lifecycle state of a session.
type State string

// Session states. Every state except StateSuspended holds a worker. StateExecuting is also the state
// during a file download.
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
	errSessionBusy = errors.New("another exec or file download is running in this session")
	errAtCapacity  = errors.New("all session slots are busy")
	errNotFound    = errors.New("no such session")
	errStopping    = errors.New("the server is shutting down")

	errUserAtCapacity = errors.New("all session slots of this user are busy")
	errStaleExec      = errors.New("another command ran in this session since the exec finished")
)

const deleteTimeout = 15 * time.Second

// sessionKey identifies a session. Two owners can use the same ID for separate sessions.
type sessionKey struct {
	owner string // principal.id; "" without per-user authentication
	id    string
}

// ownerAttr is the log attribute of an owner. A handler ignores the empty attribute.
func ownerAttr(owner string) slog.Attr {
	if owner == "" {
		return slog.Attr{}
	}
	return slog.String("owner", owner)
}

// session is one sticky actor. Controller.mu guards all fields. In StateCreating,
// StateExecuting, and StateSuspending it belongs to the goroutine that set the state, and no
// other goroutine changes or removes it. Once that goroutine leaves these states, it must not
// read the fields again without the lock.
type session struct {
	sessionKey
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
	lastExecID   string // the last command that the current actor accepted
	createdAt    time.Time
	lastUsedAt   time.Time
	changedAt    time.Time // last change of state or actor
}

// doomedActor is an actor whose deletion is not confirmed.
type doomedActor struct {
	name, uid string
	owner     string // "" also for an actor of an earlier controller instance
	// holdsSlot is true if the actor can still occupy a worker. It then counts against
	// Config.MaxActive and Config.MaxActivePerUser until its deletion is confirmed.
	holdsSlot bool
}

// Controller owns the sessions and serves the HTTP API.
type Controller struct {
	cfg     Config
	rt      SessionRuntime
	auth    *authenticator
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
	sessions map[sessionKey]*session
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
		sessions: make(map[sessionKey]*session),
		deleting: make(map[string]doomedActor),
	}
	c.stopping, c.stop = context.WithCancel(context.Background())
	var err error
	if c.auth, err = newAuthenticator(cfg); err != nil {
		return nil, err
	}
	switch {
	case cfg.AllowUnauthenticated && cfg.IdentityHeader != "":
		logger.Warn("remote exec API trusts the identity header of every client; restrict access to the proxy with a network policy", slog.String("header", cfg.IdentityHeader))
	case cfg.AllowUnauthenticated:
		logger.Warn("remote exec API accepts unauthenticated requests; restrict access with a network policy")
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
	if c.sessions[s.sessionKey] == s {
		delete(c.sessions, s.sessionKey)
	}
	var names []string
	for _, d := range []doomedActor{{name: s.actor, uid: s.uid, owner: s.owner, holdsSlot: s.state.active()}, s.parked} {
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
		c.logger.Warn("delete session actor failed; will retry", slog.String("actor", actor), ownerAttr(doomed.owner), slog.String("error", err.Error()))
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
func (c *Controller) claim(ctx context.Context, key sessionKey, meta execapi.Meta, seed substrate.SeedRef, seedErr error) (*claim, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s, err := c.settledLocked(ctx, key)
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
		if cl.victim, err = c.reserveSlotLocked(key.owner); err != nil {
			return nil, err
		}
	}

	if cl.mode == modeReuse {
		c.setStateLocked(s, StateExecuting)
		return cl, nil
	}
	if cl.s == nil {
		cl.s = &session{sessionKey: key, createdAt: c.now(), lastUsedAt: c.now()}
		c.sessions[key] = cl.s
	}
	c.setStateLocked(cl.s, StateCreating)
	return cl, nil
}

// claimForRead takes an existing session to read its files, and resumes it if it is suspended. The
// session is then in StateExecuting, so that no command changes the files and no sweep suspends it. The
// files exist only in this actor, so a read never forks a new one. With ifExec, the claim fails if that exec
// is not the last one of the session. The caller must release the session.
func (c *Controller) claimForRead(ctx context.Context, key sessionKey, ifExec string) (*session, error) {
	c.mu.Lock()
	s, err := c.settledLocked(ctx, key)
	if err == nil && ifExec != "" && s.lastExecID != ifExec {
		err = errStaleExec
	}
	if err != nil {
		c.mu.Unlock()
		return nil, err
	}
	if s.state == StateRunning {
		c.setStateLocked(s, StateExecuting)
		c.mu.Unlock()
		return s, nil
	}
	victim, err := c.reserveSlotLocked(key.owner)
	if err != nil {
		c.mu.Unlock()
		return nil, err
	}
	c.setStateLocked(s, StateCreating)
	c.mu.Unlock()

	if suspended, err := c.resumeForRead(ctx, s, victim); err != nil {
		if !suspended {
			// The slot stays in use until the deletion of the actor is confirmed.
			_ = c.drop(ctx, s)
			return nil, fmt.Errorf("%w; the state of the runner is unknown, so the session was deleted", err)
		}
		c.mu.Lock()
		c.setStateLocked(s, StateSuspended)
		c.mu.Unlock()
		c.evictSuspended(ctx)
		return nil, err
	}
	c.mu.Lock()
	c.setStateLocked(s, StateExecuting)
	c.mu.Unlock()
	return s, nil
}

// resumeForRead resumes the suspended actor of a claimed session. After an error, it reports whether the
// actor is certainly suspended. Otherwise the actor can still occupy a worker.
func (c *Controller) resumeForRead(ctx context.Context, s, victim *session) (suspended bool, err error) {
	if victim != nil {
		if err := c.suspend(ctx, victim); err != nil {
			return true, fmt.Errorf("free the slot of an idle session: %w", err)
		}
	}
	// A client that disconnects must not leave the actor halfway.
	resumeCtx, cancel := c.detach(ctx, c.cfg.SpawnTimeout)
	defer cancel()
	_, err = c.rt.ResumeSessionActor(resumeCtx, s.actor, c.cfg.resumeCapacityWait)
	if err == nil {
		return false, nil
	}
	c.noteStartError(err)
	err = fmt.Errorf("resume the session runner: %w", err)
	if substrate.IsResourceExhausted(err) {
		return true, err // the actor never left its checkpoint
	}
	suspendCtx, cancel := c.detach(ctx, c.cfg.SpawnTimeout)
	defer cancel()
	if suspendErr := c.rt.SuspendSessionActor(suspendCtx, s.actor); suspendErr != nil {
		c.logger.Warn("suspend session after a failed resume failed; deleting it", slog.String("session", s.id), ownerAttr(s.owner), slog.String("error", suspendErr.Error()))
		return false, err
	}
	return true, err
}

// newForkLocked gives the session the name of an actor that does not exist yet.
func (c *Controller) newForkLocked(s *session) {
	*s = session{sessionKey: s.sessionKey, state: s.state, settled: s.settled, actor: c.newActorName(), createdAt: c.now(), lastUsedAt: c.now()}
}

// settledLocked returns an idle or suspended session. It waits while the session is being
// suspended, and fails if the session is in use. It releases c.mu while it waits.
func (c *Controller) settledLocked(ctx context.Context, key sessionKey) (*session, error) {
	for {
		s := c.sessions[key]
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

// reserveSlotLocked makes room for one more active session of owner. It returns the least
// recently used idle session, already in StateSuspending, if that one must give up its slot. At
// MaxActivePerUser, that is a session of the same owner. Actors whose deletion is not confirmed
// keep their slots.
func (c *Controller) reserveSlotLocked(owner string) (*session, error) {
	active, ownerActive := c.doomedSlotsLocked(), 0
	for _, d := range c.deleting {
		if d.holdsSlot && d.owner == owner {
			ownerActive++
		}
	}
	var victim, ownerVictim *session
	for _, s := range c.sessions {
		if s.state.active() {
			active++
			if s.owner == owner {
				ownerActive++
			}
		}
		if s.state != StateRunning {
			continue
		}
		victim = lessRecentlyUsed(victim, s)
		if s.owner == owner {
			ownerVictim = lessRecentlyUsed(ownerVictim, s)
		}
	}
	if limit := c.cfg.MaxActivePerUser; limit > 0 && owner != "" && ownerActive >= limit {
		if ownerVictim == nil || ownerActive > limit {
			return nil, fmt.Errorf("%w (limit %d)", errUserAtCapacity, limit)
		}
		victim = ownerVictim // frees a slot of both limits
	} else if active < c.cfg.MaxActive {
		return nil, nil
	}
	// Above the limit, the slot of one idle session is not enough.
	if victim == nil || active > c.cfg.MaxActive {
		return nil, errAtCapacity
	}
	c.setStateLocked(victim, StateSuspending)
	return victim, nil
}

// lessRecentlyUsed returns the session that was used first. a can be nil.
func lessRecentlyUsed(a, b *session) *session {
	if a == nil || b.lastUsedAt.Before(a.lastUsedAt) {
		return b
	}
	return a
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
		c.logger.Warn("suspend session failed; deleting it", slog.String("session", s.id), ownerAttr(s.owner), slog.String("error", err.Error()))
		return c.drop(ctx, s)
	}
	c.mu.Lock()
	// From StateSuspended on, another request can claim the session and change its actor.
	key, actor := s.sessionKey, s.actor
	c.setStateLocked(s, StateSuspended)
	c.mu.Unlock()
	c.logger.Info("suspended idle session", slog.String("session", key.id), ownerAttr(key.owner), slog.String("actor", actor))
	c.evictSuspended(ctx)
	return nil
}

// surplusSuspendedLocked returns the least recently used suspended session of a user above
// MaxSuspendedPerUser, or else of all users above MaxSuspended. It returns nil within the limits.
func (c *Controller) surplusSuspendedLocked() *session {
	count, perOwner := 0, map[string]int{}
	var oldest *session
	oldestOf := map[string]*session{}
	for _, s := range c.sessions {
		if s.state != StateSuspended {
			continue
		}
		count++
		perOwner[s.owner]++
		oldest = lessRecentlyUsed(oldest, s)
		oldestOf[s.owner] = lessRecentlyUsed(oldestOf[s.owner], s)
	}
	if limit := c.cfg.MaxSuspendedPerUser; limit > 0 {
		for owner, n := range perOwner {
			if n > limit {
				return oldestOf[owner]
			}
		}
	}
	if count > c.cfg.MaxSuspended {
		return oldest
	}
	return nil
}

// evictSuspended deletes the suspended sessions above MaxSuspendedPerUser and MaxSuspended.
func (c *Controller) evictSuspended(ctx context.Context) {
	for {
		c.mu.Lock()
		s := c.surplusSuspendedLocked()
		if s == nil {
			c.mu.Unlock()
			return
		}
		key, actors := s.sessionKey, c.detachLocked(s)
		c.mu.Unlock()
		c.logger.Info("evicting suspended session", slog.String("session", key.id), ownerAttr(key.owner))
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
				c.evictSuspended(ctx)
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
		c.evictSuspended(ctx)
		return resumeErr
	}
	parked := *s
	c.newForkLocked(s)
	s.parked = doomedActor{name: parked.actor, uid: parked.uid, owner: parked.owner}
	c.mu.Unlock()

	status("no worker is free for the suspended runner; forking a new one")
	err := c.fork(ctx, cl, status)
	c.mu.Lock()
	unused := s.parked
	if err != nil {
		// CreateSessionActor deletes the actor, but it can fail to.
		unused = doomedActor{name: s.actor, uid: s.uid, owner: s.owner, holdsSlot: true}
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
	if err != nil {
		c.evictSuspended(ctx)
	}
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
	c.logger.Info("replacing session actor", slog.String("session", cl.s.id), ownerAttr(cl.s.owner), slog.String("actor", cl.s.actor), slog.String("reason", reason))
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
func (c *Controller) remove(ctx context.Context, key sessionKey) error {
	c.mu.Lock()
	s, err := c.settledLocked(ctx, key)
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
			c.logger.Warn("session actor is gone", slog.String("session", s.id), ownerAttr(s.owner), slog.String("actor", s.actor))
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
				c.logger.Info("deleting expired session", slog.String("session", s.id), ownerAttr(s.owner), slog.Bool("stale_snapshot", stale))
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
