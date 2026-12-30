package controller

import (
	"context"
	"sync"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

const (
	// maxConcurrentDeletes bounds the DeleteActor calls that one sweep has in flight.
	maxConcurrentDeletes = 8

	// reapStepTimeout bounds each blocking step of a sweep, including every single delete.
	reapStepTimeout = 15 * time.Second

	// reapDeletesTimeout caps the entire delete phase of a sweep so many hung deletes
	// cannot exhaust the sweep deadline and starve idle handling or spawning. Remaining
	// deletes are retried on the next sweep.
	reapDeletesTimeout = 2 * reapStepTimeout
)

// actorKey identifies one actor incarnation, because a name can be reused.
type actorKey struct{ name, uid string }

// DeletionTracker remembers since when each actor has been in DELETING. Substrate bumps the
// update time of an actor on every delete attempt, so the last listing alone cannot tell the age
// of a stuck deletion. The zero value is ready to use. Callers must serialize access.
type DeletionTracker map[actorKey]time.Time

// Observe replaces the tracked actors with the deleting ones of a complete listing. It returns
// their number and the age of the oldest deletion at sweepStart.
func (t *DeletionTracker) Observe(exited []substrate.ActorInfo, sweepStart time.Time) (count int, oldestAge time.Duration) {
	next := make(DeletionTracker)
	for _, info := range exited {
		if !info.Deleting {
			continue
		}
		since := sweepStart
		if !info.DeleteSince.IsZero() && info.DeleteSince.Before(since) {
			since = info.DeleteSince
		}
		key := actorKey{info.Name, info.UID}
		if prev, ok := (*t)[key]; ok && prev.Before(since) {
			since = prev
		}
		next[key] = since
		oldestAge = max(oldestAge, sweepStart.Sub(since))
	}
	*t = next
	return len(next), oldestAge
}

// ForEachDelete calls del for every index below n, with at most maxConcurrentDeletes calls at the
// same time, and returns when all started calls have ended. It stops starting new calls if ctx ends.
func ForEachDelete(ctx context.Context, n int, del func(i int)) {
	sem := make(chan struct{}, maxConcurrentDeletes)
	var wg sync.WaitGroup
	for i := range n {
		select {
		case <-ctx.Done():
			wg.Wait()
			return
		case sem <- struct{}{}:
		}
		if ctx.Err() != nil {
			<-sem
			break
		}
		wg.Go(func() {
			defer func() { <-sem }()
			del(i)
		})
	}
	wg.Wait()
}
