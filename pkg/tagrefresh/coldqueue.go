package tagrefresh

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/ateapi"
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

// checkColdQueue returns a non-empty skip reason while the runner pool is busy, so a
// maintenance actor does not compete with queued CI jobs for worker slots and disk I/O.
// A missing or MaxTagAge-old newestTag bypasses the gate, so sustained CI load cannot
// starve tag freshness.
func (r *Reconciler) checkColdQueue(ctx context.Context, newestTag *ateapi.Tag, now time.Time) (string, error) {
	active, err := r.countActiveRunners(ctx)
	if err != nil {
		return "", fmt.Errorf("list actors for cold-queue gate: %w", err)
	}
	if active <= r.cfg.MaxIdleRunners {
		return "", nil
	}

	attrs := []any{
		slog.Int("active_runners", active),
		slog.Int("max_idle_runners", r.cfg.MaxIdleRunners),
		slog.Duration("max_tag_age", r.cfg.MaxTagAge),
	}
	if newestTag == nil {
		r.logger.Info("runner pool busy but no ready tag exists; refreshing anyway", attrs...)
		return "", nil
	}
	tagAge := now.Sub(newestTag.GetMetadata().GetCreateTime().AsTime())
	attrs = append(attrs, slog.Duration("tag_age", tagAge))
	if r.cfg.MaxTagAge > 0 && tagAge >= r.cfg.MaxTagAge {
		r.logger.Info("runner pool busy but newest ready tag is stale; refreshing anyway", attrs...)
		return "", nil
	}

	reason := fmt.Sprintf("runner pool busy; active=%d max_idle=%d tag_age=%s max_tag_age=%s",
		active, r.cfg.MaxIdleRunners, tagAge.Round(time.Second), r.cfg.MaxTagAge)
	r.logger.Info("skipping tag refresh without starting actor",
		append(attrs, slog.Bool("skipped", true), slog.String("reason", reason))...)
	return reason, nil
}

func (r *Reconciler) countActiveRunners(ctx context.Context) (int, error) {
	actors, err := r.listActors(ctx)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, actor := range actors {
		if r.isRunnerActor(actor.GetMetadata().GetName()) && substrate.IsActiveActor(actor) {
			n++
		}
	}
	return n, nil
}

// isRunnerActor matches RunnerActorPrefix. Maintenance actors do not count, unless the
// runner prefix is the more specific of two overlapping prefixes.
func (r *Reconciler) isRunnerActor(name string) bool {
	if !strings.HasPrefix(name, r.cfg.RunnerActorPrefix) {
		return false
	}
	return len(r.cfg.RunnerActorPrefix) >= len(r.cfg.MaintActorPrefix) ||
		!strings.HasPrefix(name, r.cfg.MaintActorPrefix)
}
