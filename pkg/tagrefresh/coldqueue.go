package tagrefresh

import (
	"context"
	"fmt"
	"log/slog"
	"math"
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
	localActive, err := r.countActiveRunners(ctx)
	if err != nil {
		return "", fmt.Errorf("list actors for cold-queue gate: %w", err)
	}
	// Scraped metrics lag behind Substrate, so they never lower the local count.
	active := max(localActive, r.countPoolActiveRunners(ctx))
	if active <= r.cfg.MaxIdleRunners {
		return "", nil
	}

	attrs := []any{
		slog.Int("active_runners", active),
		slog.Int("local_active_runners", localActive),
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

// countPoolActiveRunners returns the active runners of every release that shares the
// WorkerPool, from the metrics of their controllers. It returns 0 if Prometheus or the pool
// is not configured, or if the query fails, so that the gate uses the local count alone.
func (r *Reconciler) countPoolActiveRunners(ctx context.Context) int {
	if r.cfg.ColdQueuePromURL == "" || r.cfg.PoolNamespace == "" || r.cfg.PoolName == "" {
		return 0
	}
	ctx, cancel := context.WithTimeout(ctx, r.cfg.PreflightTimeout)
	defer cancel()
	// PromQL string literals use Go escaping, so %q quotes the label values safely.
	query := fmt.Sprintf(`sum(max by (atespace, scale_set) (ate_ci_runner_actors_active{pool_namespace=%q,pool=%q}))`,
		r.cfg.PoolNamespace, r.cfg.PoolName)
	count, err := r.queryScalar(ctx, r.cfg.ColdQueuePromURL, query)
	if err == nil && count < 0 {
		err = fmt.Errorf("prometheus returned negative count %g", count)
	}
	if err != nil {
		r.logger.Warn("pool-wide runner count unavailable; cold-queue gate counts only this atespace",
			slog.String("error", err.Error()))
		return 0
	}
	return int(min(math.Ceil(count), math.MaxInt32))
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
