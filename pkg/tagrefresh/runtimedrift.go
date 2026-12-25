package tagrefresh

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"math/big"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jomcgi-org/ate-ci-runner/pkg/ateapi"
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

func sandboxAttributes(rt *ateapi.ActorSandboxRuntime) map[string]string {
	attrs := make(map[string]string)
	for _, attr := range rt.GetVersion().GetAttributes() {
		attrs[attr.GetKey()] = attr.GetValue()
	}
	return attrs
}

// sandboxRuntimeCompatible follows VersionedSandboxCompat. Workers may gain
// attributes and CPU features without invalidating existing snapshots.
func sandboxRuntimeCompatible(snapshot, worker *ateapi.ActorSandboxRuntime) bool {
	if snapshot.GetSandboxClass() == "" || snapshot.GetSandboxClass() != worker.GetSandboxClass() ||
		snapshot.GetVersion().GetSchemaVersion() != worker.GetVersion().GetSchemaVersion() {
		return false
	}
	attrs := sandboxAttributes(worker)
	for _, attr := range snapshot.GetVersion().GetAttributes() {
		key, required := attr.GetKey(), attr.GetValue()
		available, ok := attrs[key]
		if !ok {
			return false
		}
		if required == available {
			continue
		}
		if key != "cpu_features" {
			return false
		}
		snapMask, snapOK := new(big.Int).SetString(required, 16)
		workerMask, workerOK := new(big.Int).SetString(available, 16)
		if !snapOK || !workerOK || snapMask.Sign() < 0 || workerMask.Sign() < 0 ||
			new(big.Int).AndNot(snapMask, workerMask).Sign() != 0 {
			return false
		}
	}
	return true
}

// sandboxRuntimeSummary formats rt for logs and errors, with the attributes sorted by key.
func sandboxRuntimeSummary(rt *ateapi.ActorSandboxRuntime) string {
	if rt.GetSandboxClass() == "" {
		return "unset"
	}
	attrs := sandboxAttributes(rt)
	pairs := make([]string, 0, len(attrs))
	for _, key := range slices.Sorted(maps.Keys(attrs)) {
		pairs = append(pairs, key+"="+attrs[key])
	}
	return fmt.Sprintf("%s/%s{%s}", rt.GetSandboxClass(), rt.GetVersion().GetSchemaVersion(), strings.Join(pairs, ","))
}

// detectRuntimeDrift checks actors restored from this tag and newer actors
// of the active template. Older jobs can still run on pre-upgrade workers.
func (r *Reconciler) detectRuntimeDrift(ctx context.Context, tplName string, tag *ateapi.Tag) (drifted bool, tagRT, activeRT string) {
	tagRuntime := tag.GetStatus().GetSnapshot().GetSandboxRuntime()
	if tagRuntime.GetSandboxClass() == "" {
		return false, "", ""
	}
	actors, err := r.listActors(ctx)
	if err != nil {
		r.logger.Warn("list actors for sandbox runtime drift check failed; assuming no drift",
			slog.String("error", err.Error()))
		return false, "", ""
	}
	tagName := tag.GetMetadata().GetName()
	tagCreated := tag.GetMetadata().GetCreateTime()
	for _, actor := range actors {
		if !substrate.IsActiveActor(actor) {
			continue
		}
		fromTag := tagName != "" && actor.GetSourceTag().GetName() == tagName
		created := actor.GetMetadata().GetCreateTime()
		newer := actor.GetActorTemplate().GetName() == tplName && created != nil && tagCreated != nil &&
			created.AsTime().After(tagCreated.AsTime())
		if !fromTag && !newer {
			continue
		}
		active := actor.GetStatus().GetWorkerAssignment().GetSandboxRuntime()
		if active.GetSandboxClass() == "" || sandboxRuntimeCompatible(tagRuntime, active) {
			continue
		}
		return true, sandboxRuntimeSummary(tagRuntime), sandboxRuntimeSummary(active)
	}
	return false, "", ""
}

// checkRestoredRuntime returns an error when the restored actor runs on a worker
// incompatible with the snapshot. Such a restore succeeds, but without memory.
// The check passes when either runtime is not recorded.
func (r *Reconciler) checkRestoredRuntime(ctx context.Context, actorRef *ateapi.ObjectRef, tagRuntime *ateapi.ActorSandboxRuntime) error {
	getCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	actor, err := r.control.GetActor(getCtx, &ateapi.GetActorRequest{Actor: actorRef})
	if status.Code(err) == codes.Unimplemented {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get verify actor %s: %w", actorRef.GetName(), err)
	}
	actorRuntime := actor.GetStatus().GetWorkerAssignment().GetSandboxRuntime()
	if tagRuntime.GetSandboxClass() == "" || actorRuntime.GetSandboxClass() == "" ||
		sandboxRuntimeCompatible(tagRuntime, actorRuntime) {
		return nil
	}
	return fmt.Errorf("verify actor %s sandbox runtime %s does not match snapshot runtime %s; restore fell back to rootfs",
		actorRef.GetName(), sandboxRuntimeSummary(actorRuntime), sandboxRuntimeSummary(tagRuntime))
}
