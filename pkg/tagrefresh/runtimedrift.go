package tagrefresh

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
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

// sandboxRuntimesEqual compares the class, the schema version, and the attributes in any order.
func sandboxRuntimesEqual(a, b *ateapi.ActorSandboxRuntime) bool {
	return a.GetSandboxClass() == b.GetSandboxClass() &&
		a.GetVersion().GetSchemaVersion() == b.GetVersion().GetSchemaVersion() &&
		maps.Equal(sandboxAttributes(a), sandboxAttributes(b))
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

// detectRuntimeDrift reports whether an active actor in the atespace runs under another sandbox
// runtime than the one tag was taken under, for example after a gVisor upgrade. Workers cannot
// restore memory from such a tag, so runners fall back to the root filesystem. It reports no
// drift when a runtime is not recorded or the actors cannot be listed.
func (r *Reconciler) detectRuntimeDrift(ctx context.Context, tag *ateapi.Tag) (drifted bool, tagRT, activeRT string) {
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
	for _, actor := range actors {
		if !substrate.IsActiveActor(actor) {
			continue
		}
		active := actor.GetStatus().GetWorkerAssignment().GetSandboxRuntime()
		if active.GetSandboxClass() == "" || sandboxRuntimesEqual(tagRuntime, active) {
			continue
		}
		return true, sandboxRuntimeSummary(tagRuntime), sandboxRuntimeSummary(active)
	}
	return false, "", ""
}

// checkRestoredRuntime returns an error when the restored actor runs under another sandbox
// runtime than the snapshot it was restored from. Such a restore succeeds, but without memory.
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
		sandboxRuntimesEqual(tagRuntime, actorRuntime) {
		return nil
	}
	return fmt.Errorf("verify actor %s sandbox runtime %s does not match snapshot runtime %s; restore fell back to rootfs",
		actorRef.GetName(), sandboxRuntimeSummary(actorRuntime), sandboxRuntimeSummary(tagRuntime))
}
