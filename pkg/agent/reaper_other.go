//go:build !linux

package agent

import (
	"context"
	"log/slog"
)

// StartZombieReaper only applies to Linux PID namespaces.
func StartZombieReaper(context.Context, *slog.Logger) {}
