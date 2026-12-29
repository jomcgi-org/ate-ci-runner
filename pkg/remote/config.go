// Package remote implements the remote session controller: an HTTP API that runs commands of
// developers and CI agents on warm Agent Substrate actors.
//
// A session is one sticky actor that is forked from the same snapshot tag as CI runners. It
// stays warm between commands, is suspended while idle, and is forked again when a newer
// snapshot exists. All session state is in memory: a restarted controller deletes the actors of
// its predecessor, and clients get a new fork.
package remote

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/execapi"
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

// SessionRuntime is the subset of Agent Substrate operations that the controller uses.
type SessionRuntime interface {
	ActiveSeed(ctx context.Context) (substrate.SeedRef, error)
	CreateSessionActor(ctx context.Context, actorName string, seed substrate.SeedRef) (substrate.SessionActorInfo, error)
	ResumeSessionActor(ctx context.Context, actorName string, capacityWait time.Duration) (substrate.HealthzInfo, error)
	SuspendSessionActor(ctx context.Context, actorName string) error
	DeleteRunner(ctx context.Context, actorName, uid string) error
	ListActiveRunners(ctx context.Context) (substrate.ClusterState, error)
	StartExec(ctx context.Context, actorName, contentType string, body io.Reader) (string, error)
	PollExecLogs(ctx context.Context, actorName, execID string, offset int, wait time.Duration) (substrate.ExecLogsResponse, error)
	CancelExec(ctx context.Context, actorName, execID string) error
}

var _ SessionRuntime = (*substrate.Client)(nil)

// PodProtector marks WorkerPool pods that host active actors, so that a scale-down removes idle
// pods first.
type PodProtector interface {
	ProtectBusyWorkers(ctx context.Context, busyPods map[string]struct{}) error
}

// InvalidatePolicy decides when a newer snapshot tag replaces the actor of a session.
type InvalidatePolicy string

// Invalidation policies.
const (
	// InvalidateAlways replaces it on the first exec after a new tag.
	InvalidateAlways InvalidatePolicy = "always"
	// InvalidateOnRebase replaces it only if the base commit of the client changed too.
	InvalidateOnRebase InvalidatePolicy = "on-rebase"
	// InvalidateNever keeps it until its TTL ends.
	InvalidateNever InvalidatePolicy = "never"
)

// Config configures a Controller. Start from DefaultConfig.
type Config struct {
	ListenAddr string
	// SecretDir holds the bearer token and/or HMAC secret (see webhook.LoadAuth).
	SecretDir string
	// AllowUnauthenticated turns authentication off and ignores SecretDir.
	AllowUnauthenticated bool

	// ActorPrefix starts the name of every session actor. The controller deletes every other
	// actor with this prefix, so no other controller in the atespace may use it.
	ActorPrefix string
	// MaxActive limits the sessions that hold a worker.
	MaxActive int
	// MaxSuspended limits the suspended sessions. With 0, an idle session is deleted instead.
	MaxSuspended int
	// RunnersPerWorker is the number of actors that fit on one worker pod (for the HPA metric).
	RunnersPerWorker int

	IdleSuspend         time.Duration
	SessionTTL          time.Duration
	StaleSuspendedTTL   time.Duration
	ReapInterval        time.Duration
	SpawnTimeout        time.Duration
	InvalidateOnNewTag  InvalidatePolicy
	MaxBodyBytes        int64
	ExtraEnv            map[string]string // defaults that the env of a request overrides
	DefaultWorkDir      string
	PodProtector        PodProtector
	provisionPingPeriod time.Duration
	// pollFailureTimeout limits the recovery after a failed poll for output, over all retries.
	pollFailureTimeout time.Duration
	// resumeCapacityWait is how long a suspended actor waits for a free worker before the
	// session forks a new actor.
	resumeCapacityWait time.Duration
	shutdownTimeout    time.Duration // for requests to end by themselves
}

// DefaultConfig returns the production defaults.
func DefaultConfig() Config {
	return Config{
		ListenAddr:          ":8080",
		MaxActive:           2,
		MaxSuspended:        4,
		RunnersPerWorker:    1,
		IdleSuspend:         3 * time.Minute,
		SessionTTL:          30 * time.Minute,
		StaleSuspendedTTL:   10 * time.Minute,
		ReapInterval:        30 * time.Second,
		SpawnTimeout:        60 * time.Second,
		InvalidateOnNewTag:  InvalidateAlways,
		MaxBodyBytes:        execapi.DefaultMaxBodyBytes,
		provisionPingPeriod: 10 * time.Second,
		pollFailureTimeout:  time.Minute,
		resumeCapacityWait:  10 * time.Second,
		shutdownTimeout:     12 * time.Second,
	}
}

// Validate rejects settings that cannot work.
func (c Config) Validate() error {
	if strings.TrimSpace(c.ListenAddr) == "" {
		return errors.New("remote listen address is required")
	}
	if strings.TrimSpace(c.ActorPrefix) == "" {
		return errors.New("remote actor prefix is required")
	}
	if c.MaxActive < 1 || c.MaxSuspended < 0 {
		return errors.New("remote limits need at least 1 active and 0 suspended sessions")
	}
	if c.MaxBodyBytes < 1 {
		return errors.New("remote body limit must be positive")
	}
	for name, d := range map[string]time.Duration{
		"idle suspend": c.IdleSuspend, "session TTL": c.SessionTTL, "stale suspended TTL": c.StaleSuspendedTTL,
		"reap interval": c.ReapInterval, "spawn timeout": c.SpawnTimeout,
	} {
		if d <= 0 {
			return fmt.Errorf("remote %s must be positive", name)
		}
	}
	switch c.InvalidateOnNewTag {
	case InvalidateAlways, InvalidateOnRebase, InvalidateNever:
		return nil
	default:
		return fmt.Errorf("invalid invalidation policy %q (want always, on-rebase, or never)", c.InvalidateOnNewTag)
	}
}
