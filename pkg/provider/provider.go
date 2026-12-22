// Package provider defines the pluggable CI / SCM integration interface for ate-ci-runner.
package provider

import (
	"context"
	"errors"
)

// ErrAtCapacity indicates the controller already has maxRunners active actors and cannot
// accept an edge-triggered spawn request right now.
var ErrAtCapacity = errors.New("runner pool at max capacity")

// Bootstrap describes how an ephemeral sandbox actor should start a single-use CI runner.
type Bootstrap struct {
	// RunnerName is the unique ephemeral runner identifier (also used as the Substrate actor name).
	RunnerName string `json:"runner_name"`
	// Command is the executable and arguments to run inside the sandbox for generic /dispatch mode.
	Command []string `json:"command,omitempty"`
	// WorkDir is the runner working directory inside the sandbox (must remain under /tmp/).
	WorkDir string `json:"work_dir,omitempty"`
	// Env holds extra environment variables passed to the ephemeral runner process.
	Env map[string]string `json:"env,omitempty"`
	// JITConfig holds an optional GitHub Actions base64-encoded JIT runner configuration
	// for backwards-compatible /run-jit dispatch mode.
	JITConfig string `json:"jit_config,omitempty"`
}

// JobStarted records that a spawned runner picked up a CI job.
type JobStarted struct {
	RunnerName string
	JobID      string
}

// JobCompleted records that a runner finished executing its single CI job.
type JobCompleted struct {
	RunnerName string
	JobID      string
	Result     string
}

// Event is a batch of demand and lifecycle notifications emitted by a CI provider.
type Event struct {
	// AssignedJobs, when non-nil, reports the provider's total assigned/queued job count
	// (level-triggered reconciliation, e.g. GitHub Actions Runner Scale Sets).
	AssignedJobs *int
	// SpawnRequests requests spawning N additional ephemeral runners immediately
	// (edge-triggered dispatch, e.g. neutral webhook or queue-pop providers).
	SpawnRequests int
	// RetryPending asks the controller to retry unsatisfied level-triggered demand
	// (for example after WorkerPool HPA adds capacity following ResourceExhausted).
	RetryPending bool
	// Started lists runners that transitioned from idle to busy.
	Started []JobStarted
	// Completed lists runners whose single-use job finished and can be deleted.
	Completed []JobCompleted
}

// Handler receives lifecycle and demand events from a Provider.
type Handler interface {
	HandleEvent(ctx context.Context, ev Event) error
}

// Provider bridges an external CI / SCM system (GitHub Actions, webhook, GitLab, Buildkite,
// Forgejo, etc.) to the Substrate runner controller.
type Provider interface {
	// Name returns the short provider identifier (e.g. "github", "webhook").
	Name() string
	// DefaultEgressHosts returns the minimal TLS hostnames the provider's runner agent
	// requires to fetch jobs, clone code, and upload logs.
	DefaultEgressHosts() []string
	// Run connects to the CI control plane and streams demand and job lifecycle events
	// to handler until ctx is cancelled or a terminal error occurs.
	Run(ctx context.Context, maxRunners int, handler Handler) error
	// MintBootstrap creates single-use ephemeral credentials/arguments for runnerName.
	MintBootstrap(ctx context.Context, runnerName string) (Bootstrap, error)
}
