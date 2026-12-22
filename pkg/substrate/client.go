package substrate

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jomcgi-org/ate-ci-runner/pkg/ateapi"
	"github.com/jomcgi-org/ate-ci-runner/pkg/provider"
)

const (
	targetActorHeader = "ate-target-actor"
	egressPolicyName  = "default"
)

// DispatchMode selects the HTTP contract used to start the ephemeral runner inside a restored actor.
type DispatchMode string

const (
	// DispatchModeGeneric posts a provider-agnostic Bootstrap payload to POST /dispatch.
	DispatchModeGeneric DispatchMode = "dispatch"
	// DispatchModeRunJIT posts a GitHub Actions JIT payload to POST /run-jit for backwards
	// compatibility with legacy seed_entrypoint.py images.
	DispatchModeRunJIT DispatchMode = "run-jit"
)

// Runtime is the subset of Agent Substrate control + router operations used by the controller.
type Runtime interface {
	ActiveSeedTemplate(ctx context.Context) (string, error)
	SpawnRunner(ctx context.Context, actorName, templateName string, bootstrap provider.Bootstrap) (time.Duration, error)
	DeleteRunner(ctx context.Context, actorName string) error
	ListActiveRunners(ctx context.Context) (active map[string]bool, exited []string, err error)
}

// ClientConfig configures Client.
type ClientConfig struct {
	Atespace     string
	TemplatePref string
	ActorPrefix  string
	DispatchMode DispatchMode
	HTTPEgress   []HTTPEgressRule
	TLSHosts     []string
	ExtraEnv     map[string]string
	RBEEndpoint  string
}

// Client spawns single-use actors from golden-snapshot ActorTemplates on Agent Substrate
// and dispatches ephemeral CI bootstraps over the mTLS atenet-router.
type Client struct {
	control       ateapi.ControlClient
	httpClient    *http.Client
	routerBaseURL string
	cfg           ClientConfig
	logger        *slog.Logger
}

// NewClient constructs a Substrate Client from a gRPC connection and mTLS router TLS config.
func NewClient(
	conn grpc.ClientConnInterface,
	routerURL string,
	routerTLS *tls.Config,
	cfg ClientConfig,
	logger *slog.Logger,
) *Client {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	if cfg.DispatchMode == "" {
		cfg.DispatchMode = DispatchModeGeneric
	}
	transport := &http.Transport{
		Proxy:               nil,
		DialContext:         (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
		TLSClientConfig:     routerTLS,
		TLSHandshakeTimeout: 5 * time.Second,
		MaxIdleConns:        16,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     30 * time.Second,
	}
	return &Client{
		control: ateapi.NewControlClient(conn),
		httpClient: &http.Client{
			Transport: transport,
			Timeout:   30 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		routerBaseURL: strings.TrimRight(routerURL, "/"),
		cfg:           cfg,
		logger:        logger,
	}
}

func (c *Client) listAllActors(ctx context.Context) ([]*ateapi.Actor, error) {
	var all []*ateapi.Actor
	var pageToken string
	for {
		resp, err := c.control.ListActors(ctx, &ateapi.ListActorsRequest{
			Atespace: c.cfg.Atespace,
			Options: &ateapi.ListOptions{
				PageSize:  200,
				PageToken: pageToken,
			},
		})
		if err != nil {
			return nil, fmt.Errorf("list actors in %s: %w", c.cfg.Atespace, err)
		}
		all = append(all, resp.GetActors()...)
		pageToken = resp.GetNextPageToken()
		if pageToken == "" {
			return all, nil
		}
	}
}

func (c *Client) listAllActorTemplates(ctx context.Context) ([]*ateapi.ActorTemplate, error) {
	var all []*ateapi.ActorTemplate
	var pageToken string
	for {
		resp, err := c.control.ListActorTemplates(ctx, &ateapi.ListActorTemplatesRequest{
			Atespace: c.cfg.Atespace,
			Options: &ateapi.ListOptions{
				PageSize:  200,
				PageToken: pageToken,
			},
		})
		if err != nil {
			return nil, fmt.Errorf("list actor templates in %s: %w", c.cfg.Atespace, err)
		}
		all = append(all, resp.GetActorTemplates()...)
		pageToken = resp.GetNextPageToken()
		if pageToken == "" {
			return all, nil
		}
	}
}

// ActiveSeedTemplate returns the newest ActorTemplate matching TemplatePref whose golden
// snapshot is ready (goldenTag set and no errorMessage). Falls back to RUNNING fork seeds
// if golden templates are absent.
func (c *Client) ActiveSeedTemplate(ctx context.Context) (string, error) {
	templates, err := c.listAllActorTemplates(ctx)
	if err != nil && status.Code(errors.Unwrap(err)) != codes.Unimplemented {
		return "", err
	}
	var bestName string
	var bestTime time.Time
	for _, tpl := range templates {
		name := tpl.GetMetadata().GetName()
		if !strings.HasPrefix(name, c.cfg.TemplatePref) {
			continue
		}
		gs := tpl.GetStatus().GetGoldenSnapshotStatus()
		if gs.GetGoldenTag().GetName() == "" || gs.GetErrorMessage() != "" {
			continue
		}
		created := tpl.GetMetadata().GetCreateTime().AsTime()
		if bestName == "" || created.After(bestTime) {
			bestName = name
			bestTime = created
		}
	}
	if bestName != "" {
		return bestName, nil
	}

	actors, err := c.listAllActors(ctx)
	if err != nil {
		return "", err
	}
	for _, actor := range actors {
		if actor.GetStatus().GetFork().GetRole() != ateapi.ForkRole_FORK_ROLE_SEED {
			continue
		}
		if actor.GetStatus().GetState() != ateapi.ActorState_ACTOR_STATE_RUNNING {
			continue
		}
		tpl := actor.GetActorTemplate().GetName()
		if !strings.HasPrefix(tpl, c.cfg.TemplatePref) {
			continue
		}
		created := actor.GetMetadata().GetCreateTime().AsTime()
		if bestName == "" || created.After(bestTime) {
			bestName = tpl
			bestTime = created
		}
	}
	if bestName == "" {
		return "", fmt.Errorf("no ready golden snapshot with prefix %q in atespace %q", c.cfg.TemplatePref, c.cfg.Atespace)
	}
	return bestName, nil
}

// BuildChildEgressPolicy builds the per-actor EgressPolicy attached to each spawned runner.
func (c *Client) BuildChildEgressPolicy() *ateapi.EgressPolicy {
	return BuildEgressPolicy(c.cfg.Atespace, c.cfg.HTTPEgress, c.cfg.TLSHosts)
}

type runJITPayload struct {
	JITConfig          string `json:"jit_config"`
	RunnerName         string `json:"runner_name"`
	NativeLinkEndpoint string `json:"nativelink_endpoint,omitempty"`
	WorkDir            string `json:"work_dir,omitempty"`
}

// SpawnRunner creates a single-use actor, attaches its EgressPolicy, resumes it from the
// golden snapshot, and dispatches the ephemeral bootstrap over the mTLS router.
func (c *Client) SpawnRunner(ctx context.Context, actorName, templateName string, bootstrap provider.Bootstrap) (time.Duration, error) {
	start := time.Now()
	actorRef := &ateapi.ObjectRef{Atespace: c.cfg.Atespace, Name: actorName}

	if _, err := c.control.CreateActor(ctx, &ateapi.CreateActorRequest{
		Actor: &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: c.cfg.Atespace, Name: actorName},
			ActorTemplate: &ateapi.ObjectRef{Atespace: c.cfg.Atespace, Name: templateName},
		},
	}); err != nil {
		return 0, fmt.Errorf("create actor %s: %w", actorName, err)
	}

	cleanup := true
	defer func() {
		if cleanup {
			delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			defer cancel()
			if err := c.DeleteRunner(delCtx, actorName); err != nil {
				c.logger.Warn("rollback delete actor failed", slog.String("actor", actorName), slog.String("error", err.Error()))
			}
		}
	}()

	if _, err := c.control.CreateActorEgressPolicy(ctx, &ateapi.CreateActorEgressPolicyRequest{
		Actor:        actorRef,
		EgressPolicy: c.BuildChildEgressPolicy(),
	}); err != nil {
		return 0, fmt.Errorf("create egress policy for %s: %w", actorName, err)
	}

	if _, err := c.control.ResumeActor(ctx, &ateapi.ResumeActorRequest{
		Actor: actorRef,
	}); err != nil {
		return 0, fmt.Errorf("resume actor %s: %w", actorName, err)
	}

	if err := c.dispatch(ctx, actorName, bootstrap); err != nil {
		return 0, fmt.Errorf("dispatch to %s: %w", actorName, err)
	}

	cleanup = false
	return time.Since(start), nil
}

func (c *Client) dispatch(ctx context.Context, actorName string, bootstrap provider.Bootstrap) error {
	var (
		path    string
		payload []byte
		err     error
	)

	switch c.cfg.DispatchMode {
	case DispatchModeRunJIT:
		if bootstrap.JITConfig == "" {
			return errors.New("dispatch mode run-jit requires non-empty JITConfig")
		}
		path = "/run-jit"
		payload, err = json.Marshal(runJITPayload{
			JITConfig:          bootstrap.JITConfig,
			RunnerName:         actorName,
			NativeLinkEndpoint: c.cfg.RBEEndpoint,
			WorkDir:            bootstrap.WorkDir,
		})
	default:
		path = "/dispatch"
		merged := bootstrap
		merged.RunnerName = actorName
		if len(c.cfg.ExtraEnv) > 0 || c.cfg.RBEEndpoint != "" {
			env := make(map[string]string, len(bootstrap.Env)+len(c.cfg.ExtraEnv)+1)
			for k, v := range c.cfg.ExtraEnv {
				env[k] = v
			}
			if c.cfg.RBEEndpoint != "" {
				env["RBE_ENDPOINT"] = c.cfg.RBEEndpoint
				env["NATIVELINK_ENDPOINT"] = c.cfg.RBEEndpoint
			}
			for k, v := range bootstrap.Env {
				env[k] = v
			}
			merged.Env = env
		}
		payload, err = json.Marshal(merged)
	}
	if err != nil {
		return err
	}

	target := c.cfg.Atespace + "/" + actorName
	endpoint := c.routerBaseURL + path
	var lastErr error
	for attempt := range 5 {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(attempt) * 250 * time.Millisecond):
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.Header.Set(targetActorHeader, target)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("User-Agent", "ate-ci-runner")

		resp, err := c.httpClient.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()

		if resp.StatusCode == http.StatusAccepted || resp.StatusCode == http.StatusOK {
			return nil
		}
		lastErr = fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		if resp.StatusCode >= 400 && resp.StatusCode < 500 && resp.StatusCode != http.StatusTooManyRequests {
			return lastErr
		}
	}
	if lastErr == nil {
		lastErr = errors.New("unknown router error")
	}
	return lastErr
}

// DeleteRunner deletes a runner actor, ignoring NotFound.
func (c *Client) DeleteRunner(ctx context.Context, actorName string) error {
	_, err := c.control.DeleteActor(ctx, &ateapi.DeleteActorRequest{
		Actor: &ateapi.ObjectRef{Atespace: c.cfg.Atespace, Name: actorName},
	})
	if err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("delete actor %s: %w", actorName, err)
	}
	return nil
}

// ListActiveRunners returns runner actors matching ActorPrefix split into active
// (RESUMING/RUNNING) and exited (CRASHED/SUSPENDED or fork.exit_time set).
func (c *Client) ListActiveRunners(ctx context.Context) (map[string]bool, []string, error) {
	actors, err := c.listAllActors(ctx)
	if err != nil {
		return nil, nil, err
	}
	active := make(map[string]bool)
	var exited []string
	for _, actor := range actors {
		name := actor.GetMetadata().GetName()
		if !strings.HasPrefix(name, c.cfg.ActorPrefix) {
			continue
		}
		st := actor.GetStatus()
		if st.GetFork().GetRole() == ateapi.ForkRole_FORK_ROLE_SEED {
			continue
		}
		state := st.GetState()
		if state == ateapi.ActorState_ACTOR_STATE_DELETING {
			continue
		}
		if st.GetFork().GetExitTime() != nil ||
			state == ateapi.ActorState_ACTOR_STATE_CRASHED ||
			state == ateapi.ActorState_ACTOR_STATE_SUSPENDED {
			exited = append(exited, name)
			continue
		}
		active[name] = true
	}
	return active, exited, nil
}

var _ Runtime = (*Client)(nil)
