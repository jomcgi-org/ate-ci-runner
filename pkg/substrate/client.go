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
	"maps"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/jomcgi-org/ate-ci-runner/pkg/ateapi"
	"github.com/jomcgi-org/ate-ci-runner/pkg/provider"
)

const (
	targetActorHeader = "ate-target-actor"
	egressPolicyName  = "default"
)

// ReservedStagingTagPrefix starts the name of every tag whose restore is not verified yet. No
// public tag prefix may overlap it, so runners are never dispatched from such a tag.
const ReservedStagingTagPrefix = "stg-"

// IsStagingTag reports whether name belongs to an unverified staging tag.
func IsStagingTag(name string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(name)), ReservedStagingTagPrefix)
}

// ValidateTagPrefix rejects a public tag prefix that can match a staging tag: one that starts
// with ReservedStagingTagPrefix, or that is itself the start of it, like "s". An empty prefix is
// valid and means that tags are not used.
func ValidateTagPrefix(prefix string) error {
	clean := strings.ToLower(strings.TrimSpace(prefix))
	if clean == "" {
		return nil
	}
	if IsStagingTag(clean) || strings.HasPrefix(ReservedStagingTagPrefix, clean) {
		return fmt.Errorf("tag prefix %q overlaps %q, which is reserved for unverified staging tags", prefix, ReservedStagingTagPrefix)
	}
	return nil
}

// ActorInfo describes an actor observed on Agent Substrate.
type ActorInfo struct {
	Name       string
	UID        string
	SourceTag  string
	CreateTime time.Time
	// Suspended is true for an actor that can be resumed, as opposed to a crashed or a
	// deleting one.
	Suspended bool
	// Deleting is true for an actor whose deletion Substrate has accepted but not finished.
	// DeleteSince is then its delete time or else its last update time, and zero if neither is known.
	Deleting    bool
	DeleteSince time.Time
}

// SpawnResult reports the outcome of spawning a single-use runner actor.
type SpawnResult struct {
	UID      string
	Duration time.Duration
}

// SeedRef identifies the active ActorTemplate and optional same-template Tag
// used to seed new runner actors.
type SeedRef struct {
	TemplateName  string
	TemplateUID   string
	SourceTag     string
	TagCreateTime time.Time
}

// ClusterState summarizes active runner actors, exited runner actors, active
// non-runner actors (e.g. tagRefresh maintenance actors), and the set of WorkerPool
// pods currently hosting active actors.
type ClusterState struct {
	Active         map[string]ActorInfo
	Exited         []ActorInfo
	ExternalActive int
	BusyWorkerPods map[string]struct{}
}

// Runtime is the subset of Agent Substrate control + router operations used by the controller.
type Runtime interface {
	ActiveSeed(ctx context.Context) (SeedRef, error)
	SpawnRunner(ctx context.Context, actorName string, seed SeedRef, bootstrap provider.Bootstrap) (SpawnResult, error)
	DeleteRunner(ctx context.Context, actorName, uid string) error
	ListActiveRunners(ctx context.Context) (ClusterState, error)
}

// ClientConfig configures Client.
type ClientConfig struct {
	Atespace     string
	TemplatePref string
	TagPrefix    string
	ActorPrefix  string
	// ExcludeActorPrefix names actors of another controller in the atespace whose prefix starts with
	// ActorPrefix. They count as external actors, and this client never reports them as its own.
	ExcludeActorPrefix  string
	PoolNamespace       string
	PoolName            string
	HTTPEgress          []HTTPEgressRule
	HTTPSEgress         []HTTPSEgressRule
	TLSHosts            []string
	ExtraEnv            map[string]string
	AllowInsecureRouter bool // only for local httptest unit tests
}

// ValidateRouterEndpoint enforces HTTPS, a valid host, no userinfo, and a non-empty TLS server name.
func ValidateRouterEndpoint(routerURL, serverName string) error {
	u, err := url.Parse(routerURL)
	if err != nil {
		return fmt.Errorf("invalid router URL %q: %w", routerURL, err)
	}
	if u.Scheme != "https" {
		return fmt.Errorf("router URL %q must use https scheme", routerURL)
	}
	if u.Hostname() == "" {
		return fmt.Errorf("router URL %q must include a host", routerURL)
	}
	if u.User != nil {
		return fmt.Errorf("router URL %q must not embed userinfo", routerURL)
	}
	if strings.TrimSpace(serverName) == "" {
		return errors.New("router TLS server name is required")
	}
	return nil
}

// Client spawns single-use actors from golden-snapshot ActorTemplates on Agent Substrate
// and dispatches ephemeral CI bootstraps over the mTLS atenet-router.
type Client struct {
	control       ateapi.ControlClient
	httpClient    *http.Client
	sessionHTTP   *http.Client // no client timeout; every session request has its own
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
) (*Client, error) {
	if strings.TrimSpace(cfg.Atespace) == "" {
		return nil, errors.New("substrate atespace is required")
	}
	if strings.TrimSpace(cfg.TemplatePref) == "" {
		return nil, errors.New("substrate template prefix is required")
	}
	if strings.TrimSpace(cfg.ActorPrefix) == "" {
		return nil, errors.New("substrate actor prefix is required")
	}
	if cfg.ExcludeActorPrefix != "" && strings.HasPrefix(cfg.ActorPrefix, cfg.ExcludeActorPrefix) {
		return nil, fmt.Errorf("excluded actor prefix %q covers the whole actor prefix %q", cfg.ExcludeActorPrefix, cfg.ActorPrefix)
	}
	if err := ValidateTagPrefix(cfg.TagPrefix); err != nil {
		return nil, err
	}
	if !cfg.AllowInsecureRouter {
		serverName := ""
		if routerTLS != nil {
			serverName = routerTLS.ServerName
		}
		if err := ValidateRouterEndpoint(routerURL, serverName); err != nil {
			return nil, err
		}
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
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
	noRedirect := func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{
		control:       ateapi.NewControlClient(conn),
		httpClient:    &http.Client{Transport: transport, Timeout: 30 * time.Second, CheckRedirect: noRedirect},
		sessionHTTP:   &http.Client{Transport: transport, CheckRedirect: noRedirect},
		routerBaseURL: strings.TrimRight(routerURL, "/"),
		cfg:           cfg,
		logger:        logger,
	}, nil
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

func (c *Client) listAllTags(ctx context.Context) ([]*ateapi.Tag, error) {
	var all []*ateapi.Tag
	var pageToken string
	for {
		resp, err := c.control.ListTags(ctx, &ateapi.ListTagsRequest{
			Atespace: c.cfg.Atespace,
			Options: &ateapi.ListOptions{
				PageSize:  200,
				PageToken: pageToken,
			},
		})
		if err != nil {
			return nil, fmt.Errorf("list tags in %s: %w", c.cfg.Atespace, err)
		}
		all = append(all, resp.GetTags()...)
		pageToken = resp.GetNextPageToken()
		if pageToken == "" {
			return all, nil
		}
	}
}

// ActiveSeed returns the newest ready ActorTemplate matching TemplatePref together
// with the newest COMPLETED same-template Tag matching TagPrefix (if TagPrefix is set).
// When no ready tag exists for the active template UID, SourceTag is empty and actors
// fall back cleanly to the template's base golden snapshot.
//
// TagPrefix is the promotion boundary: a tag with this prefix is dispatched as soon as it is
// COMPLETED, because COMPLETED only means "snapshot uploaded" and Substrate has no field for
// "restore verified". Package tagrefresh therefore verifies a staging tag, whose name starts
// with ReservedStagingTagPrefix, and creates the TagPrefix tag only after that check passes.
func (c *Client) ActiveSeed(ctx context.Context) (SeedRef, error) {
	templates, err := c.listAllActorTemplates(ctx)
	if err != nil {
		return SeedRef{}, err
	}
	var goldenTemplates []*ateapi.ActorTemplate
	var plainTemplates []*ateapi.ActorTemplate
	for _, tpl := range templates {
		meta := tpl.GetMetadata()
		name := meta.GetName()
		if !strings.HasPrefix(name, c.cfg.TemplatePref) {
			continue
		}
		// Exclude templates marked for deletion.
		if meta.GetDeleteTime() != nil {
			continue
		}
		gs := tpl.GetStatus().GetGoldenSnapshotStatus()
		if gs.GetErrorMessage() != "" {
			continue
		}
		if gs.GetGoldenTag().GetName() != "" {
			goldenTemplates = append(goldenTemplates, tpl)
			continue
		}
		if tpl.GetSnapshotConfig().GetGoldenSnapshotConfig().GetMode() == ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED {
			plainTemplates = append(plainTemplates, tpl)
		}
	}

	sortDesc := func(list []*ateapi.ActorTemplate) {
		sort.Slice(list, func(i, j int) bool {
			ti := list[i].GetMetadata().GetCreateTime().AsTime()
			tj := list[j].GetMetadata().GetCreateTime().AsTime()
			if ti.Equal(tj) {
				return list[i].GetMetadata().GetName() > list[j].GetMetadata().GetName()
			}
			return ti.After(tj)
		})
	}
	sortDesc(goldenTemplates)
	sortDesc(plainTemplates)

	candidates := goldenTemplates
	if len(candidates) == 0 {
		candidates = plainTemplates
	}
	if len(candidates) == 0 {
		return SeedRef{}, fmt.Errorf("no ready actor template with prefix %q in atespace %q", c.cfg.TemplatePref, c.cfg.Atespace)
	}

	// When TagPrefix is configured, prefer the newest ready template that
	// already has a COMPLETED tag so blue/green seed rollovers keep serving
	// warm runners from the previous template until tagRefresh warms the new
	// template (zero cold window).
	if c.cfg.TagPrefix != "" {
		tags, err := c.listAllTags(ctx)
		if err != nil {
			c.logger.Warn("list tags failed; falling back to base golden snapshot",
				slog.String("template", candidates[0].GetMetadata().GetName()),
				slog.String("error", err.Error()),
			)
		} else {
			bestTagByUID := make(map[string]struct {
				name    string
				created time.Time
			})
			for _, tag := range tags {
				meta := tag.GetMetadata()
				name := meta.GetName()
				// NewClient rejects a TagPrefix that matches staging tags; check again here,
				// because an unverified tag must never be dispatched.
				if IsStagingTag(name) || !strings.HasPrefix(name, c.cfg.TagPrefix) {
					continue
				}
				if meta.GetDeleteTime() != nil {
					continue
				}
				st := tag.GetStatus()
				if st.GetSnapshot().GetDurableSnapshot().GetState() != ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED {
					continue
				}
				uid := st.GetActorTemplateUid()
				if uid == "" {
					continue
				}
				created := meta.GetCreateTime().AsTime()
				cur, ok := bestTagByUID[uid]
				if !ok || created.After(cur.created) || (created.Equal(cur.created) && name > cur.name) {
					bestTagByUID[uid] = struct {
						name    string
						created time.Time
					}{name: name, created: created}
				}
			}
			for _, tpl := range candidates {
				uid := tpl.GetMetadata().GetUid()
				if best, ok := bestTagByUID[uid]; ok {
					return SeedRef{
						TemplateName:  tpl.GetMetadata().GetName(),
						TemplateUID:   uid,
						SourceTag:     best.name,
						TagCreateTime: best.created,
					}, nil
				}
			}
		}
	}

	chosen := candidates[0]
	return SeedRef{
		TemplateName: chosen.GetMetadata().GetName(),
		TemplateUID:  chosen.GetMetadata().GetUid(),
	}, nil
}

// ActiveSeedTemplate returns the active template name (convenience wrapper over ActiveSeed).
func (c *Client) ActiveSeedTemplate(ctx context.Context) (string, error) {
	seed, err := c.ActiveSeed(ctx)
	if err != nil {
		return "", err
	}
	return seed.TemplateName, nil
}

// BuildChildEgressPolicy builds the per-actor EgressPolicy attached to each spawned runner.
func (c *Client) BuildChildEgressPolicy() *ateapi.EgressPolicy {
	return BuildEgressPolicy(c.cfg.Atespace, c.cfg.HTTPEgress, c.cfg.HTTPSEgress, c.cfg.TLSHosts)
}

// SpawnRunner creates a single-use actor (seeded from seed.SourceTag when set, or
// from the template's base golden snapshot otherwise), attaches its EgressPolicy,
// resumes it, and dispatches the ephemeral bootstrap over the mTLS router.
func (c *Client) SpawnRunner(ctx context.Context, actorName string, seed SeedRef, bootstrap provider.Bootstrap) (SpawnResult, error) {
	start := time.Now()
	uid, rollback, err := c.createActor(ctx, actorName, seed)
	if err != nil {
		return SpawnResult{}, err
	}
	if _, err := c.control.ResumeActor(ctx, &ateapi.ResumeActorRequest{Actor: c.actorRef(actorName)}); err != nil {
		rollback()
		return SpawnResult{}, fmt.Errorf("resume actor %s: %w", actorName, err)
	}
	if err := c.dispatch(ctx, actorName, bootstrap); err != nil {
		rollback()
		return SpawnResult{}, fmt.Errorf("dispatch to %s: %w", actorName, err)
	}
	return SpawnResult{UID: uid, Duration: time.Since(start)}, nil
}

func (c *Client) actorRef(actorName string) *ateapi.ObjectRef {
	return &ateapi.ObjectRef{Atespace: c.cfg.Atespace, Name: actorName}
}

// createActor creates a suspended actor from seed and attaches its EgressPolicy. The returned
// rollback deletes the actor again; on error createActor has already called it.
func (c *Client) createActor(ctx context.Context, actorName string, seed SeedRef) (uid string, rollback func(), err error) {
	actor := &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: c.cfg.Atespace, Name: actorName},
		ActorTemplate: &ateapi.ObjectRef{Atespace: c.cfg.Atespace, Name: seed.TemplateName},
	}
	if seed.SourceTag != "" {
		actor.SourceTag = &ateapi.ObjectRef{Atespace: c.cfg.Atespace, Name: seed.SourceTag}
	}

	created, err := c.control.CreateActor(ctx, &ateapi.CreateActorRequest{
		Actor: actor,
	})
	if err != nil {
		return "", nil, fmt.Errorf("create actor %s: %w", actorName, err)
	}
	uid = created.GetMetadata().GetUid()
	rollback = func() {
		delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		if err := c.DeleteRunner(delCtx, actorName, uid); err != nil {
			c.logger.Warn("rollback delete actor failed", slog.String("actor", actorName), slog.String("error", err.Error()))
		}
	}

	if _, err := c.control.CreateActorEgressPolicy(ctx, &ateapi.CreateActorEgressPolicyRequest{
		Actor:        c.actorRef(actorName),
		EgressPolicy: c.BuildChildEgressPolicy(),
	}); err != nil {
		rollback()
		return "", nil, fmt.Errorf("create egress policy for %s: %w", actorName, err)
	}
	return uid, rollback, nil
}

func (c *Client) dispatch(ctx context.Context, actorName string, bootstrap provider.Bootstrap) error {
	bootstrap.RunnerName = actorName
	if len(c.cfg.ExtraEnv) > 0 {
		env := maps.Clone(c.cfg.ExtraEnv)
		// Provider-supplied variables take precedence over runner defaults.
		maps.Copy(env, bootstrap.Env)
		bootstrap.Env = env
	}
	payload, err := json.Marshal(bootstrap)
	if err != nil {
		return err
	}

	target := c.cfg.Atespace + "/" + actorName
	endpoint := c.routerBaseURL + "/dispatch"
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

// DeleteRunner deletes a runner actor using UID precondition when known, ignoring NotFound.
func (c *Client) DeleteRunner(ctx context.Context, actorName, uid string) error {
	req := &ateapi.DeleteActorRequest{
		Actor: &ateapi.ObjectRef{Atespace: c.cfg.Atespace, Name: actorName},
	}
	if uid != "" {
		req.Options = &ateapi.DeleteOptions{Uid: uid}
	}
	_, err := c.control.DeleteActor(ctx, req)
	if err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("delete actor %s: %w", actorName, err)
	}
	return nil
}

// IsActiveActor reports whether an actor is neither exited (CRASHED/SUSPENDED) nor being
// deleted. A new actor without a reported state counts as active.
func IsActiveActor(actor *ateapi.Actor) bool {
	if actor.GetMetadata().GetDeleteTime() != nil {
		return false
	}
	switch actor.GetStatus().GetState() {
	case ateapi.ActorState_ACTOR_STATE_CRASHED,
		ateapi.ActorState_ACTOR_STATE_SUSPENDED,
		ateapi.ActorState_ACTOR_STATE_DELETING:
		return false
	default:
		return true
	}
}

// isParked reports whether a suspended actor was checkpointed after it ran and its snapshot is
// in durable storage. Such an actor, for example an idle remote session, holds no worker and
// does not wait for one. A new actor that waits for its first ResumeActor has no snapshot of
// its own.
func isParked(actor *ateapi.Actor) bool {
	st := actor.GetStatus()
	if st.GetState() != ateapi.ActorState_ACTOR_STATE_SUSPENDED || st.GetLastAssignedGeneration() == 0 {
		return false
	}
	for _, snap := range st.GetSnapshots() {
		if snap.GetGeneration() == st.GetLastAssignedGeneration() {
			return snap.GetOwner() == ateapi.SnapshotOwner_SNAPSHOT_OWNER_ACTOR &&
				snap.GetDurableSnapshot().GetState() == ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED
		}
	}
	return false
}

// deleteSince returns the best known start of a deletion, or the zero time.
func deleteSince(meta *ateapi.ResourceMetadata) time.Time {
	for _, ts := range []*timestamppb.Timestamp{meta.GetDeleteTime(), meta.GetUpdateTime()} {
		// An unset timestamp converts to the Unix epoch, not to the zero time.
		if ts.IsValid() && ts.AsTime().Unix() > 0 {
			return ts.AsTime()
		}
	}
	return time.Time{}
}

// ownsActor reports whether the name belongs to the controller of this client.
func (c *Client) ownsActor(name string) bool {
	return strings.HasPrefix(name, c.cfg.ActorPrefix) &&
		(c.cfg.ExcludeActorPrefix == "" || !strings.HasPrefix(name, c.cfg.ExcludeActorPrefix))
}

// ListActiveRunners returns runner actors matching ActorPrefix split into active
// (RESUMING/RUNNING/SUSPENDING) and exited (CRASHED/SUSPENDED/DELETING), a count
// of active non-runner actors in the same atespace (such as tagRefresh
// maintenance or golden-snapshot actors), and the set of WorkerPool pod names
// currently assigned to active actors so scale-downs prefer idle worker pods.
//
// Any actor in the atespace stuck in ACTOR_STATE_DELETING (or carrying a
// DeleteTime) — including both runner and maintenance actors — is returned in
// Exited with a zero CreateTime so the controller reaper retries DeleteActor
// until Substrate releases the worker slot.
func (c *Client) ListActiveRunners(ctx context.Context) (ClusterState, error) {
	actors, err := c.listAllActors(ctx)
	if err != nil {
		return ClusterState{}, err
	}
	res := ClusterState{
		Active:         make(map[string]ActorInfo),
		BusyWorkerPods: make(map[string]struct{}),
	}
	recordBusyPod := func(actor *ateapi.Actor) {
		wa := actor.GetStatus().GetWorkerAssignment()
		if wa == nil {
			return
		}
		pod := strings.TrimSpace(wa.GetWorkerPod())
		if pod == "" {
			return
		}
		if c.cfg.PoolNamespace != "" && wa.GetWorkerNamespace() != "" && wa.GetWorkerNamespace() != c.cfg.PoolNamespace {
			return
		}
		if c.cfg.PoolName != "" && wa.GetWorkerPool() != "" && wa.GetWorkerPool() != c.cfg.PoolName {
			return
		}
		res.BusyWorkerPods[pod] = struct{}{}
	}
	now := time.Now()
	for _, actor := range actors {
		meta := actor.GetMetadata()
		name := meta.GetName()
		state := actor.GetStatus().GetState()
		deleting := meta.GetDeleteTime() != nil || state == ateapi.ActorState_ACTOR_STATE_DELETING
		if deleting {
			// Retry stuck DeleteActor RPCs for any actor in this atespace (e.g.
			// timed-out spawn rollback or failed tagRefresh cleanup while atelet
			// was busy) without waiting for suspendedGracePeriod.
			res.Exited = append(res.Exited, ActorInfo{
				Name:        name,
				UID:         meta.GetUid(),
				Deleting:    true,
				DeleteSince: deleteSince(meta),
			})
			continue
		}
		if !c.ownsActor(name) {
			// Count active external actors (e.g. tagRefresh maintenance or golden-snapshot
			// actors) as well as freshly created ones waiting on ResumeActor capacity.
			switch state {
			case ateapi.ActorState_ACTOR_STATE_CRASHED:
				continue
			case ateapi.ActorState_ACTOR_STATE_SUSPENDED, ateapi.ActorState_ACTOR_STATE_UNSPECIFIED:
				if isParked(actor) {
					continue
				}
				created := meta.GetCreateTime().AsTime()
				if !created.IsZero() && now.Sub(created) < 20*time.Minute {
					res.ExternalActive++
					recordBusyPod(actor)
				}
			default:
				res.ExternalActive++
				recordBusyPod(actor)
			}
			continue
		}
		info := ActorInfo{
			Name:       name,
			UID:        meta.GetUid(),
			SourceTag:  actor.GetSourceTag().GetName(),
			CreateTime: meta.GetCreateTime().AsTime(),
			Suspended:  state == ateapi.ActorState_ACTOR_STATE_SUSPENDED,
		}
		if !IsActiveActor(actor) {
			res.Exited = append(res.Exited, info)
			continue
		}
		res.Active[name] = info
		recordBusyPod(actor)
	}
	return res, nil
}

var _ Runtime = (*Client)(nil)
