// Package tagrefresh reconciles an immutable Agent Substrate ActorTemplate's
// incremental snapshot tag chain against a Git repository revision.
//
// Lifecycle per reconcile:
//  1. Resolve target Git revision (explicit --revision or git ls-remote with
//     optional read-only token / GitHub App secret).
//  2. Locate the active ready ActorTemplate matching --template-prefix.
//  3. List COMPLETED tags matching --tag-prefix under that ActorTemplate UID.
//     Short-circuit (<1s) if the newest ready tag already matches the target
//     revision, does not require a periodic clean rebase, and was taken under the
//     sandbox runtime that active actors use.
//     With --skip-when-busy, also stop here while CI runners are active, unless the
//     newest ready tag has reached --max-tag-age or has a drifted sandbox runtime, or
//     no ready tag exists.
//  4. Spawn a dedicated, isolated maintenance actor from either the newest ready
//     tag (incremental delta) or the base template golden snapshot (day-0 /
//     periodic rebase), attach the maintenance EgressPolicy, and resume it.
//  5. Invoke POST /warm over the mTLS atenet-router. On failure, delete the
//     maintenance actor and abort without suspending or tagging.
//  6. Call SuspendActor(DURABILITY_MODE_ASYNCHRONOUS) -> CreateTag(ATESPACE)
//     (separates local checkpoint from remote S3 upload so large DurableDir
//     snapshots do not exceed the per-RPC atelet suspend deadline)
//     and wait for SNAPSHOT_STORAGE_STATE_COMPLETED.
//     The tag is a staging tag, whose name never matches --tag-prefix.
//  7. Verify restore by spawning a temporary verify actor from the staging tag and
//     checking GET /healthz (ok=true, runner_started=false), then delete the
//     staging tag. Stop here on verification failure.
//  8. Promote: create the --tag-prefix tag from the same suspended maintenance
//     actor. The controller dispatches runners from any COMPLETED tag with this
//     prefix, so it must not exist before step 7 passes. With --skip-verify,
//     steps 6 and 7 create no staging tag.
//  9. Prune old tags beyond --keep-tags and staging tags left by a crashed
//     refresh, strictly skipping any tag still referenced by any existing actor
//     in the atespace.
package tagrefresh

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jomcgi-org/ate-ci-runner/pkg/ateapi"
	"github.com/jomcgi-org/ate-ci-runner/pkg/seedbuild"
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

const (
	targetActorHeader  = "ate-target-actor"
	maxTagNameLen      = 63
	maxRestoreAttempts = 2

	// originMarker starts the optional tag name segment that holds the start of the lineage.
	originMarker = "b"

	// maxStagingPrefixLen leaves 31 characters for "<gen>-<rev12>-<unix>": up to 7 generation digits.
	maxStagingPrefixLen = 32
)

var (
	hexSHARe   = regexp.MustCompile(`^[0-9a-fA-F]{12,64}$`)
	dnsLabelRe = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
)

// Config configures the incremental snapshot tag reconciler.
type Config struct {
	Atespace         string
	TemplatePrefix   string
	TagPrefix        string
	MaintActorPrefix string
	GitURL           string
	GitRef           string
	GitUsername      string
	GitTokenFile     string
	GitAppDir        string
	GitAppAPIURL     string
	Revision         string // optional explicit revision override (skips git ls-remote)
	HTTPEgress       []substrate.HTTPEgressRule
	HTTPSEgress      []substrate.HTTPSEgressRule
	TLSHosts         []string
	ExtraEnv         map[string]string
	KeepTags         int
	MaxChainDepth    int
	MaxBaseAge       time.Duration
	RebaseSchedule   string // five-field cron expression of clean rebases; empty turns them off
	RebaseTimezone   string // IANA time zone of RebaseSchedule
	Force            bool
	ForceRebase      bool
	SkipVerify       bool
	WarmTimeout      time.Duration
	SuspendTimeout   time.Duration
	TagWait          time.Duration
	ScheduleTimeout  time.Duration
	PollInterval     time.Duration
	StalePendingAge  time.Duration
	PreflightPromURL string
	PreflightTimeout time.Duration
	PreflightChecks  []PreflightCheck

	// Cold-queue gate: skip the refresh while more than MaxIdleRunners runner actors
	// are active, unless the newest ready tag has reached MaxTagAge or none exists.
	SkipWhenBusy      bool
	MaxIdleRunners    int
	RunnerActorPrefix string        // empty counts every active non-maintenance actor
	MaxTagAge         time.Duration // 0 disables the age bypass
	// ExcludeActorPrefix names actors that do not count although they match RunnerActorPrefix.
	ExcludeActorPrefix string
	// With PoolNamespace, PoolName, and a Prometheus URL, the gate also counts the runners of
	// other releases that share the WorkerPool. ColdQueuePromURL defaults to PreflightPromURL.
	PoolNamespace    string
	PoolName         string
	ColdQueuePromURL string

	AllowInsecure bool // only for local httptest unit tests
}

// DefaultConfig returns sensible defaults for incremental snapshot tag refreshes.
func DefaultConfig() Config {
	return Config{
		Atespace:         "ci-runners",
		TemplatePrefix:   "ci-runner-gs-",
		TagPrefix:        "ci-runner-t-",
		MaintActorPrefix: "tag-refresh-",
		GitRef:           "main",
		GitUsername:      "x-access-token",
		KeepTags:         2,
		MaxChainDepth:    24,
		MaxBaseAge:       24 * time.Hour,
		RebaseTimezone:   "UTC",
		WarmTimeout:      20 * time.Minute,
		SuspendTimeout:   10 * time.Minute,
		TagWait:          5 * time.Minute,
		ScheduleTimeout:  5 * time.Minute,
		PollInterval:     3 * time.Second,
		StalePendingAge:  30 * time.Minute,
		PreflightTimeout: 10 * time.Second,
	}
}

// Result describes the outcome of a single tag refresh reconciliation.
type Result struct {
	Skipped      bool
	SkipReason   string
	Rebased      bool
	TemplateName string
	TemplateUID  string
	ParentTag    string
	TagName      string
	Generation   int
	Revision     string
	WarmDuration time.Duration
	TotalElapsed time.Duration
	PrunedTags   []string
}

// RevisionResolver resolves the target Git revision (injectable for tests).
type RevisionResolver func(ctx context.Context) (string, error)

// Reconciler drives incremental Substrate Tag snapshots on an immutable ActorTemplate.
type Reconciler struct {
	cfg                 Config
	control             ateapi.ControlClient
	routerBaseURL       string
	warmHTTPClient      *http.Client
	checkHTTPClient     *http.Client
	preflightHTTPClient *http.Client
	resolveRevision     RevisionResolver
	rebaseCron          *cronSchedule // nil without RebaseSchedule
	rebaseLoc           *time.Location
	nowFn               func() time.Time
	logger              *slog.Logger
}

// New constructs a Reconciler from a gRPC ControlClient connection and mTLS router config.
func New(
	cfg Config,
	conn grpc.ClientConnInterface,
	routerURL string,
	routerTLS *tls.Config,
	logger *slog.Logger,
) (*Reconciler, error) {
	if strings.TrimSpace(cfg.Atespace) == "" {
		return nil, errors.New("atespace is required")
	}
	if strings.TrimSpace(cfg.TemplatePrefix) == "" {
		return nil, errors.New("template prefix is required")
	}
	if strings.TrimSpace(cfg.TagPrefix) == "" {
		return nil, errors.New("tag prefix is required")
	}
	if err := substrate.ValidateTagPrefix(cfg.TagPrefix); err != nil {
		return nil, err
	}
	if strings.TrimSpace(cfg.MaintActorPrefix) == "" {
		cfg.MaintActorPrefix = "tag-refresh-"
	}
	if strings.TrimSpace(cfg.Revision) == "" && strings.TrimSpace(cfg.GitURL) == "" {
		return nil, errors.New("either --git-url or --revision is required")
	}
	if strings.TrimSpace(cfg.GitTokenFile) != "" && strings.TrimSpace(cfg.GitAppDir) != "" {
		return nil, errors.New("set only one of --git-token-file or --git-github-app-dir")
	}
	if !cfg.AllowInsecure {
		serverName := ""
		if routerTLS != nil {
			serverName = routerTLS.ServerName
		}
		if err := substrate.ValidateRouterEndpoint(routerURL, serverName); err != nil {
			return nil, err
		}
	}
	if cfg.KeepTags < 1 {
		cfg.KeepTags = 1
	}
	if cfg.MaxChainDepth < 1 {
		cfg.MaxChainDepth = 24
	}
	if cfg.WarmTimeout <= 0 {
		cfg.WarmTimeout = 20 * time.Minute
	}
	if cfg.SuspendTimeout <= 0 {
		cfg.SuspendTimeout = 10 * time.Minute
	}
	if cfg.TagWait <= 0 {
		cfg.TagWait = 5 * time.Minute
	}
	if cfg.ScheduleTimeout <= 0 {
		cfg.ScheduleTimeout = 5 * time.Minute
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 3 * time.Second
	}
	if cfg.StalePendingAge <= 0 {
		cfg.StalePendingAge = 30 * time.Minute
	}
	if cfg.PreflightTimeout <= 0 {
		cfg.PreflightTimeout = 10 * time.Second
	}
	cfg.PreflightPromURL = strings.TrimRight(strings.TrimSpace(cfg.PreflightPromURL), "/")
	cfg.ColdQueuePromURL = strings.TrimRight(strings.TrimSpace(cfg.ColdQueuePromURL), "/")
	if cfg.ColdQueuePromURL == "" {
		cfg.ColdQueuePromURL = cfg.PreflightPromURL
	}
	if len(cfg.PreflightChecks) > 0 && cfg.PreflightPromURL == "" {
		return nil, errors.New("--preflight-prom-url is required when --preflight-check is set")
	}
	if cfg.MaxIdleRunners < 0 {
		return nil, errors.New("--max-idle-runners must be >= 0")
	}
	if cfg.MaxTagAge < 0 {
		return nil, errors.New("--max-tag-age must be >= 0")
	}
	cfg.RebaseTimezone = strings.TrimSpace(cfg.RebaseTimezone)
	if cfg.RebaseTimezone == "" {
		cfg.RebaseTimezone = "UTC"
	}
	rebaseLoc, err := time.LoadLocation(cfg.RebaseTimezone)
	if err != nil {
		return nil, fmt.Errorf("invalid --rebase-timezone: %w", err)
	}
	var rebaseCron *cronSchedule
	if cfg.RebaseSchedule = strings.TrimSpace(cfg.RebaseSchedule); cfg.RebaseSchedule != "" {
		if rebaseCron, err = parseCron(cfg.RebaseSchedule); err != nil {
			return nil, fmt.Errorf("invalid --rebase-schedule: %w", err)
		}
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	transport := &http.Transport{
		Proxy:               nil,
		DialContext:         (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
		TLSClientConfig:     routerTLS,
		TLSHandshakeTimeout: 10 * time.Second,
		MaxIdleConns:        8,
		MaxIdleConnsPerHost: 8,
		IdleConnTimeout:     30 * time.Second,
	}

	r := &Reconciler{
		cfg:           cfg,
		control:       ateapi.NewControlClient(conn),
		routerBaseURL: strings.TrimRight(routerURL, "/"),
		warmHTTPClient: &http.Client{
			Transport: transport,
			Timeout:   cfg.WarmTimeout + 30*time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		checkHTTPClient: &http.Client{
			Transport: transport,
			Timeout:   30 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		preflightHTTPClient: &http.Client{
			Timeout: cfg.PreflightTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		rebaseCron: rebaseCron,
		rebaseLoc:  rebaseLoc,
		nowFn:      time.Now,
		logger:     logger,
	}
	r.resolveRevision = r.defaultResolveRevision
	return r, nil
}

// FormatTagName formats a DNS-1123 compliant public Substrate Tag name encoding the
// incremental generation, 12-char revision prefix, and Unix timestamp. It rejects a prefix that
// overlaps the reserved staging prefix.
func FormatTagName(prefix string, gen int, rev string, now time.Time) (string, error) {
	if err := substrate.ValidateTagPrefix(prefix); err != nil {
		return "", err
	}
	return formatTagName(prefix, gen, rev, now)
}

// FormatTagNameWithOrigin is FormatTagName for a tag of the lineage that started at origin. From
// generation 2 on, it appends "-b<origin>" (Unix time in base 36), so that the origin is still
// known after the older tags are pruned. A name that would be too long gets no origin.
func FormatTagNameWithOrigin(prefix string, gen int, rev string, now, origin time.Time) (string, error) {
	name, err := FormatTagName(prefix, gen, rev, now)
	if err != nil || gen == 1 || origin.Unix() <= 0 {
		return name, err
	}
	full := name + "-" + originMarker + strconv.FormatInt(origin.Unix(), 36)
	if len(full) > maxTagNameLen {
		return name, nil
	}
	return full, nil
}

func formatTagName(prefix string, gen int, rev string, now time.Time) (string, error) {
	cleanPrefix := strings.ToLower(strings.TrimSpace(prefix))
	cleanRev := strings.ToLower(strings.TrimSpace(rev))
	if !hexSHARe.MatchString(cleanRev) {
		return "", fmt.Errorf("revision %q must be a 12-64 char hex SHA", rev)
	}
	if gen < 1 {
		return "", fmt.Errorf("generation must be >= 1, got %d", gen)
	}
	name := fmt.Sprintf("%s%d-%s-%d", cleanPrefix, gen, cleanRev[:12], now.UTC().Unix())
	if len(name) > maxTagNameLen {
		return "", fmt.Errorf("tag name %q exceeds %d characters (shorten tag prefix %q)", name, maxTagNameLen, prefix)
	}
	if !dnsLabelRe.MatchString(name) {
		return "", fmt.Errorf("tag name %q is not a valid DNS-1123 label", name)
	}
	return name, nil
}

// ParseTagName parses a tag name produced by FormatTagName, FormatTagNameWithOrigin, or
// FormatStagingTagName.
func ParseTagName(prefix, name string) (gen int, rev12 string, unixTS int64, ok bool) {
	gen, rev12, unixTS, _, ok = ParseTagNameWithOrigin(prefix, name)
	return gen, rev12, unixTS, ok
}

// ParseTagNameWithOrigin is ParseTagName that also returns the Unix time at which the lineage of
// the tag started. It is 0 if the name does not tell it. Generation 1 is its own origin.
func ParseTagNameWithOrigin(prefix, name string) (gen int, rev12 string, unixTS, originTS int64, ok bool) {
	cleanPrefix := strings.ToLower(strings.TrimSpace(prefix))
	rest, ok := strings.CutPrefix(name, cleanPrefix)
	if !ok {
		return 0, "", 0, 0, false
	}
	parts := strings.Split(rest, "-")
	if len(parts) != 3 && len(parts) != 4 {
		return 0, "", 0, 0, false
	}
	g, err := strconv.Atoi(parts[0])
	if err != nil || g < 1 {
		return 0, "", 0, 0, false
	}
	if len(parts[1]) != 12 || !hexSHARe.MatchString(parts[1]) {
		return 0, "", 0, 0, false
	}
	ts, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil || ts <= 0 {
		return 0, "", 0, 0, false
	}
	if len(parts) == 4 {
		text, marked := strings.CutPrefix(parts[3], originMarker)
		originTS, err = strconv.ParseInt(text, 36, 64)
		if !marked || err != nil || originTS <= 0 {
			return 0, "", 0, 0, false
		}
	}
	if g == 1 {
		originTS = ts
	}
	return g, strings.ToLower(parts[1]), ts, originTS, true
}

// StagingTagPrefix returns the name prefix of the unverified tags that belong to the public tag
// prefix. It always starts with substrate.ReservedStagingTagPrefix, which no valid public prefix
// matches. A long prefix is shortened and gets a hash of the full prefix, so two releases in one
// atespace do not share a staging prefix.
func StagingTagPrefix(prefix string) string {
	const marker = substrate.ReservedStagingTagPrefix
	cleanPrefix := strings.ToLower(strings.TrimSpace(prefix))
	if len(marker)+len(cleanPrefix) <= maxStagingPrefixLen {
		return marker + cleanPrefix
	}
	sum := sha256.Sum256([]byte(cleanPrefix))
	hash := "-" + hex.EncodeToString(sum[:4]) + "-"
	return marker + cleanPrefix[:maxStagingPrefixLen-len(marker)-len(hash)] + hash
}

// FormatStagingTagName formats the name of the staging tag that is verified before the public
// tag FormatTagName(prefix, gen, rev, now) is created.
func FormatStagingTagName(prefix string, gen int, rev string, now time.Time) (string, error) {
	if strings.TrimSpace(prefix) == "" {
		return "", errors.New("tag prefix is required")
	}
	if err := substrate.ValidateTagPrefix(prefix); err != nil {
		return "", err
	}
	return formatTagName(StagingTagPrefix(prefix), gen, rev, now)
}

func (r *Reconciler) defaultResolveRevision(ctx context.Context) (string, error) {
	if rev := strings.TrimSpace(r.cfg.Revision); rev != "" {
		rev = strings.ToLower(rev)
		if !hexSHARe.MatchString(rev) {
			return "", fmt.Errorf("invalid --revision %q (want 12-64 char hex SHA)", rev)
		}
		return rev, nil
	}
	token, err := r.readGitToken(ctx)
	if err != nil {
		return "", err
	}
	return resolveRemoteGitHead(ctx, r.cfg.GitURL, r.cfg.GitRef, r.cfg.GitUsername, token)
}

func (r *Reconciler) readGitToken(ctx context.Context) (string, error) {
	if strings.TrimSpace(r.cfg.GitAppDir) != "" {
		return seedbuild.MintGitHubAppToken(ctx, r.cfg.GitAppDir, r.cfg.GitAppAPIURL, r.cfg.GitURL, nil)
	}
	if strings.TrimSpace(r.cfg.GitTokenFile) == "" {
		return "", nil
	}
	b, err := os.ReadFile(r.cfg.GitTokenFile)
	if err != nil {
		return "", fmt.Errorf("read git token %s: %w", r.cfg.GitTokenFile, err)
	}
	return strings.TrimSpace(string(b)), nil
}

// resolveRemoteGitHead resolves a Git branch or ref to its commit SHA using the
// standard Git Smart HTTP protocol (GET <url>/info/refs?service=git-upload-pack)
// with pure Go stdlib net/http so it runs inside minimal distroless containers
// without requiring a git binary.
func resolveRemoteGitHead(ctx context.Context, gitURL, gitRef, username, token string) (string, error) {
	ref := strings.TrimSpace(gitRef)
	if ref == "" {
		ref = "HEAD"
	}
	base := strings.TrimRight(strings.TrimSpace(gitURL), "/")
	endpoint := base + "/info/refs?service=git-upload-pack"

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", fmt.Errorf("build git info/refs request: %w", err)
	}
	req.Header.Set("User-Agent", "git/2.45.0 ate-ci-runner")
	req.Header.Set("Accept", "application/x-git-upload-pack-advertisement")
	if token != "" {
		user := strings.TrimSpace(username)
		if user == "" {
			user = "x-access-token"
		}
		req.SetBasicAuth(user, token)
	}

	client := &http.Client{Timeout: 30 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("git smart-http %s: %w", sanitizeURL(gitURL), err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return "", fmt.Errorf("read git info/refs response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("git smart-http %s returned HTTP %d: %s", sanitizeURL(gitURL), resp.StatusCode, strings.TrimSpace(string(body)))
	}

	targetRef := ref
	if !strings.HasPrefix(ref, "refs/") && ref != "HEAD" {
		targetRef = "refs/heads/" + ref
	}
	sha, err := parseGitUploadPackRefs(body, targetRef)
	if err != nil {
		return "", fmt.Errorf("resolve %s from %s: %w", targetRef, sanitizeURL(gitURL), err)
	}
	return sha, nil
}

// parseGitUploadPackRefs parses a Git Smart HTTP pkt-line ref advertisement
// (as well as plain dumb-HTTP lines) and returns the lowercase hex SHA for targetRef.
func parseGitUploadPackRefs(body []byte, targetRef string) (string, error) {
	refs := make(map[string]string)

	// Try pkt-line framing first (4-hex-digit big-endian length prefix).
	data := body
	parsedPkt := false
	for len(data) >= 4 {
		lenHex := string(data[:4])
		n, err := strconv.ParseInt(lenHex, 16, 32)
		if err != nil {
			break
		}
		parsedPkt = true
		if n == 0 {
			// Flush packet "0000"
			data = data[4:]
			continue
		}
		if n < 4 || int(n) > len(data) {
			break
		}
		line := string(data[4:n])
		data = data[n:]
		line = strings.TrimRight(line, "\r\n")
		if strings.HasPrefix(line, "#") || line == "" {
			continue
		}
		// Strip NUL-delimited server capabilities on the first ref line.
		if nul := strings.IndexByte(line, 0); nul >= 0 {
			line = line[:nul]
		}
		if sha, name, ok := strings.Cut(line, " "); ok && hexSHARe.MatchString(sha) {
			refs[strings.TrimSpace(name)] = strings.ToLower(sha)
		}
	}

	if !parsedPkt {
		// Fallback for plain tab/space-separated dumb HTTP info/refs.
		for _, line := range strings.Split(string(body), "\n") {
			fields := strings.Fields(line)
			if len(fields) >= 2 && hexSHARe.MatchString(fields[0]) {
				refs[fields[1]] = strings.ToLower(fields[0])
			}
		}
	}

	if sha, ok := refs[targetRef]; ok {
		return sha, nil
	}
	return "", fmt.Errorf("ref %q not advertised", targetRef)
}

func sanitizeURL(raw string) string {
	if idx := strings.Index(raw, "@"); idx >= 0 {
		if scheme := strings.Index(raw, "://"); scheme >= 0 && scheme < idx {
			return raw[:scheme+3] + "***@" + raw[idx+1:]
		}
	}
	return raw
}

// Run executes one incremental tag refresh reconciliation cycle.
func (r *Reconciler) Run(ctx context.Context) (Result, error) {
	totalStart := time.Now()

	rev, err := r.resolveRevision(ctx)
	if err != nil {
		return Result{}, fmt.Errorf("resolve target revision: %w", err)
	}
	rev12 := strings.ToLower(rev)[:12]

	tpl, err := r.activeTemplate(ctx)
	if err != nil {
		return Result{}, err
	}
	tplName := tpl.GetMetadata().GetName()
	tplUID := tpl.GetMetadata().GetUid()
	if tplUID == "" {
		return Result{}, fmt.Errorf("active template %q has empty UID", tplName)
	}

	readyTags, staleTags, err := r.listTemplateTags(ctx, tplUID)
	if err != nil {
		return Result{}, err
	}

	now := r.nowFn()
	var (
		parentTag    string
		nextGen      = 1
		rebased      = true
		needsRebase  = r.cfg.ForceRebase
		newestTag    *ateapi.Tag
		newestGen    int
		newestRev12  string
		newestParsed bool
		originTime   = now // start of the lineage that the new tag belongs to
	)
	if len(readyTags) > 0 {
		newestTag = readyTags[0]
		newestGen, newestRev12, _, newestParsed = ParseTagName(r.cfg.TagPrefix, newestTag.GetMetadata().GetName())
		if !newestParsed {
			newestGen = 1
		}
		if newestGen >= r.cfg.MaxChainDepth {
			needsRebase = true
		}
		originTime = chainOriginTime(readyTags, r.cfg.TagPrefix)
		if r.cfg.MaxBaseAge > 0 && now.Sub(originTime) >= r.cfg.MaxBaseAge {
			needsRebase = true
		}
		// The slot stays due until a rebase that starts after it succeeds, so a run that a gate
		// skips or that fails is repeated on the next tick.
		if slot, due := r.dueRebaseSlot(originTime, now); due {
			r.logger.Info("scheduled rebase is due; rebasing from the base template",
				slog.String("tag", newestTag.GetMetadata().GetName()),
				slog.String("rebase_schedule", r.cfg.RebaseSchedule),
				slog.Time("slot", slot),
				slog.Time("lineage_origin", originTime),
			)
			needsRebase = true
		}
	}

	runtimeDrifted, tagRuntime, activeRuntime := r.detectRuntimeDrift(ctx, tplName, newestTag)
	if runtimeDrifted {
		r.logger.Info("newest ready tag sandbox runtime differs from active workers; refreshing",
			slog.String("tag", newestTag.GetMetadata().GetName()),
			slog.String("tag_runtime", tagRuntime),
			slog.String("active_runtime", activeRuntime),
		)
	}

	if !r.cfg.Force && !needsRebase && !runtimeDrifted && newestTag != nil && newestParsed && newestRev12 == rev12 {
		pruned, pruneErr := r.pruneTags(ctx, readyTags, staleTags, "")
		if pruneErr != nil {
			r.logger.Warn("tag prune failed on no-op", slog.String("error", pruneErr.Error()))
		}
		return Result{
			Skipped:      true,
			SkipReason:   "revision unchanged",
			TemplateName: tplName,
			TemplateUID:  tplUID,
			TagName:      newestTag.GetMetadata().GetName(),
			Generation:   newestGen,
			Revision:     rev,
			TotalElapsed: time.Since(totalStart),
			PrunedTags:   pruned,
		}, nil
	}

	if r.cfg.SkipWhenBusy {
		reason, err := r.checkColdQueue(ctx, newestTag, runtimeDrifted, now)
		if err != nil {
			return Result{}, err
		}
		if reason != "" {
			return Result{
				Skipped:      true,
				SkipReason:   reason,
				TemplateName: tplName,
				TemplateUID:  tplUID,
				Revision:     rev,
				TotalElapsed: time.Since(totalStart),
			}, nil
		}
	}

	if ok, reason := r.checkPreflight(ctx); !ok {
		r.logger.Warn("preflight check failed; skipping tag refresh without starting actor",
			slog.String("reason", reason),
			slog.String("template", tplName),
			slog.String("revision", rev12),
		)
		return Result{
			Skipped:      true,
			SkipReason:   reason,
			TemplateName: tplName,
			TemplateUID:  tplUID,
			Revision:     rev,
			TotalElapsed: time.Since(totalStart),
		}, nil
	}

	if newestTag != nil && !needsRebase {
		parentTag = newestTag.GetMetadata().GetName()
		nextGen = newestGen + 1
		rebased = false
	}

	newTagName, err := FormatTagNameWithOrigin(r.cfg.TagPrefix, nextGen, rev, now, originTime)
	if err != nil {
		return Result{}, err
	}
	stagingTagName, err := FormatStagingTagName(r.cfg.TagPrefix, nextGen, rev, now)
	if err != nil {
		return Result{}, err
	}

	r.logger.Info("starting incremental snapshot tag refresh",
		slog.String("template", tplName),
		slog.String("template_uid", tplUID),
		slog.String("parent_tag", parentTag),
		slog.String("target_tag", newTagName),
		slog.Int("generation", nextGen),
		slog.Bool("rebased", rebased),
		slog.String("revision", rev12),
	)

	egressPol := substrate.BuildEgressPolicy(r.cfg.Atespace, r.cfg.HTTPEgress, r.cfg.HTTPSEgress, r.cfg.TLSHosts)
	maintActor, maintUID, err := r.startMaintenanceActor(ctx, tplName, parentTag, egressPol)
	if err != nil {
		return Result{}, err
	}
	maintRef := &ateapi.ObjectRef{Atespace: r.cfg.Atespace, Name: maintActor}
	defer r.cleanupActor(ctx, "maintenance", maintActor, maintUID)

	warmStart := time.Now()
	warmCtx, warmCancel := context.WithTimeout(ctx, r.cfg.WarmTimeout)
	err = r.invokeWarm(warmCtx, maintActor, rev)
	warmCancel()
	if err != nil {
		// Never suspend or tag a failed warm; defer deletes maintActor.
		return Result{}, fmt.Errorf("warm maintenance actor %s at %s: %w", maintActor, rev12, err)
	}
	warmDur := time.Since(warmStart)
	r.logger.Info("maintenance actor warm succeeded; suspending asynchronously",
		slog.String("actor", maintActor),
		slog.Duration("warm_duration", warmDur),
	)

	suspStart := time.Now()
	suspCtx, suspCancel := context.WithTimeout(ctx, r.cfg.SuspendTimeout)
	_, err = r.control.SuspendActor(suspCtx, &ateapi.SuspendActorRequest{
		Actor: maintRef,
		Options: &ateapi.SuspendOptions{
			Mode: ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS,
		},
	})
	suspCancel()
	if err != nil {
		return Result{}, fmt.Errorf("suspend maintenance actor %s: %w", maintActor, err)
	}
	r.logger.Info("maintenance actor suspended; waiting for background durable upload",
		slog.String("actor", maintActor),
		slog.Duration("suspend_duration", time.Since(suspStart)),
	)

	// Wait for atelet's background durable upload to reach COMPLETED before calling
	// CreateTag. Calling CreateTag while the upload is still pending forces
	// ate-api-server into a synchronous atelet.PromoteSnapshot RPC subject to its
	// 5-minute server RPC deadline, whereas background uploads finish without it.
	if err := r.waitForActorDurableSnapshot(ctx, maintRef); err != nil {
		return Result{}, err
	}

	if !r.cfg.SkipVerify {
		if err := r.verifySnapshot(ctx, tplName, stagingTagName, maintRef); err != nil {
			return Result{}, err
		}
	}

	// Promotion: from here on, runners can be dispatched from newTagName.
	newTagUID, err := r.createTag(ctx, newTagName, maintRef)
	if err != nil {
		return Result{}, err
	}
	if _, err := r.waitForTagReady(ctx, newTagName); err != nil {
		r.cleanupBrokenTag(ctx, newTagName, newTagUID, maintActor)
		return Result{}, err
	}

	// Re-list ready tags so pruning includes the newly verified tag at position 0.
	updatedReady, updatedStale, err := r.listTemplateTags(ctx, tplUID)
	if err != nil {
		r.logger.Warn("list tags for pruning failed", slog.String("error", err.Error()))
	}
	var pruned []string
	if err == nil {
		pruned, err = r.pruneTags(ctx, updatedReady, updatedStale, newTagName)
		if err != nil {
			r.logger.Warn("prune old tags failed", slog.String("error", err.Error()))
		}
	}

	res := Result{
		Rebased:      rebased,
		TemplateName: tplName,
		TemplateUID:  tplUID,
		ParentTag:    parentTag,
		TagName:      newTagName,
		Generation:   nextGen,
		Revision:     rev,
		WarmDuration: warmDur,
		TotalElapsed: time.Since(totalStart),
		PrunedTags:   pruned,
	}
	r.logger.Info("incremental snapshot tag promoted",
		slog.String("tag", newTagName),
		slog.String("template", tplName),
		slog.Int("generation", nextGen),
		slog.Bool("rebased", rebased),
		slog.Duration("warm_duration", warmDur),
		slog.Duration("total_elapsed", res.TotalElapsed),
		slog.Int("pruned_tags", len(pruned)),
	)
	return res, nil
}

// createTag copies the durable snapshot of the suspended sourceActor into a new tag.
func (r *Reconciler) createTag(ctx context.Context, name string, sourceActor *ateapi.ObjectRef) (uid string, err error) {
	tagCtx, cancel := context.WithTimeout(ctx, r.cfg.SuspendTimeout)
	defer cancel()
	tag, err := r.control.CreateTag(tagCtx, &ateapi.CreateTagRequest{
		Tag: &ateapi.Tag{
			Metadata: &ateapi.ResourceMetadata{
				Atespace: r.cfg.Atespace,
				Name:     name,
			},
			Scope:       ateapi.TagScope_TAG_SCOPE_ATESPACE,
			SourceActor: sourceActor,
		},
	})
	if err != nil {
		return "", fmt.Errorf("create tag %s: %w", name, err)
	}
	return tag.GetMetadata().GetUid(), nil
}

// verifySnapshot checks that sourceActor's snapshot restores, through a staging tag that
// runners are never dispatched from. The staging tag is deleted before it returns, after
// verifyTagRestore has deleted the actors that reference it.
func (r *Reconciler) verifySnapshot(ctx context.Context, tplName, stagingTag string, sourceActor *ateapi.ObjectRef) error {
	uid, err := r.createTag(ctx, stagingTag, sourceActor)
	if status.Code(err) == codes.AlreadyExists {
		return err // another refresh owns this tag
	}
	// Also runs when CreateTag failed: a timed-out create can leave a tag behind.
	defer func() { r.cleanupBrokenTag(ctx, stagingTag, uid, sourceActor.GetName()) }()
	if err != nil {
		return err
	}
	tag, err := r.waitForTagReady(ctx, stagingTag)
	if err != nil {
		return err
	}
	if err := r.verifyTagRestore(ctx, tplName, stagingTag, tag.GetStatus().GetSnapshot().GetSandboxRuntime()); err != nil {
		return fmt.Errorf("verify restored tag %s: %w", stagingTag, err)
	}
	return nil
}

func (r *Reconciler) activeTemplate(ctx context.Context) (*ateapi.ActorTemplate, error) {
	var all []*ateapi.ActorTemplate
	var pageToken string
	for {
		resp, err := r.control.ListActorTemplates(ctx, &ateapi.ListActorTemplatesRequest{
			Atespace: r.cfg.Atespace,
			Options:  &ateapi.ListOptions{PageSize: 200, PageToken: pageToken},
		})
		if err != nil {
			return nil, fmt.Errorf("list actor templates in %s: %w", r.cfg.Atespace, err)
		}
		all = append(all, resp.GetActorTemplates()...)
		pageToken = resp.GetNextPageToken()
		if pageToken == "" {
			break
		}
	}
	var best *ateapi.ActorTemplate
	var bestTime time.Time
	for _, tpl := range all {
		meta := tpl.GetMetadata()
		if !strings.HasPrefix(meta.GetName(), r.cfg.TemplatePrefix) {
			continue
		}
		if meta.GetDeleteTime() != nil {
			continue
		}
		gs := tpl.GetStatus().GetGoldenSnapshotStatus()
		if gs.GetErrorMessage() != "" || gs.GetGoldenTag().GetName() == "" {
			continue
		}
		created := meta.GetCreateTime().AsTime()
		if best == nil || created.After(bestTime) {
			best = tpl
			bestTime = created
		}
	}
	if best == nil {
		return nil, fmt.Errorf("no ready golden-snapshot ActorTemplate matching prefix %q in atespace %q", r.cfg.TemplatePrefix, r.cfg.Atespace)
	}
	return best, nil
}

// listTemplateTags returns the COMPLETED public tags of the template, newest first, and the
// stale tags to delete: public tags stuck before COMPLETED, and staging tags in any state that
// a crashed refresh of this template left behind. Tags of other templates are never returned,
// because they can belong to another release in the atespace.
func (r *Reconciler) listTemplateTags(ctx context.Context, tplUID string) (ready []*ateapi.Tag, stale []*ateapi.Tag, err error) {
	var all []*ateapi.Tag
	var pageToken string
	for {
		resp, err := r.control.ListTags(ctx, &ateapi.ListTagsRequest{
			Atespace: r.cfg.Atespace,
			Options:  &ateapi.ListOptions{PageSize: 200, PageToken: pageToken},
		})
		if err != nil {
			return nil, nil, fmt.Errorf("list tags in %s: %w", r.cfg.Atespace, err)
		}
		all = append(all, resp.GetTags()...)
		pageToken = resp.GetNextPageToken()
		if pageToken == "" {
			break
		}
	}
	now := r.nowFn()
	isStale := func(meta *ateapi.ResourceMetadata) bool {
		created := meta.GetCreateTime()
		return created != nil && now.Sub(created.AsTime()) >= r.cfg.StalePendingAge
	}
	stagingPrefix := StagingTagPrefix(r.cfg.TagPrefix)
	for _, tag := range all {
		meta := tag.GetMetadata()
		if meta.GetDeleteTime() != nil {
			continue
		}
		st := tag.GetStatus()
		if st.GetActorTemplateUid() != tplUID {
			continue
		}
		if substrate.IsStagingTag(meta.GetName()) {
			// Parse the full name: another release's staging prefix can start with this one.
			if _, _, _, own := ParseTagName(stagingPrefix, meta.GetName()); own && isStale(meta) {
				stale = append(stale, tag)
			}
			continue
		}
		if !strings.HasPrefix(meta.GetName(), r.cfg.TagPrefix) {
			continue
		}
		state := st.GetSnapshot().GetDurableSnapshot().GetState()
		switch state {
		case ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED:
			ready = append(ready, tag)
		case ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING, ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_UNSPECIFIED:
			if isStale(meta) {
				stale = append(stale, tag)
			}
		}
	}
	sort.Slice(ready, func(i, j int) bool {
		ti := ready[i].GetMetadata().GetCreateTime().AsTime()
		tj := ready[j].GetMetadata().GetCreateTime().AsTime()
		if ti.Equal(tj) {
			return ready[i].GetMetadata().GetName() > ready[j].GetMetadata().GetName()
		}
		return ti.After(tj)
	})
	return ready, stale, nil
}

// dueRebaseSlot returns the last slot of the rebase schedule, and whether the lineage that started
// at origin is older than it.
func (r *Reconciler) dueRebaseSlot(origin, now time.Time) (time.Time, bool) {
	if r.rebaseCron == nil {
		return time.Time{}, false
	}
	slot, ok := r.rebaseCron.Prev(now.In(r.rebaseLoc))
	return slot, ok && origin.Before(slot)
}

// chainOriginTime returns when the current incremental lineage started. Tag names normally tell
// it. For a tag without an origin in its name, it is estimated from the oldest surviving tag of
// the lineage.
func chainOriginTime(readyDesc []*ateapi.Tag, prefix string) time.Time {
	if len(readyDesc) == 0 {
		return time.Time{}
	}
	origin := readyDesc[0].GetMetadata().GetCreateTime().AsTime()
	prevGen := math.MaxInt
	for _, tag := range readyDesc {
		gen, _, _, originTS, parsed := ParseTagNameWithOrigin(prefix, tag.GetMetadata().GetName())
		if !parsed || gen >= prevGen {
			break
		}
		if originTS > 0 {
			return time.Unix(originTS, 0).UTC()
		}
		origin = tag.GetMetadata().GetCreateTime().AsTime()
		prevGen = gen
	}
	return origin
}

// warmEnv returns the variables of POST /warm: ExtraEnv, and REPO_URL from GitURL unless ExtraEnv
// sets it.
func (r *Reconciler) warmEnv() map[string]string {
	env := make(map[string]string, len(r.cfg.ExtraEnv)+1)
	maps.Copy(env, r.cfg.ExtraEnv)
	if _, ok := env["REPO_URL"]; !ok && r.cfg.GitURL != "" {
		if clean := withoutUserinfo(r.cfg.GitURL); clean != "" {
			env["REPO_URL"] = clean
		}
	}
	return env
}

// GitEgressHosts returns the hostname that the maintenance actor needs to fetch gitURL, or nil if
// gitURL is not an https URL with a DNS name on port 443. TLS egress rules apply to port 443 only.
func GitEgressHosts(gitURL string) []string {
	u, err := url.Parse(strings.TrimSpace(gitURL))
	if err != nil || !strings.EqualFold(u.Scheme, "https") || (u.Port() != "" && u.Port() != "443") {
		return nil
	}
	host := strings.ToLower(u.Hostname())
	if net.ParseIP(host) != nil || !substrate.IsDNSHostname(host) {
		return nil
	}
	return []string{host}
}

// withoutUserinfo removes credentials from a URL, because every fork of the snapshot can read
// what the maintenance actor receives. It fails closed (returns empty) on malformed URLs or
// schemeless user@host specs so credentials can never leak into snapshots.
func withoutUserinfo(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return ""
	}
	if u.Host == "" && strings.Contains(trimmed, "@") {
		return ""
	}
	if u.User == nil {
		return trimmed
	}
	u.User = nil
	return u.String()
}

func (r *Reconciler) invokeWarm(ctx context.Context, actorName, rev string) error {
	payload, err := json.Marshal(struct {
		Revision string            `json:"revision"`
		Env      map[string]string `json:"env,omitempty"`
	}{
		Revision: rev,
		Env:      r.warmEnv(),
	})
	if err != nil {
		return err
	}

	target := r.cfg.Atespace + "/" + actorName
	endpoint := r.routerBaseURL + "/warm"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set(targetActorHeader, target)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "ate-ci-runner")

	resp, err := r.checkHTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("POST /warm: %w", err)
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
	resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		return nil
	}
	if resp.StatusCode != http.StatusAccepted {
		return fmt.Errorf("POST /warm returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	// Async warm accepted: poll GET /warm/status so every router request stays well
	// below Agent Substrate's 60s atenet-router request timeout.
	statusEndpoint := r.routerBaseURL + "/warm/status"
	consecutiveErrors := 0
	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for /warm/status: %w", ctx.Err())
		case <-time.After(r.cfg.PollInterval):
		}

		sreq, err := http.NewRequestWithContext(ctx, http.MethodGet, statusEndpoint, nil)
		if err != nil {
			return err
		}
		sreq.Header.Set(targetActorHeader, target)
		sreq.Header.Set("User-Agent", "ate-ci-runner")

		sresp, err := r.checkHTTPClient.Do(sreq)
		if err != nil {
			consecutiveErrors++
			if consecutiveErrors >= 5 {
				return fmt.Errorf("GET /warm/status failed %d times: %w", consecutiveErrors, err)
			}
			continue
		}
		sbody, _ := io.ReadAll(io.LimitReader(sresp.Body, 8192))
		sresp.Body.Close()
		if sresp.StatusCode != http.StatusOK {
			consecutiveErrors++
			if consecutiveErrors >= 5 {
				return fmt.Errorf("GET /warm/status returned HTTP %d: %s", sresp.StatusCode, strings.TrimSpace(string(sbody)))
			}
			continue
		}
		consecutiveErrors = 0

		var st struct {
			Status     string `json:"status"`
			Error      string `json:"error"`
			StderrTail string `json:"stderr_tail"`
		}
		if err := json.Unmarshal(sbody, &st); err != nil {
			return fmt.Errorf("parse /warm/status JSON: %w", err)
		}
		switch st.Status {
		case "succeeded":
			return nil
		case "failed":
			if st.StderrTail != "" {
				return fmt.Errorf("warm failed: %s (stderr: %s)", st.Error, st.StderrTail)
			}
			return fmt.Errorf("warm failed: %s", st.Error)
		case "running":
			continue
		default:
			return fmt.Errorf("unexpected /warm/status %q: %s", st.Status, strings.TrimSpace(string(sbody)))
		}
	}
}

func (r *Reconciler) waitForActorDurableSnapshot(ctx context.Context, actorRef *ateapi.ObjectRef) error {
	start := time.Now()
	deadline := start.Add(r.cfg.SuspendTimeout)
	for {
		pollCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		actor, err := r.control.GetActor(pollCtx, &ateapi.GetActorRequest{Actor: actorRef})
		cancel()
		if err != nil {
			if status.Code(err) == codes.Unimplemented {
				return nil
			}
			return fmt.Errorf("get actor %s while waiting for durable snapshot: %w", actorRef.GetName(), err)
		}
		st := actor.GetStatus()
		snaps := st.GetSnapshots()
		targetGen := st.GetLastAssignedGeneration()
		if len(snaps) == 0 && targetGen == 0 {
			return nil
		}
		var target *ateapi.Snapshot
		for _, s := range snaps {
			if targetGen > 0 && s.GetGeneration() == targetGen {
				target = s
				break
			}
			if target == nil || s.GetGeneration() > target.GetGeneration() {
				target = s
			}
		}
		if target != nil && target.GetDurableSnapshot().GetState() == ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED {
			r.logger.Info("maintenance actor durable snapshot completed",
				slog.String("actor", actorRef.GetName()),
				slog.Int("generation", int(target.GetGeneration())),
				slog.Duration("upload_wait", time.Since(start)),
			)
			return nil
		}
		if time.Now().After(deadline) {
			state := ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_UNSPECIFIED
			if target != nil {
				state = target.GetDurableSnapshot().GetState()
			}
			return fmt.Errorf("timed out after %s waiting for actor %s durable snapshot (gen %d, state %s)", r.cfg.SuspendTimeout, actorRef.GetName(), targetGen, state)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(r.cfg.PollInterval):
		}
	}
}

// waitForTagReady polls until the durable snapshot of tagName is COMPLETED and returns the tag.
func (r *Reconciler) waitForTagReady(ctx context.Context, tagName string) (*ateapi.Tag, error) {
	deadline := time.Now().Add(r.cfg.TagWait)
	ref := &ateapi.ObjectRef{Atespace: r.cfg.Atespace, Name: tagName}
	for {
		tag, err := r.control.GetTag(ctx, &ateapi.GetTagRequest{Tag: ref})
		if err != nil {
			return nil, fmt.Errorf("get tag %s: %w", tagName, err)
		}
		if tag.GetStatus().GetSnapshot().GetDurableSnapshot().GetState() == ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED {
			return tag, nil
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("timed out after %s waiting for tag %s to reach COMPLETED", r.cfg.TagWait, tagName)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(r.cfg.PollInterval):
		}
	}
}

func (r *Reconciler) startMaintenanceActor(
	ctx context.Context,
	tplName, parentTag string,
	egressPol *ateapi.EgressPolicy,
) (string, string, error) {
	retryDelay := r.restoreRetryDelay()
	for attempt := 1; attempt <= maxRestoreAttempts; attempt++ {
		maintActor := r.cfg.MaintActorPrefix + strings.ReplaceAll(uuid.NewString()[:8], "-", "")
		maintRef := &ateapi.ObjectRef{Atespace: r.cfg.Atespace, Name: maintActor}

		actorSpec := &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: r.cfg.Atespace, Name: maintActor},
			ActorTemplate: &ateapi.ObjectRef{Atespace: r.cfg.Atespace, Name: tplName},
		}
		if parentTag != "" {
			actorSpec.SourceTag = &ateapi.ObjectRef{Atespace: r.cfg.Atespace, Name: parentTag}
		}

		created, err := r.control.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: actorSpec})
		if err != nil {
			return "", "", fmt.Errorf("create maintenance actor %s: %w", maintActor, err)
		}
		maintUID := created.GetMetadata().GetUid()

		if _, err := r.control.CreateActorEgressPolicy(ctx, &ateapi.CreateActorEgressPolicyRequest{
			Actor:        maintRef,
			EgressPolicy: egressPol,
		}); err != nil {
			r.cleanupActor(ctx, "maintenance", maintActor, maintUID)
			return "", "", fmt.Errorf("create maintenance egress policy for %s: %w", maintActor, err)
		}

		err = r.resumeActorWithRetry(ctx, maintRef)
		if err == nil {
			r.logger.Info("maintenance actor resumed",
				slog.String("actor", maintActor),
				slog.Int("attempt", attempt),
			)
			return maintActor, maintUID, nil
		}

		r.cleanupActor(ctx, "maintenance", maintActor, maintUID)
		if attempt < maxRestoreAttempts && isTransientRestoreTimeout(ctx, err) {
			r.logger.Warn("maintenance actor restore timed out; retrying with a fresh actor",
				slog.String("actor", maintActor),
				slog.Int("attempt", attempt),
				slog.Int("max_attempts", maxRestoreAttempts),
				slog.String("error", err.Error()),
			)
			select {
			case <-ctx.Done():
				return "", "", fmt.Errorf("resume maintenance actor %s: %w", maintActor, ctx.Err())
			case <-time.After(retryDelay):
			}
			continue
		}
		return "", "", fmt.Errorf("resume maintenance actor %s: %w", maintActor, err)
	}
	return "", "", errors.New("resume maintenance actor: exhausted attempts")
}

func (r *Reconciler) verifyTagRestore(ctx context.Context, tplName, tagName string, tagRuntime *ateapi.ActorSandboxRuntime) error {
	retryDelay := r.restoreRetryDelay()
	for attempt := 1; attempt <= maxRestoreAttempts; attempt++ {
		err, retryable := r.verifyTagRestoreOnce(ctx, tplName, tagName, tagRuntime)
		if err == nil {
			return nil
		}
		if attempt < maxRestoreAttempts && retryable {
			r.logger.Warn("verify actor restore timed out; retrying with a fresh actor before discarding tag",
				slog.String("tag", tagName),
				slog.Int("attempt", attempt),
				slog.Int("max_attempts", maxRestoreAttempts),
				slog.String("error", err.Error()),
			)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(retryDelay):
			}
			continue
		}
		return err
	}
	return errors.New("verify tag restore: exhausted attempts")
}

func (r *Reconciler) verifyTagRestoreOnce(ctx context.Context, tplName, tagName string, tagRuntime *ateapi.ActorSandboxRuntime) (error, bool) {
	verifyActor := r.cfg.MaintActorPrefix + "v-" + strings.ReplaceAll(uuid.NewString()[:8], "-", "")
	verifyRef := &ateapi.ObjectRef{Atespace: r.cfg.Atespace, Name: verifyActor}

	created, err := r.control.CreateActor(ctx, &ateapi.CreateActorRequest{
		Actor: &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: r.cfg.Atespace, Name: verifyActor},
			ActorTemplate: &ateapi.ObjectRef{Atespace: r.cfg.Atespace, Name: tplName},
			SourceTag:     &ateapi.ObjectRef{Atespace: r.cfg.Atespace, Name: tagName},
		},
	})
	if err != nil {
		// The create can have succeeded on the server, for example after a client timeout. The
		// random name belongs to this call, so delete by name: a leftover actor would keep the
		// staging tag referenced.
		if code := status.Code(err); code != codes.AlreadyExists && code != codes.InvalidArgument {
			r.cleanupActor(ctx, "verify", verifyActor, "")
		}
		return fmt.Errorf("create verify actor %s: %w", verifyActor, err), false
	}
	verifyUID := created.GetMetadata().GetUid()
	defer r.cleanupActor(ctx, "verify", verifyActor, verifyUID)

	if err := r.resumeActorWithRetry(ctx, verifyRef); err != nil {
		return fmt.Errorf("resume verify actor %s: %w", verifyActor, err), isTransientRestoreTimeout(ctx, err)
	}
	if err := r.checkRestoredRuntime(ctx, verifyRef, tagRuntime); err != nil {
		return err, false
	}

	target := r.cfg.Atespace + "/" + verifyActor
	endpoint := r.routerBaseURL + "/healthz"
	var lastErr error
	for attempt := range 5 {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err(), false
			case <-time.After(time.Duration(attempt) * 250 * time.Millisecond):
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return err, false
		}
		req.Header.Set(targetActorHeader, target)
		req.Header.Set("User-Agent", "ate-ci-runner")

		resp, err := r.checkHTTPClient.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			lastErr = fmt.Errorf("GET /healthz HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
			continue
		}
		var parsed struct {
			OK            bool `json:"ok"`
			RunnerStarted bool `json:"runner_started"`
			ExecUsed      bool `json:"exec_used"`
		}
		if err := json.Unmarshal(body, &parsed); err != nil {
			return fmt.Errorf("parse verify /healthz JSON: %w", err), false
		}
		if !parsed.OK {
			return fmt.Errorf("verify /healthz returned ok=false: %s", strings.TrimSpace(string(body))), false
		}
		if parsed.RunnerStarted {
			return errors.New("verify /healthz reported runner_started=true (tainted snapshot)"), false
		}
		if parsed.ExecUsed {
			return errors.New("verify /healthz reported exec_used=true (tainted snapshot)"), false
		}
		return nil, false
	}
	if lastErr == nil {
		lastErr = errors.New("verify /healthz failed")
	}
	return lastErr, false
}

func (r *Reconciler) pruneTags(ctx context.Context, readyDesc []*ateapi.Tag, staleTags []*ateapi.Tag, protectTag string) ([]string, error) {
	inUse, err := r.referencedTagNames(ctx)
	if err != nil {
		return nil, fmt.Errorf("list actors before tag pruning: %w", err)
	}
	var candidates []*ateapi.Tag
	if len(readyDesc) > r.cfg.KeepTags {
		candidates = append(candidates, readyDesc[r.cfg.KeepTags:]...)
	}
	candidates = append(candidates, staleTags...)

	var pruned []string
	for _, tag := range candidates {
		name := tag.GetMetadata().GetName()
		if name == "" || name == protectTag {
			continue
		}
		if inUse[name] {
			r.logger.Info("skipping prune for tag still referenced by an actor", slog.String("tag", name))
			continue
		}
		req := &ateapi.DeleteTagRequest{
			Tag: &ateapi.ObjectRef{Atespace: r.cfg.Atespace, Name: name},
		}
		if uid := tag.GetMetadata().GetUid(); uid != "" {
			req.Options = &ateapi.DeleteOptions{Uid: uid}
		}
		if _, err := r.control.DeleteTag(ctx, req); err != nil && status.Code(err) != codes.NotFound {
			r.logger.Warn("delete old tag failed", slog.String("tag", name), slog.String("error", err.Error()))
			continue
		}
		pruned = append(pruned, name)
	}
	return pruned, nil
}

func (r *Reconciler) referencedTagNames(ctx context.Context) (map[string]bool, error) {
	actors, err := r.listActors(ctx)
	if err != nil {
		return nil, err
	}
	refs := make(map[string]bool)
	for _, actor := range actors {
		if actor.GetMetadata().GetDeleteTime() != nil {
			continue
		}
		if tagName := actor.GetSourceTag().GetName(); tagName != "" {
			refs[tagName] = true
		}
	}
	return refs, nil
}

func (r *Reconciler) listActors(ctx context.Context) ([]*ateapi.Actor, error) {
	var all []*ateapi.Actor
	var pageToken string
	for {
		resp, err := r.control.ListActors(ctx, &ateapi.ListActorsRequest{
			Atespace: r.cfg.Atespace,
			Options:  &ateapi.ListOptions{PageSize: 200, PageToken: pageToken},
		})
		if err != nil {
			return nil, err
		}
		all = append(all, resp.GetActors()...)
		pageToken = resp.GetNextPageToken()
		if pageToken == "" {
			return all, nil
		}
	}
}

// cleanupBrokenTag deletes a tag that this refresh created from sourceActor. An empty uid means
// that CreateTag failed and its outcome is unknown. The tag is then deleted only if it exists and
// has sourceActor as its source, because another refresh can own the same name.
func (r *Reconciler) cleanupBrokenTag(ctx context.Context, name, uid, sourceActor string) {
	delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	ref := &ateapi.ObjectRef{Atespace: r.cfg.Atespace, Name: name}
	if uid == "" {
		tag, err := r.control.GetTag(delCtx, &ateapi.GetTagRequest{Tag: ref})
		if status.Code(err) == codes.NotFound {
			return
		}
		if err != nil {
			r.logger.Warn("cleanup broken tag skipped; owner unknown", slog.String("tag", name), slog.String("error", err.Error()))
			return
		}
		if owner := tag.GetSourceActor().GetName(); owner != sourceActor {
			r.logger.Warn("cleanup broken tag skipped; tag has another source actor",
				slog.String("tag", name),
				slog.String("source_actor", owner),
			)
			return
		}
		uid = tag.GetMetadata().GetUid()
	}
	req := &ateapi.DeleteTagRequest{Tag: ref}
	if uid != "" {
		req.Options = &ateapi.DeleteOptions{Uid: uid}
	}
	if _, err := r.control.DeleteTag(delCtx, req); err != nil && status.Code(err) != codes.NotFound {
		r.logger.Warn("cleanup broken tag failed", slog.String("tag", name), slog.String("error", err.Error()))
	}
}

func (r *Reconciler) resumeActorWithRetry(ctx context.Context, actorRef *ateapi.ObjectRef) error {
	deadline := time.Now().Add(r.cfg.ScheduleTimeout)
	retryInterval := r.cfg.PollInterval
	if retryInterval <= 0 || retryInterval > 2*time.Second {
		retryInterval = 2 * time.Second
	}
	loggedWait := false
	for {
		_, err := r.control.ResumeActor(ctx, &ateapi.ResumeActorRequest{Actor: actorRef})
		if err == nil {
			return nil
		}
		code := status.Code(err)
		if code != codes.ResourceExhausted && code != codes.Unavailable {
			return err
		}
		if time.Now().After(deadline) {
			return err
		}
		if !loggedWait {
			r.logger.Info("worker pool momentarily full; waiting for capacity before resuming actor",
				slog.String("actor", actorRef.GetName()),
				slog.String("code", code.String()),
				slog.Duration("schedule_timeout", r.cfg.ScheduleTimeout),
			)
			loggedWait = true
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(retryInterval):
		}
	}
}

func (r *Reconciler) restoreRetryDelay() time.Duration {
	delay := r.cfg.PollInterval
	if delay <= 0 || delay > 2*time.Second {
		return 2 * time.Second
	}
	return delay
}

func (r *Reconciler) cleanupActor(ctx context.Context, role, name, uid string) {
	delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	if err := r.deleteActor(delCtx, name, uid); err != nil {
		r.logger.Warn("delete "+role+" actor failed",
			slog.String("actor", name),
			slog.String("error", err.Error()),
		)
	}
}

// isTransientRestoreTimeout reports whether err is a transient server-side
// restore timeout or contention abort (such as ate-api-server's 5m
// CallAteletRestore deadline on a cold node) while parentCtx is still live.
func isTransientRestoreTimeout(parentCtx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if parentCtx != nil && parentCtx.Err() != nil {
		return false
	}
	type grpcStatus interface {
		GRPCStatus() *status.Status
	}
	var gs grpcStatus
	if errors.As(err, &gs) {
		st := gs.GRPCStatus()
		switch st.Code() {
		case codes.DeadlineExceeded, codes.Aborted:
			return true
		case codes.Internal, codes.Unknown:
			return strings.Contains(strings.ToLower(st.Message()), "context deadline exceeded")
		default:
			return false
		}
	}
	return errors.Is(err, context.DeadlineExceeded)
}

func (r *Reconciler) deleteActor(ctx context.Context, name, uid string) error {
	req := &ateapi.DeleteActorRequest{
		Actor: &ateapi.ObjectRef{Atespace: r.cfg.Atespace, Name: name},
	}
	if uid != "" {
		req.Options = &ateapi.DeleteOptions{Uid: uid}
	}
	_, err := r.control.DeleteActor(ctx, req)
	if err != nil && status.Code(err) != codes.NotFound {
		return err
	}
	return nil
}
