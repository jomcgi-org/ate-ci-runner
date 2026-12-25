// Package github implements provider.Provider using GitHub Actions Runner Scale Sets
// (github.com/actions/scaleset).
package github

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/actions/scaleset"
	"github.com/actions/scaleset/listener"
	"github.com/google/uuid"

	"github.com/jomcgi-org/ate-ci-runner/pkg/provider"
)

// DefaultRunnerBinary is the default path to the GitHub Actions Runner.Listener inside a seed image.
const DefaultRunnerBinary = "/opt/actions-runner/bin/Runner.Listener"

// DefaultEgressHosts lists the minimal TLS SNI hostnames a GitHub Actions ephemeral runner
// needs to connect to the Actions service, check out refs, and upload logs/artifacts.
var DefaultEgressHosts = []string{
	"github.com",
	"api.github.com",
	"*.actions.githubusercontent.com",
	"*.blob.core.windows.net",
	"objects.githubusercontent.com",
	"codeload.github.com",
	"release-assets.githubusercontent.com",
	"raw.githubusercontent.com",
}

// Config configures the GitHub Actions Runner Scale Set provider.
type Config struct {
	RegistrationURL string
	ScaleSetName    string
	RunnerGroup     string
	Labels          []string
	SecretDir       string
	RunnerBinary    string
	RunnerWorkDir   string
	Version         string
}

// SanitizeURL returns rawURL with any userinfo, query parameters, and fragment removed
// so logs and diagnostics never leak embedded credentials.
func SanitizeURL(rawURL string) string {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "(invalid URL)"
	}
	clean := *u
	clean.User = nil
	clean.RawQuery = ""
	clean.Fragment = ""
	return clean.String()
}

// Validate checks static GitHub provider configuration.
func (c Config) Validate() error {
	u, err := url.Parse(c.RegistrationURL)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.Path == "" || u.Path == "/" {
		return fmt.Errorf("invalid github registration URL %q", SanitizeURL(c.RegistrationURL))
	}
	if u.User != nil {
		return fmt.Errorf("github registration URL %q must not embed credentials", SanitizeURL(c.RegistrationURL))
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("github registration URL %q must not include query parameters or fragments", SanitizeURL(c.RegistrationURL))
	}
	if strings.TrimSpace(c.ScaleSetName) == "" {
		return errors.New("github scale set name is required")
	}
	if strings.TrimSpace(c.SecretDir) == "" {
		return errors.New("github secret dir is required")
	}
	return nil
}

// EgressHosts returns DefaultEgressHosts plus the GitHub Enterprise Server or data residency
// hostname of RegistrationURL, so runners can reach the server that they register with.
func (c Config) EgressHosts() []string {
	hosts := slices.Clone(DefaultEgressHosts)
	u, err := url.Parse(strings.TrimSpace(c.RegistrationURL))
	if err != nil {
		return hosts
	}
	if host := strings.ToLower(u.Hostname()); host != "" && !slices.Contains(hosts, host) {
		hosts = append(hosts, host)
	}
	return hosts
}

// IsOrgRegistrationURL reports whether rawURL registers runners for a whole organization
// (https://github.com/my-org) and not for one repository (https://github.com/my-org/my-repo).
func IsOrgRegistrationURL(rawURL string) bool {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || u.Hostname() == "" {
		return false
	}
	segments := strings.FieldsFunc(u.Path, func(r rune) bool { return r == '/' })
	return len(segments) == 1
}

// UsesOrgDefaultRunnerGroup reports whether the scale set is in the default runner group of
// an organization, which every repository permitted by that group can target.
func (c Config) UsesOrgDefaultRunnerGroup() bool {
	group := strings.TrimSpace(c.RunnerGroup)
	return IsOrgRegistrationURL(c.RegistrationURL) &&
		(group == "" || strings.EqualFold(group, scaleset.DefaultRunnerGroup))
}

// EffectiveLabels returns scaleset.Label entries, defaulting to ScaleSetName.
func (c Config) EffectiveLabels() []scaleset.Label {
	raw := c.Labels
	if len(raw) == 0 {
		raw = []string{c.ScaleSetName}
	}
	out := make([]scaleset.Label, 0, len(raw))
	for _, name := range raw {
		if trimmed := strings.TrimSpace(name); trimmed != "" {
			out = append(out, scaleset.Label{Name: trimmed})
		}
	}
	return out
}

// Credentials holds either GitHub App credentials or a PAT loaded from a secret directory.
type Credentials struct {
	App   *scaleset.GitHubAppAuth
	Token string
}

// LoadCredentials reads GitHub App fields (client-id/app-id, installation-id, private-key)
// or a PAT (token/pat/github-token) from a mounted Kubernetes Secret directory.
func LoadCredentials(dir string) (Credentials, error) {
	if strings.TrimSpace(dir) == "" {
		return Credentials{}, errors.New("github secret dir is required")
	}
	readField := func(names ...string) (string, error) {
		for _, name := range names {
			path := filepath.Join(dir, name)
			b, err := os.ReadFile(path)
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					continue
				}
				return "", fmt.Errorf("read %s: %w", path, err)
			}
			if v := strings.TrimSpace(string(b)); v != "" {
				return v, nil
			}
		}
		return "", nil
	}

	clientID, err := readField("client-id", "client_id", "app-id", "app_id")
	if err != nil {
		return Credentials{}, err
	}
	installStr, err := readField("installation-id", "installation_id")
	if err != nil {
		return Credentials{}, err
	}
	privateKey, err := readField("private-key", "private_key")
	if err != nil {
		return Credentials{}, err
	}

	if clientID != "" || installStr != "" || privateKey != "" {
		if clientID == "" || installStr == "" || privateKey == "" {
			return Credentials{}, errors.New("incomplete GitHub App secret: require client-id (or app-id), installation-id, and private-key")
		}
		installID, err := strconv.ParseInt(installStr, 10, 64)
		if err != nil || installID <= 0 {
			return Credentials{}, fmt.Errorf("invalid installation-id %q", installStr)
		}
		auth := &scaleset.GitHubAppAuth{
			ClientID:       clientID,
			InstallationID: installID,
			PrivateKey:     privateKey,
		}
		if err := auth.Validate(); err != nil {
			return Credentials{}, fmt.Errorf("invalid GitHub App auth: %w", err)
		}
		return Credentials{App: auth}, nil
	}

	token, err := readField("token", "pat", "github-token")
	if err != nil {
		return Credentials{}, err
	}
	if token != "" {
		return Credentials{Token: token}, nil
	}
	return Credentials{}, fmt.Errorf("no GitHub App or token credentials found in %s", dir)
}

// ClientSubset is the subset of scaleset.Client used by Provider.
type ClientSubset interface {
	GetRunnerGroupByName(ctx context.Context, runnerGroup string) (*scaleset.RunnerGroup, error)
	GetRunnerScaleSet(ctx context.Context, runnerGroupID int, name string) (*scaleset.RunnerScaleSet, error)
	CreateRunnerScaleSet(ctx context.Context, runnerScaleSet *scaleset.RunnerScaleSet) (*scaleset.RunnerScaleSet, error)
	UpdateRunnerScaleSet(ctx context.Context, runnerScaleSetID int, runnerScaleSet *scaleset.RunnerScaleSet) (*scaleset.RunnerScaleSet, error)
	DeleteRunnerScaleSet(ctx context.Context, runnerScaleSetID int) error
	GenerateJitRunnerConfig(ctx context.Context, jitRunnerSetting *scaleset.RunnerScaleSetJitRunnerSetting, scaleSetID int) (*scaleset.RunnerScaleSetJitRunnerConfig, error)
	MessageSessionClient(ctx context.Context, runnerScaleSetID int, owner string, options ...scaleset.HTTPOption) (*scaleset.MessageSessionClient, error)
	SetSystemInfo(info scaleset.SystemInfo)
}

// Provider implements provider.Provider for GitHub Actions Runner Scale Sets.
type Provider struct {
	cfg        Config
	client     ClientSubset
	scaleSetID int
	logger     *slog.Logger
	onReady    func(bool)
}

// New constructs a GitHub Actions Runner Scale Set provider.
func New(cfg Config, logger *slog.Logger, onReady func(bool)) (*Provider, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.RunnerGroup == "" {
		cfg.RunnerGroup = scaleset.DefaultRunnerGroup
	}
	if cfg.RunnerBinary == "" {
		cfg.RunnerBinary = DefaultRunnerBinary
	}
	if cfg.RunnerWorkDir == "" {
		cfg.RunnerWorkDir = "/tmp/runner-work"
	}
	if cfg.Version == "" {
		cfg.Version = "dev"
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	creds, err := LoadCredentials(cfg.SecretDir)
	if err != nil {
		return nil, err
	}
	client, err := newScalesetClient(cfg, creds)
	if err != nil {
		return nil, err
	}
	return &Provider{
		cfg:     cfg,
		client:  client,
		logger:  logger,
		onReady: onReady,
	}, nil
}

func newScalesetClient(cfg Config, creds Credentials) (*scaleset.Client, error) {
	sys := scaleset.SystemInfo{
		System:    "ate-ci-runner",
		Subsystem: "substrate-golden-snapshot",
		CommitSHA: cfg.Version,
		Version:   cfg.Version,
	}
	if creds.App != nil {
		return scaleset.NewClientWithGitHubApp(scaleset.ClientWithGitHubAppConfig{
			GitHubConfigURL: cfg.RegistrationURL,
			GitHubAppAuth:   *creds.App,
			SystemInfo:      sys,
		})
	}
	if creds.Token != "" {
		return scaleset.NewClientWithPersonalAccessToken(scaleset.NewClientWithPersonalAccessTokenConfig{
			GitHubConfigURL:     cfg.RegistrationURL,
			PersonalAccessToken: creds.Token,
			SystemInfo:          sys,
		})
	}
	return nil, errors.New("empty GitHub credentials")
}

// Name returns "github".
func (p *Provider) Name() string { return "github" }

// DefaultEgressHosts returns the TLS hostnames that a runner of this scale set needs.
func (p *Provider) DefaultEgressHosts() []string { return p.cfg.EgressHosts() }

// FindScaleSet looks up the configured runner group and scale set without changing them.
// The scale set is nil if it does not exist.
func (p *Provider) FindScaleSet(ctx context.Context) (runnerGroupID int, found *scaleset.RunnerScaleSet, err error) {
	runnerGroupID = 1
	if p.cfg.RunnerGroup != "" && p.cfg.RunnerGroup != scaleset.DefaultRunnerGroup {
		group, err := p.client.GetRunnerGroupByName(ctx, p.cfg.RunnerGroup)
		if err != nil {
			return 0, nil, fmt.Errorf("get runner group %q: %w", p.cfg.RunnerGroup, err)
		}
		runnerGroupID = group.ID
	}
	found, err = p.client.GetRunnerScaleSet(ctx, runnerGroupID, p.cfg.ScaleSetName)
	if err != nil {
		return 0, nil, fmt.Errorf("get runner scale set %q: %w", p.cfg.ScaleSetName, err)
	}
	return runnerGroupID, found, nil
}

// LabelsMatch reports whether existing has the configured labels. Order, case, and
// duplicates do not matter, because GitHub matches runs-on labels case-insensitively.
func (c Config) LabelsMatch(existing *scaleset.RunnerScaleSet) bool {
	return slices.Equal(normalizedLabels(existing.Labels), normalizedLabels(c.EffectiveLabels()))
}

func normalizedLabels(labels []scaleset.Label) []string {
	names := make([]string, 0, len(labels))
	for _, l := range labels {
		if name := strings.ToLower(strings.TrimSpace(l.Name)); name != "" {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// EnsureScaleSet resolves or creates the configured GitHub Actions Runner Scale Set, and
// updates the labels of an existing one if they differ from the configuration.
func (p *Provider) EnsureScaleSet(ctx context.Context) (int, error) {
	runnerGroupID, existing, err := p.FindScaleSet(ctx)
	if err != nil {
		return 0, err
	}
	if existing != nil {
		p.logger.Info("reusing existing runner scale set", slog.String("name", existing.Name), slog.Int("id", existing.ID))
		if !p.cfg.LabelsMatch(existing) {
			want := p.cfg.EffectiveLabels()
			if _, err := p.client.UpdateRunnerScaleSet(ctx, existing.ID, &scaleset.RunnerScaleSet{
				Name:          existing.Name,
				RunnerGroupID: runnerGroupID,
				Labels:        want,
				RunnerSetting: existing.RunnerSetting,
			}); err != nil {
				return 0, fmt.Errorf("update labels of runner scale set %q: %w", p.cfg.ScaleSetName, err)
			}
			p.logger.Info("reconciled runner scale set labels",
				slog.String("name", existing.Name),
				slog.Int("id", existing.ID),
				slog.Any("old_labels", normalizedLabels(existing.Labels)),
				slog.Any("new_labels", normalizedLabels(want)),
			)
		}
		p.setScaleSet(existing.ID)
		return existing.ID, nil
	}

	created, err := p.client.CreateRunnerScaleSet(ctx, &scaleset.RunnerScaleSet{
		Name:          p.cfg.ScaleSetName,
		RunnerGroupID: runnerGroupID,
		Labels:        p.cfg.EffectiveLabels(),
		RunnerSetting: scaleset.RunnerSetting{
			DisableUpdate: true,
		},
	})
	if err != nil {
		return 0, fmt.Errorf("create runner scale set %q: %w", p.cfg.ScaleSetName, err)
	}
	p.logger.Info("created runner scale set", slog.String("name", created.Name), slog.Int("id", created.ID))
	p.setScaleSet(created.ID)
	return created.ID, nil
}

func (p *Provider) setScaleSet(id int) {
	p.scaleSetID = id
	p.client.SetSystemInfo(scaleset.SystemInfo{
		System:     "ate-ci-runner",
		Subsystem:  "substrate-golden-snapshot",
		CommitSHA:  p.cfg.Version,
		Version:    p.cfg.Version,
		ScaleSetID: id,
	})
}

// DeleteScaleSet deletes the configured scale set from GitHub. It succeeds if the scale set
// does not exist.
func (p *Provider) DeleteScaleSet(ctx context.Context) error {
	_, existing, err := p.FindScaleSet(ctx)
	if err != nil {
		return err
	}
	if existing == nil {
		p.logger.Info("runner scale set does not exist; nothing to delete", slog.String("name", p.cfg.ScaleSetName))
		return nil
	}
	if err := p.client.DeleteRunnerScaleSet(ctx, existing.ID); err != nil {
		return fmt.Errorf("delete runner scale set %q (id %d): %w", existing.Name, existing.ID, err)
	}
	p.logger.Info("deleted runner scale set", slog.String("name", existing.Name), slog.Int("id", existing.ID))
	return nil
}

// MintBootstrap generates a single-use GitHub Actions JIT runner config.
func (p *Provider) MintBootstrap(ctx context.Context, runnerName string) (provider.Bootstrap, error) {
	if p.scaleSetID == 0 {
		return provider.Bootstrap{}, errors.New("scale set not initialized")
	}
	jitCfg, err := p.client.GenerateJitRunnerConfig(
		ctx,
		&scaleset.RunnerScaleSetJitRunnerSetting{Name: runnerName},
		p.scaleSetID,
	)
	if err != nil {
		return provider.Bootstrap{}, fmt.Errorf("generate JIT runner config for %s: %w", runnerName, err)
	}
	return provider.Bootstrap{
		RunnerName: runnerName,
		Command:    []string{p.cfg.RunnerBinary, "run", "--jitconfig", jitCfg.EncodedJITConfig},
		WorkDir:    p.cfg.RunnerWorkDir,
		JITConfig:  jitCfg.EncodedJITConfig,
		Env: map[string]string{
			"RUNNER_ALLOW_RUNASROOT":       "1",
			"DOTNET_EnableDiagnostics":     "0",
			"DOTNET_EnableWriteXorExecute": "0",
		},
	}, nil
}

// Run opens a GitHub Actions Runner Scale Set message session and reconnects with exponential backoff.
func (p *Provider) Run(ctx context.Context, maxRunners int, handler provider.Handler) error {
	if _, err := p.EnsureScaleSet(ctx); err != nil {
		return err
	}
	hostname, err := os.Hostname()
	if err != nil || strings.TrimSpace(hostname) == "" {
		hostname = "ate-ci-runner-" + uuid.NewString()[:8]
	}

	backoff := 2 * time.Second
	for {
		if ctx.Err() != nil {
			return nil
		}
		sessionStart := time.Now()
		err := p.runSession(ctx, hostname, maxRunners, handler)
		if p.onReady != nil {
			p.onReady(false)
		}
		if err == nil || errors.Is(err, context.Canceled) || ctx.Err() != nil {
			return nil
		}
		if time.Since(sessionStart) >= time.Minute {
			backoff = 2 * time.Second
		}
		p.logger.Warn("scaleset session ended; reconnecting",
			slog.String("error", err.Error()),
			slog.Duration("backoff", backoff),
		)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 30*time.Second)
	}
}

func (p *Provider) runSession(ctx context.Context, owner string, maxRunners int, handler provider.Handler) error {
	sessionClient, err := p.client.MessageSessionClient(ctx, p.scaleSetID, owner)
	if err != nil {
		return fmt.Errorf("create message session client: %w", err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = sessionClient.Close(closeCtx)
	}()

	l, err := listener.New(sessionClient, listener.Config{
		ScaleSetID: p.scaleSetID,
		MaxRunners: maxRunners,
		Logger:     p.logger.With("component", "listener"),
	})
	if err != nil {
		return fmt.Errorf("create listener: %w", err)
	}

	adapter := &scalerAdapter{
		sessionClient: sessionClient,
		handler:       handler,
		logger:        p.logger,
	}
	if p.onReady != nil {
		p.onReady(true)
	}
	p.logger.Info("listening for GitHub Actions scale set jobs",
		slog.Int("scale_set_id", p.scaleSetID),
		slog.Int("max_runners", maxRunners),
	)
	return l.Run(ctx, adapter)
}

// scalerAdapter adapts scaleset's listener.Scaler to provider.Handler.
type scalerAdapter struct {
	sessionClient listener.Client
	handler       provider.Handler
	logger        *slog.Logger
}

func (a *scalerAdapter) Scale(ctx context.Context, msg *scaleset.RunnerScaleSetMessage) error {
	if msg == nil {
		// Retry any unsatisfied demand (e.g. after HPA adds capacity following ResourceExhausted).
		return a.handler.HandleEvent(ctx, provider.Event{RetryPending: true})
	}
	if len(msg.JobAvailableMessages) > 0 {
		requestIDs := make([]int64, 0, len(msg.JobAvailableMessages))
		for _, job := range msg.JobAvailableMessages {
			requestIDs = append(requestIDs, job.RunnerRequestID)
		}
		if _, err := a.sessionClient.AcquireJobs(ctx, requestIDs); err != nil {
			return fmt.Errorf("acquire jobs: %w", err)
		}
		a.logger.Info("acquired jobs", slog.Int("count", len(requestIDs)))
	}

	var ev provider.Event
	for _, started := range msg.JobStartedMessages {
		if started == nil {
			continue
		}
		ev.Started = append(ev.Started, provider.JobStarted{
			RunnerName: started.RunnerName,
			JobID:      started.JobID,
		})
	}
	for _, completed := range msg.JobCompletedMessages {
		if completed == nil {
			continue
		}
		ev.Completed = append(ev.Completed, provider.JobCompleted{
			RunnerName: completed.RunnerName,
			JobID:      completed.JobID,
			Result:     completed.Result,
		})
	}
	if msg.Statistics != nil {
		assigned := msg.Statistics.TotalAssignedJobs
		ev.AssignedJobs = &assigned
	}
	return a.handler.HandleEvent(ctx, ev)
}

var (
	_ provider.Provider = (*Provider)(nil)
	_ listener.Scaler   = (*scalerAdapter)(nil)
)
