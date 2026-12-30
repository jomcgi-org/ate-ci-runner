package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
	_ "time/tzdata" // --rebase-timezone must not depend on the base image

	"gopkg.in/yaml.v3"

	"github.com/jomcgi-org/ate-ci-runner/pkg/agent"
	"github.com/jomcgi-org/ate-ci-runner/pkg/controller"
	"github.com/jomcgi-org/ate-ci-runner/pkg/k8s"
	"github.com/jomcgi-org/ate-ci-runner/pkg/provider"
	"github.com/jomcgi-org/ate-ci-runner/pkg/provider/github"
	"github.com/jomcgi-org/ate-ci-runner/pkg/provider/webhook"
	"github.com/jomcgi-org/ate-ci-runner/pkg/quantity"
	"github.com/jomcgi-org/ate-ci-runner/pkg/refresh"
	"github.com/jomcgi-org/ate-ci-runner/pkg/remote"
	"github.com/jomcgi-org/ate-ci-runner/pkg/seedbuild"
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
	"github.com/jomcgi-org/ate-ci-runner/pkg/tagrefresh"
	"github.com/jomcgi-org/ate-ci-runner/pkg/trigger"
)

var version = "dev"

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	var err error
	switch os.Args[1] {
	case "serve":
		err = runServe(os.Args[2:], logger)
	case "agent":
		err = runAgent(os.Args[2:], logger)
	case "seed-build":
		err = runSeedBuild(os.Args[2:], logger)
	case "exec":
		// The remote command owns stdout and the exit code.
		os.Exit(runExec(os.Args[2:], os.Stdout, os.Stderr))
	case "pull":
		os.Exit(runPull(os.Args[2:], os.Stderr))
	case "refresh":
		err = runRefresh(os.Args[2:], logger)
	case "refresh-tag":
		err = runRefreshTag(os.Args[2:], logger)
	case "doctor":
		// The report on stdout already names the failed checks, and JSON output must stay valid.
		if err = runDoctor(os.Args[2:], os.Stdout); errors.Is(err, errChecksFailed) {
			os.Exit(1)
		}
	case "trigger":
		err = runTrigger(context.Background(), os.Args[2:], logger)
	case "cleanup-scaleset":
		err = runCleanupScaleSet(os.Args[2:], logger)
	case "copy-self":
		err = runCopySelf(os.Args[2:])
	case "version", "--version", "-v":
		fmt.Println(version)
		return
	case "-h", "--help", "help":
		usage()
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}

	if err != nil {
		logger.Error("command failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, `ate-ci-runner %s — ephemeral sandboxed CI runners on Agent Substrate

Usage:
  ate-ci-runner serve            [flags]   Run the CI runner controller (github, webhook, or remote provider)
  ate-ci-runner exec             [flags] -- <command> [args...]
                                           Run a command with the local working tree on a warm remote session
  ate-ci-runner pull             [flags] <remote-path> [local-path]
                                           Copy files from the workspace of a remote session
  ate-ci-runner agent            [flags]   Run the in-sandbox golden-snapshot actor entrypoint
  ate-ci-runner seed-build       [flags]   Build and push a 3-layer warm seed OCI image (no Docker needed)
  ate-ci-runner refresh          [flags]   Reconcile a seed OCI tag to a blue/green golden ActorTemplate
  ate-ci-runner refresh-tag      [flags]   Incrementally refresh a Substrate Tag chain on an immutable ActorTemplate
  ate-ci-runner doctor           [flags]   Check credentials, egress config, and Substrate connections (read-only)
  ate-ci-runner trigger          [flags]   Serve only the loopback endpoint that runs the refresh CronJobs on demand
  ate-ci-runner cleanup-scaleset [flags]   Delete the GitHub Actions runner scale set
  ate-ci-runner version                    Print version
`, version)
}

func runServe(args []string, logger *slog.Logger) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)

	var (
		providerName     = fs.String("provider", "github", "CI provider implementation (github, webhook, or remote)")
		ghURL            = fs.String("github-url", "", "GitHub repository or organization URL for scale set registration")
		ghName           = fs.String("github-name", "", "GitHub Actions runner scale set name")
		ghGroup          = fs.String("github-runner-group", "default", "GitHub Actions runner group name")
		ghLabelsCSV      = fs.String("github-labels", "", "Comma-separated runner labels (defaults to --github-name)")
		ghSecretDir      = fs.String("github-secret-dir", "/var/run/ci-secret", "Directory holding provider secret files")
		ghRunnerBinary   = fs.String("github-runner-binary", github.DefaultRunnerBinary, "Path to Runner.Listener inside the seed image")
		webhookAddr      = fs.String("webhook-addr", ":8080", "Listen address for the neutral webhook provider HTTP API")
		remoteCfg        = remoteFlags(fs)
		minRunners       = fs.Int("min-runners", 0, "Minimum warm idle runners")
		maxRunners       = fs.Int("max-runners", 4, "Maximum concurrent ephemeral runners, or active sessions of the remote provider (its default is 2)")
		runnersPerWorker = fs.Int("runners-per-worker", 2, "Concurrent runner actors that fit per Substrate worker pod (for HPA demand metric)")
		poolNamespace    = fs.String("pool-namespace", "substrate-ci-runners", "Substrate WorkerPool namespace (metric label)")
		poolName         = fs.String("pool-name", "ci-runners", "Substrate WorkerPool name (metric label)")
		ateEndpoint      = fs.String("ate-api-endpoint", "api.ate-system.svc:443", "Substrate ate-api-server host:port")
		ateServerName    = fs.String("ate-api-server-name", "api.ate-system.svc", "TLS server name for ate-api-server")
		ateTokenFile     = fs.String("ate-api-token-file", "/var/run/ate/token", "Projected ServiceAccount token path")
		routerURL        = fs.String("router-url", "https://atenet-router.ate-system.svc:443", "Substrate atenet-router HTTPS URL")
		routerServerName = fs.String("router-server-name", "atenet-router.ate-system.svc", "TLS server name for atenet-router")
		caFile           = fs.String("ca-file", "/var/run/router-ca/trust-bundle.pem", "Rotating servicedns CA trust bundle PEM path")
		routerCertFile   = fs.String("router-cert-file", "/var/run/router/credential-bundle.pem", "Rotating podidentity client certificate bundle PEM path")
		atespace         = fs.String("atespace", "ci-runners", "Substrate atespace holding golden-snapshot templates")
		templatePrefix   = fs.String("template-prefix", "ci-runner-", "ActorTemplate name prefix for active warm seeds")
		tagPrefix        = fs.String("tag-prefix", "", "Optional Substrate Tag name prefix for same-template incremental snapshots")
		actorPrefix      = fs.String("actor-prefix", "ci-runner-", "Prefix for single-use ephemeral runner actors, or session actors of the remote provider (its default is "+remoteActorPrefix+"). It must be unique in the atespace")
		excludePrefix    = fs.String("exclude-actor-prefix", "", "Actor prefix of another controller in the atespace that starts with --actor-prefix; its actors are left alone")
		clusterDomain    = fs.String("cluster-domain", "", "Optional Kubernetes cluster DNS domain (e.g. cluster.local) appended to short .svc hostnames in egress rules and extraEnv URLs")
		egressConfigFile = fs.String("egress-config", "", "Optional YAML file defining presets, extraPresets, allowedHosts, httpRules, and httpsRules")
		egressPresetsCSV = fs.String("egress-presets", "", "Comma-separated egress preset names (e.g. github-actions,go-proxy,oci-registries)")
		egressHostsCSV   = fs.String("egress-hosts", "", "Comma-separated extra TLS allowed hostnames")
		runnerWorkDir    = fs.String("runner-work-dir", "/tmp/runner-work", "Runner work directory inside the sandbox")
		metricsAddr      = fs.String("metrics-addr", ":9090", "Listen address for /healthz, /readyz, and /metrics")
		reapInterval     = fs.Duration("reap-interval", 30*time.Second, "Interval between background exited-actor sweeps")
		spawnTimeout     = fs.Duration("spawn-timeout", 60*time.Second, "Per-runner spawn timeout")
		maxSpawns        = fs.Int("max-concurrent-spawns", controller.DefaultMaxConcurrentSpawns, "Maximum runners that the controller starts at the same time, across all scale-ups (values <= 0 use the default)")
		deleteOnShutdown = fs.Bool("delete-on-shutdown", false, "Delete running runner actors when the controller exits (default false to keep active CI jobs running across rollouts)")
		protectBusyPods  = fs.Bool("protect-busy-pods", false, "Hold expiring busy leases and controller.kubernetes.io/pod-deletion-cost=1 on busy WorkerPool pods so HPA/KEDA scale-downs evict idle workers first")
		triggerAddr      = fs.String("trigger-addr", "", "Optional loopback IP:port for the on-demand refresh trigger endpoint, e.g. 127.0.0.1:8080 (empty disables; non-loopback addresses are rejected)")
		triggerNamespace = fs.String("trigger-namespace", "", "Kubernetes namespace holding the CronJobs run by --trigger-addr")
		triggerTagCron   = fs.String("trigger-tag-refresh-cronjob", "", "CronJob run by POST /trigger/tag-refresh")
		triggerSeedCron  = fs.String("trigger-seed-refresh-cronjob", "", "CronJob run by POST /trigger/seed-refresh")
		k8sAPIURL        = fs.String("k8s-api-url", "", "Optional Kubernetes API server base URL for --protect-busy-pods and --trigger-addr (defaults to in-cluster KUBERNETES_SERVICE_HOST:PORT)")
		k8sTokenFile     = fs.String("k8s-token-file", "/var/run/k8s/token", "Projected Kubernetes ServiceAccount token file for --protect-busy-pods and --trigger-addr")
		k8sCAFile        = fs.String("k8s-ca-file", "/var/run/k8s/ca.crt", "Kubernetes API server CA bundle PEM path for --protect-busy-pods and --trigger-addr")
		extraEnvPairs    envSliceFlag
	)
	fs.Var(&extraEnvPairs, "extra-env", "Additional non-secret KEY=VALUE env var injected into runner /dispatch payloads (repeatable)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	extraEnv, err := parseEnvPairs(extraEnvPairs)
	if err != nil {
		return err
	}

	if *minRunners < 0 || *maxRunners < 1 || *minRunners > *maxRunners {
		return errors.New("invalid min-runners / max-runners bounds")
	}
	isRemote := *providerName == "remote"
	if isRemote {
		applyRemoteDefaults(fs, maxRunners, actorPrefix)
		remoteCfg.SecretDir = *ghSecretDir
		remoteCfg.ActorPrefix = *actorPrefix
		remoteCfg.MaxActive = *maxRunners
		remoteCfg.RunnersPerWorker = *runnersPerWorker
		remoteCfg.ReapInterval = *reapInterval
		remoteCfg.SpawnTimeout = *spawnTimeout
		remoteCfg.DefaultWorkDir = *runnerWorkDir
		if err := remoteCfg.Validate(); err != nil {
			return err
		}
	}
	if *triggerAddr != "" {
		if err := trigger.ValidateLoopbackAddr(*triggerAddr); err != nil {
			return fmt.Errorf("invalid --trigger-addr: %w", err)
		}
		if *triggerTagCron == "" && *triggerSeedCron == "" {
			return errors.New("--trigger-addr requires --trigger-tag-refresh-cronjob or --trigger-seed-refresh-cronjob")
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	scaleSetLabel := *ghName
	if *providerName != "github" {
		scaleSetLabel = *providerName
	}
	metrics := controller.NewMetricsWithIdentity(*poolNamespace, *poolName, *atespace, scaleSetLabel)
	httpSrv := &http.Server{
		Addr:              *metricsAddr,
		Handler:           metrics.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		logger.Info("serving metrics and probes", slog.String("addr", *metricsAddr))
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("metrics server failed", slog.String("error", err.Error()))
		}
	}()
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutCtx)
	}()

	ghCfg := github.Config{
		RegistrationURL: *ghURL,
		ScaleSetName:    *ghName,
		RunnerGroup:     *ghGroup,
		Labels:          splitCSV(*ghLabelsCSV),
		SecretDir:       *ghSecretDir,
		RunnerBinary:    *ghRunnerBinary,
		RunnerWorkDir:   *runnerWorkDir,
		Version:         version,
	}
	var prov provider.Provider // nil for the remote provider, which has no job queue
	var providerHosts []string
	switch *providerName {
	case "github":
		var err error
		prov, err = github.New(ghCfg, logger.With("provider", "github"), metrics.SetReady)
		if err != nil {
			return err
		}
	case "webhook":
		var err error
		prov, err = webhook.New(webhook.Config{
			ListenAddr:    *webhookAddr,
			SecretDir:     *ghSecretDir,
			RunnerWorkDir: *runnerWorkDir,
		}, logger.With("provider", "webhook"), metrics.SetReady)
		if err != nil {
			return err
		}
	case "remote":
	default:
		return fmt.Errorf("unsupported provider %q (supported: github, webhook, remote)", *providerName)
	}
	if prov != nil {
		providerHosts = prov.DefaultEgressHosts()
	}

	egressCfg, err := loadEgressConfig(*egressConfigFile, splitCSV(*egressPresetsCSV), splitCSV(*egressHostsCSV))
	if err != nil {
		return err
	}
	egressCfg = substrate.QualifyEgressConfig(egressCfg, *clusterDomain)
	extraEnv = substrate.QualifyExtraEnv(extraEnv, *clusterDomain)
	tlsHosts, err := substrate.ResolveTLSHosts(egressCfg, providerHosts)
	if err != nil {
		return err
	}
	logger.Info("resolved actor egress policy",
		slog.Int("tls_hosts", len(tlsHosts)),
		slog.Int("http_rules", len(egressCfg.HTTPRules)),
		slog.Int("https_rules", len(egressCfg.HTTPSRules)),
	)
	if *providerName == "github" {
		warnSharedInternalEgress(logger, ghCfg, egressCfg)
	}

	tlsSrc := substrate.NewTLSSource(*caFile, *routerCertFile)
	conn, err := substrate.DialATEAPI(*ateEndpoint, *ateServerName, *ateTokenFile, tlsSrc)
	if err != nil {
		return fmt.Errorf("dial ate-api-server: %w", err)
	}
	defer conn.Close()

	rt, err := substrate.NewClient(conn, *routerURL, tlsSrc.Config(*routerServerName, true), substrate.ClientConfig{
		Atespace:           *atespace,
		TemplatePref:       *templatePrefix,
		TagPrefix:          *tagPrefix,
		ActorPrefix:        *actorPrefix,
		ExcludeActorPrefix: *excludePrefix,
		PoolNamespace:      *poolNamespace,
		PoolName:           *poolName,
		HTTPEgress:         egressCfg.HTTPRules,
		HTTPSEgress:        egressCfg.HTTPSRules,
		TLSHosts:           tlsHosts,
		ExtraEnv:           extraEnv,
	}, logger.With("component", "substrate"))
	if err != nil {
		return fmt.Errorf("create substrate client: %w", err)
	}

	// Before it spawns, a sweep lists actors, retries deletes, and handles idle runners, with up to
	// 15s for each step.
	sweepTimeout := max(0, *spawnTimeout) + time.Minute

	var podProtector controller.PodProtector
	if *protectBusyPods {
		// Ensure half the lease TTL covers a full reap sweep (including spawn retries)
		// plus one reap interval so a busy pod never expires mid-sweep.
		leaseTTL := max(3**reapInterval, 2*(sweepTimeout+*reapInterval), 90*time.Second)
		p, err := k8s.NewPodProtector(k8s.PodProtectorConfig{
			APIBaseURL: *k8sAPIURL,
			Namespace:  *poolNamespace,
			PoolName:   *poolName,
			Owner:      *atespace,
			LeaseTTL:   leaseTTL,
			TokenFile:  *k8sTokenFile,
			CAFile:     *k8sCAFile,
		})
		if err != nil {
			return fmt.Errorf("create pod protector: %w", err)
		}
		podProtector = p
		logger.Info("enabled busy worker pod deletion-cost protection",
			slog.String("pool_namespace", *poolNamespace),
			slog.String("pool_name", *poolName),
		)
	}

	if *triggerAddr != "" {
		stopTrigger, _, err := startTrigger(*triggerAddr, k8s.CronJobRunnerConfig{
			APIBaseURL: *k8sAPIURL,
			Namespace:  *triggerNamespace,
			TokenFile:  *k8sTokenFile,
			CAFile:     *k8sCAFile,
		}, trigger.Config{
			TagRefreshCronJob:  *triggerTagCron,
			SeedRefreshCronJob: *triggerSeedCron,
		}, logger)
		if err != nil {
			return err
		}
		defer stopTrigger()
	}

	if isRemote {
		remoteCfg.ExtraEnv = extraEnv
		remoteCfg.PodProtector = podProtector
		sessions, err := remote.New(*remoteCfg, rt, metrics, logger.With("component", "remote"))
		if err != nil {
			return err
		}
		return sessions.Run(ctx)
	}

	ctrl := controller.New(controller.Config{
		MinRunners:          *minRunners,
		MaxRunners:          *maxRunners,
		RunnersPerWorker:    *runnersPerWorker,
		ActorPrefix:         *actorPrefix,
		ExcludeActorPrefix:  *excludePrefix,
		SpawnTimeout:        *spawnTimeout,
		MaxConcurrentSpawns: *maxSpawns,
		DeleteOnShutdown:    *deleteOnShutdown,
		PodProtector:        podProtector,
	}, prov, rt, metrics, logger.With("component", "controller"))
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		ctrl.Shutdown(shutCtx)
	}()

	if *reapInterval > 0 {
		go func() {
			ticker := time.NewTicker(*reapInterval)
			defer ticker.Stop()
			// Allow retryLevelDemand inside Reap to honor the full --spawn-timeout
			// (e.g. cold-node snapshot download) instead of aborting ResumeActor at 15s.
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					sweepCtx, cancel := context.WithTimeout(ctx, sweepTimeout)
					ctrl.Reap(sweepCtx)
					cancel()
				}
			}
		}()
	}

	return prov.Run(ctx, *maxRunners, ctrl)
}

// remoteActorPrefix differs from the default prefix of CI runners, because every controller
// deletes the actors with its prefix that it does not know.
const remoteActorPrefix = "ci-remote-"

// remoteFlags registers the flags that only the remote provider uses.
func remoteFlags(fs *flag.FlagSet) *remote.Config {
	cfg := remote.DefaultConfig()
	fs.StringVar(&cfg.ListenAddr, "remote-addr", cfg.ListenAddr, "Listen address for the remote session HTTP API")
	remoteAuthFlags(fs, &cfg)
	fs.IntVar(&cfg.MaxActivePerUser, "remote-max-active-per-user", 0, "Maximum sessions of one user that hold a worker (0 for no limit per user)")
	fs.IntVar(&cfg.MaxSuspendedPerUser, "remote-max-suspended-per-user", 0, "Maximum suspended sessions of one user (0 for no limit per user)")
	fs.DurationVar(&cfg.IdleSuspend, "remote-idle-suspend", cfg.IdleSuspend, "Suspend a session that ran no command for this long, which frees its worker")
	fs.DurationVar(&cfg.SessionTTL, "remote-session-ttl", cfg.SessionTTL, "Delete a session that ran no command for this long")
	fs.DurationVar(&cfg.StaleSuspendedTTL, "remote-stale-suspended-ttl", cfg.StaleSuspendedTTL, "Delete a suspended session this long after its last command if a newer snapshot tag exists")
	fs.IntVar(&cfg.MaxSuspended, "remote-max-suspended", cfg.MaxSuspended, "Maximum suspended sessions; the least recently used ones are deleted (0 deletes sessions instead of suspending them)")
	fs.Func("remote-invalidate-on-new-tag", "When a newer snapshot tag replaces the runner of a session: always, on-rebase (only if the base commit changed too), or never (default always)", func(v string) error {
		cfg.InvalidateOnNewTag = remote.InvalidatePolicy(v)
		return nil
	})
	fs.Func("remote-max-body-mb", fmt.Sprintf("Maximum size of one exec request in MiB (default %d)", cfg.MaxBodyBytes>>20), func(v string) error {
		return parseMiB(v, &cfg.MaxBodyBytes)
	})
	return &cfg
}

// remoteAuthFlags registers the authentication flags of the remote provider, which doctor checks
// too.
func remoteAuthFlags(fs *flag.FlagSet, cfg *remote.Config) {
	fs.BoolVar(&cfg.AllowUnauthenticated, "remote-allow-unauthenticated", false, "Accept remote exec requests without credentials (only for an address that untrusted clients cannot reach)")
	fs.StringVar(&cfg.IdentityHeader, "remote-identity-header", "", "Header in which a trusted proxy sends the user, such as X-Forwarded-User; it turns on sessions per user")
	fs.StringVar(&cfg.GroupsHeader, "remote-groups-header", "", "Header in which the proxy sends the comma-separated groups of the user")
	fs.StringVar(&cfg.OIDCIssuer, "remote-oidc-issuer", "", "OIDC issuer URL whose JWT bearer tokens identify users; it turns on sessions per user and replaces the shared secret")
	fs.StringVar(&cfg.OIDCAudience, "remote-oidc-audience", "", "Audience that a token must have (required with --remote-oidc-issuer)")
	fs.StringVar(&cfg.OIDCJWKSURL, "remote-oidc-jwks-url", "", "Key set URL of the issuer (default: from OIDC discovery)")
	fs.StringVar(&cfg.OIDCUserClaim, "remote-oidc-user-claim", "sub", "Token claim with the user ID: a top-level name, or a JSON Pointer such as /user/id")
	fs.StringVar(&cfg.OIDCGroupsClaim, "remote-oidc-groups-claim", "", "Token claim with a list of groups or one group: a top-level name, or a JSON Pointer such as /realm_access/roles")
	fs.StringVar(&cfg.OIDCCAFile, "remote-oidc-ca-file", "", "CA bundle PEM path for the issuer (default: the system CAs)")
	for _, list := range []struct {
		name, usage string
		dst         *[]string
	}{
		{"remote-allowed-users", "Comma-separated users who may use the API (default: with no allowed users or groups, every authenticated user)", &cfg.AllowedUsers},
		{"remote-allowed-groups", "Comma-separated groups whose members may use the API", &cfg.AllowedGroups},
		{"remote-admin-users", "Comma-separated users who may also list and delete the sessions of others", &cfg.AdminUsers},
		{"remote-admin-groups", "Comma-separated groups whose members may also list and delete the sessions of others", &cfg.AdminGroups},
	} {
		fs.Func(list.name, list.usage, func(v string) error {
			// An empty allowlist would admit everyone.
			if *list.dst = splitCSV(v); len(*list.dst) == 0 {
				return errors.New("the list is empty")
			}
			return nil
		})
	}
}

// applyRemoteDefaults replaces shared flag defaults that do not suit the remote provider.
func applyRemoteDefaults(fs *flag.FlagSet, maxRunners *int, actorPrefix *string) {
	set := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })
	if !set["max-runners"] {
		*maxRunners = remote.DefaultConfig().MaxActive
	}
	if !set["actor-prefix"] {
		*actorPrefix = remoteActorPrefix
	}
}

func parseMiB(raw string, dst *int64) error {
	n, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || n < 1 {
		return errors.New("want a positive number of MiB")
	}
	*dst = n << 20
	return nil
}

// warnSharedInternalEgress warns if internal HTTP/HTTPS egress rules are attached to runners
// that every repository in an organization's default runner group can use.
func warnSharedInternalEgress(logger *slog.Logger, cfg github.Config, egress substrate.EgressConfig) {
	if !cfg.UsesOrgDefaultRunnerGroup() || len(egress.HTTPRules)+len(egress.HTTPSRules) == 0 {
		return
	}
	logger.Warn("internal egress rules are exposed to all repositories permitted by the organization's default runner group; "+
		"create a dedicated GitHub Runner Group limited to trusted repositories and set --github-runner-group",
		slog.String("github_url", github.SanitizeURL(cfg.RegistrationURL)),
		slog.Int("http_rules", len(egress.HTTPRules)),
		slog.Int("https_rules", len(egress.HTTPSRules)),
	)
}

func parseAgentConfig(args []string) (agent.Config, error) {
	cfg := agent.DefaultConfig()
	warmEnv, err := agent.ParseWarmEnv(os.Getenv(agent.WarmEnvVar))
	if err != nil {
		return cfg, fmt.Errorf("parse %s: %w", agent.WarmEnvVar, err)
	}
	sanitizeEnv := false
	if raw := strings.TrimSpace(os.Getenv(agent.SanitizeEnvVar)); raw != "" {
		if sanitizeEnv, err = strconv.ParseBool(raw); err != nil {
			return cfg, fmt.Errorf("parse %s: %w", agent.SanitizeEnvVar, err)
		}
	}
	if raw := strings.TrimSpace(os.Getenv(agent.WarmGitSyncEnvVar)); raw != "" {
		if cfg.WarmGitSync, err = strconv.ParseBool(raw); err != nil {
			return cfg, fmt.Errorf("parse %s: %w", agent.WarmGitSyncEnvVar, err)
		}
	}
	if raw := strings.TrimSpace(os.Getenv(agent.WarmGitDepthEnvVar)); raw != "" {
		if cfg.WarmGitDepth, err = strconv.Atoi(raw); err != nil {
			return cfg, fmt.Errorf("parse %s: %w", agent.WarmGitDepthEnvVar, err)
		}
	}
	if cfg.AllowedFileRoots, err = agent.ParseFileRoots(os.Getenv(agent.AllowFileRootsEnvVar)); err != nil {
		return cfg, fmt.Errorf("parse %s: %w", agent.AllowFileRootsEnvVar, err)
	}
	var warmEnvPairs envSliceFlag
	fs := flag.NewFlagSet("agent", flag.ContinueOnError)
	fs.StringVar(&cfg.ListenAddr, "listen", cfg.ListenAddr, "Listen address for /healthz, /dispatch, /warm, /exec, and /files")
	fs.StringVar(&cfg.WorkspaceDir, "workspace", cfg.WorkspaceDir, "Workspace directory for the warm commands, /exec, and /files")
	fs.StringVar(&cfg.WarmupCmd, "warmup-cmd", os.Getenv("WARMUP_CMD"), "Optional shell command executed once before serving /healthz")
	fs.StringVar(&cfg.WarmCmd, "warm-cmd", os.Getenv("AGENT_WARM_CMD"), "Optional shell command executed on POST /warm for incremental tag refreshes")
	fs.BoolVar(&cfg.WarmGitSync, "warm-git-sync", cfg.WarmGitSync, "Check --workspace out at the requested revision before each POST /warm command, from REPO_URL or the existing origin remote; it removes untracked files that git does not ignore (default from "+agent.WarmGitSyncEnvVar+")")
	fs.IntVar(&cfg.WarmGitDepth, "warm-git-depth", cfg.WarmGitDepth, "History depth that --warm-git-sync fetches (also "+agent.WarmGitDepthEnvVar+")")
	fs.StringVar(&cfg.RunnerBinary, "runner-binary", cfg.RunnerBinary, "Runner executable that uses --runner-dir on /dispatch")
	fs.StringVar(&cfg.RunnerDir, "runner-dir", cfg.RunnerDir, "Working directory for /dispatch commands that start --runner-binary")
	fs.StringVar(&cfg.EgressMITMCA, "egress-ca", cfg.EgressMITMCA, "Substrate egress-mitm CA path")
	fs.StringVar(&cfg.MetaFile, "meta-file", cfg.MetaFile, "Optional JSON metadata file reported by /healthz")
	fs.Var(&warmEnvPairs, "warm-env", "KEY=VALUE env var shared by the warm commands and the runner process (repeatable; overrides keys from the "+agent.WarmEnvVar+" JSON object)")
	fs.BoolVar(&cfg.SanitizeEnv, "sanitize-env", sanitizeEnv, "Start the warm commands and the runner process from a minimal deterministic environment instead of the full container environment (default from "+agent.SanitizeEnvVar+")")
	fs.Func("max-exec-body-mb", fmt.Sprintf("Maximum size of one POST /exec request in MiB; keep it at or above --remote-max-body-mb of the controller (default %d)", cfg.MaxExecBodyBytes>>20), func(v string) error {
		return parseMiB(v, &cfg.MaxExecBodyBytes)
	})
	fs.Var((*envSliceFlag)(&cfg.AllowedFileRoots), "allow-file-root", "Absolute directory outside --workspace whose files GET /files may read through a symlink in the workspace, such as /bazel-out (repeatable; adds to the "+agent.AllowFileRootsEnvVar+" JSON array)")
	if err := fs.Parse(args); err != nil {
		return cfg, err
	}
	flagEnv, err := parseEnvPairs(warmEnvPairs)
	if err != nil {
		return cfg, fmt.Errorf("parse --warm-env: %w", err)
	}
	maps.Copy(warmEnv, flagEnv)
	cfg.WarmEnv = warmEnv
	return cfg, cfg.Validate()
}

func runAgent(args []string, logger *slog.Logger) error {
	cfg, err := parseAgentConfig(args)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if os.Getpid() == 1 {
		agent.StartZombieReaper(ctx, logger)
	}
	srv := agent.New(cfg, logger.With("component", "agent"))
	if err := srv.RunWarmup(ctx); err != nil {
		return err
	}

	httpSrv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutCtx)
	}()

	logger.Info("sandbox agent ready", slog.String("addr", cfg.ListenAddr))
	if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

type envSliceFlag []string

func (e *envSliceFlag) String() string { return strings.Join(*e, ",") }

func (e *envSliceFlag) Set(v string) error {
	*e = append(*e, v)
	return nil
}

func parseEnvPairs(pairs []string) (map[string]string, error) {
	if len(pairs) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(pairs))
	for _, item := range pairs {
		k, v, ok := strings.Cut(item, "=")
		k = strings.TrimSpace(k)
		if !ok || k == "" {
			return nil, fmt.Errorf("invalid env %q (want KEY=VALUE)", item)
		}
		out[k] = v
	}
	return out, nil
}

func runSeedBuild(args []string, logger *slog.Logger) error {
	cfg := seedbuild.DefaultConfig()
	var phaseStr string
	var lockFilesCSV string
	var entrypointCSV string
	var maxLayerMB int64 = 950
	fs := flag.NewFlagSet("seed-build", flag.ContinueOnError)
	fs.StringVar(&phaseStr, "phase", string(seedbuild.PhaseAll), "Build phase: all, checkout, warm, or publish")
	fs.StringVar(&cfg.WorkDir, "work-dir", "", "Shared scratch directory (required for split checkout/warm/publish phases)")
	fs.StringVar(&cfg.GitURL, "git-url", "", "Git repository URL to clone")
	fs.StringVar(&cfg.GitRef, "git-ref", cfg.GitRef, "Git branch or ref to track")
	fs.StringVar(&cfg.GitUsername, "git-username", cfg.GitUsername, "Git HTTP username when --git-token-file is set")
	fs.StringVar(&cfg.GitTokenFile, "git-token-file", "", "Optional path to a git access token (never written to .git/config)")
	fs.StringVar(&cfg.GitAppDir, "git-github-app-dir", "", "Optional directory holding a read-only GitHub App secret (client-id/app-id, installation-id, private-key)")
	fs.StringVar(&cfg.GitAppAPIURL, "git-github-api-url", "", "Optional GitHub API base URL for GitHub App checkout (default https://api.github.com)")
	fs.StringVar(&cfg.BaseImage, "base-image", "", "Layer 1 OCI base image reference")
	fs.StringVar(&cfg.TargetRepo, "target-repo", "", "Target OCI repository for Layer 3 (e.g. ghcr.io/org/repo/seed)")
	fs.StringVar(&cfg.TargetTag, "target-tag", cfg.TargetTag, "Target mutable OCI tag")
	fs.StringVar(&cfg.CacheRepo, "cache-repo", "", "Optional Layer 2 cache OCI repository (defaults to <target-repo>-cache)")
	fs.StringVar(&cfg.DockerConfigFile, "docker-config-file", "", "Optional Kubernetes .dockerconfigjson path for registry auth")
	fs.BoolVar(&cfg.InsecureRegistry, "insecure-registry", false, "Allow HTTP registries (local/in-cluster only)")
	fs.StringVar(&cfg.WorkspaceMount, "workspace-mount", cfg.WorkspaceMount, "In-image workspace path")
	fs.StringVar(&cfg.CacheMount, "cache-mount", cfg.CacheMount, "In-image cache path")
	fs.StringVar(&lockFilesCSV, "lock-files", strings.Join(cfg.LockFiles, ","), "Comma-separated lockfiles hashed for Layer 2 cache key (when none match, Layer 2 is rebuilt for each revision)")
	fs.StringVar(&cfg.WarmTargets, "warm-targets", "", "Warm target spec recorded in image labels and WARM_TARGETS env")
	fs.StringVar(&cfg.PrefetchTargets, "prefetch-targets", "", "Prefetch target spec exposed as PREFETCH_TARGETS env")
	fs.StringVar(&cfg.PreLayer2Cmd, "pre-layer2-cmd", "", "Optional shell hook before --warm-cmd")
	fs.StringVar(&cfg.WarmCmd, "warm-cmd", "", "Optional shell command populating $SEED_CACHE_DIR for Layer 2")
	fs.StringVar(&cfg.PreLayer3Cmd, "pre-layer3-cmd", "", "Optional shell hook before packing Layer 3")
	fs.StringVar(&cfg.PruneSubdir, "prune-subdir", cfg.PruneSubdir, "Subdirectory inside cache to prune large duplicate archives")
	fs.Int64Var(&cfg.PruneMaxBytes, "prune-max-bytes", cfg.PruneMaxBytes, "Prune files larger than this byte threshold (0 disables)")
	fs.StringVar(&entrypointCSV, "entrypoint", "", "Comma-separated OCI entrypoint override")
	fs.StringVar(&cfg.CacheSchema, "cache-schema", cfg.CacheSchema, "Layer 2 cache schema version token")
	fs.Int64Var(&maxLayerMB, "max-layer-mb", maxLayerMB, "Maximum uncompressed tar stream size in MiB (0 disables)")
	fs.DurationVar(&cfg.MinAge, "min-age", 0, "Minimum time between source-only rebuilds (lockfile/base changes always bypass)")
	fs.BoolVar(&cfg.ForceRebuild, "force", false, "Force rebuild even if revision matches published tag")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg.Phase = seedbuild.Phase(phaseStr)
	if lockFilesCSV != "" {
		cfg.LockFiles = splitCSV(lockFilesCSV)
	}
	if entrypointCSV != "" {
		cfg.Entrypoint = splitCSV(entrypointCSV)
	}
	cfg.MaxLayerBytes = maxLayerMB * 1024 * 1024

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	b, err := seedbuild.New(cfg, logger.With("component", "seed-build"))
	if err != nil {
		return err
	}
	res, err := b.Run(ctx)
	if err != nil {
		return err
	}
	logger.Info("seed-build finished",
		slog.Bool("skipped", res.Skipped),
		slog.String("reason", res.SkipReason),
		slog.String("revision", res.Revision),
		slog.String("digest", res.Digest),
	)
	return nil
}

func parseImageVolume(raw string) (refresh.ImageVolume, error) {
	name, rest, ok := strings.Cut(raw, "=")
	i := strings.LastIndexByte(rest, '=')
	if !ok || name == "" || i <= 0 || i == len(rest)-1 {
		return refresh.ImageVolume{}, fmt.Errorf("invalid --image-volume %q (want NAME=MOUNT_PATH=IMAGE_REF)", raw)
	}
	return refresh.ImageVolume{Name: name, MountPath: rest[:i], Reference: rest[i+1:]}, nil
}

func runRefresh(args []string, logger *slog.Logger) error {
	cfg := refresh.DefaultConfig()
	var (
		image         string
		ateEndpoint   string
		ateServerName string
		ateTokenFile  string
		caFile        string
		commandCSV    string
		cpuStr        string
		memStr        string
		cpuMillis     int64
		memBytes      int64
		wakeupSec     int
		envPairs      envSliceFlag
		durablePairs  envSliceFlag
	)
	fs := flag.NewFlagSet("refresh", flag.ContinueOnError)
	fs.StringVar(&ateEndpoint, "ate-api-endpoint", "api.ate-system.svc:443", "Substrate ate-api-server host:port")
	fs.StringVar(&ateServerName, "ate-api-server-name", "api.ate-system.svc", "TLS server name for ate-api-server")
	fs.StringVar(&ateTokenFile, "ate-api-token-file", "/var/run/ate/token", "Projected ServiceAccount token path")
	fs.StringVar(&caFile, "ca-file", "/var/run/router-ca/trust-bundle.pem", "Rotating servicedns CA trust bundle PEM path")
	fs.StringVar(&cfg.DockerConfigFile, "docker-config-file", "", "Optional dockerconfigjson path for private registries")
	fs.BoolVar(&cfg.InsecureRegistry, "insecure-registry", false, "Allow HTTP registries (local/in-cluster only)")
	fs.StringVar(&image, "image", "", "Seed image as one OCI reference, e.g. ghcr.io/org/repo/seed:main (replaces --registry, --image-repo, and --image-tag; a digest pins the seed)")
	fs.StringVar(&cfg.RegistryHost, "registry", cfg.RegistryHost, "OCI registry host")
	fs.StringVar(&cfg.ImageRepo, "image-repo", cfg.ImageRepo, "OCI repository path (e.g. org/repo/seed)")
	fs.StringVar(&cfg.ImageTag, "image-tag", cfg.ImageTag, "Mutable OCI tag to track")
	fs.StringVar(&cfg.Atespace, "atespace", cfg.Atespace, "Substrate atespace")
	fs.StringVar(&cfg.PoolNamespace, "pool-namespace", cfg.PoolNamespace, "Substrate WorkerPool namespace")
	fs.StringVar(&cfg.PoolName, "pool-name", cfg.PoolName, "Substrate WorkerPool name")
	fs.StringVar(&cfg.WorkloadLabel, "workload", cfg.WorkloadLabel, "WorkerPool workload label")
	fs.StringVar(&cfg.GoldenTemplatePrefix, "golden-template-prefix", cfg.GoldenTemplatePrefix, "Prefix for managed golden-snapshot ActorTemplates")
	fs.StringVar(&cfg.TagPrefix, "tag-prefix", "", "Optional Substrate Tag prefix; when set, keeps a previous tagged template alive until the replacement template has a ready tag")
	fs.StringVar(&cfg.BridgeEditor, "bridge-editor", cfg.BridgeEditor, "Principal granted editor access on atespace (optional)")
	fs.StringVar(&commandCSV, "command", "", "Comma-separated container command override")
	fs.Var(&envPairs, "env", "Container environment variable KEY=VALUE passed into the golden-snapshot ActorTemplate (repeatable)")
	fs.Var(&durablePairs, "durable-dir", "Host-backed DurableDir volume mount NAME=/mount/path participating in snapshots (repeatable)")
	fs.Func("image-volume", "Read-only OCI image mount NAME=MOUNT_PATH=IMAGE_REF (repeatable)", func(raw string) error {
		v, err := parseImageVolume(raw)
		if err != nil {
			return err
		}
		cfg.ImageVolumes = append(cfg.ImageVolumes, v)
		return nil
	})
	fs.StringVar(&cpuStr, "cpu", "2", "Actor CPU limit as Kubernetes quantity (e.g. 500m, 2, 4)")
	fs.StringVar(&memStr, "memory", "4Gi", "Actor memory limit as Kubernetes quantity (e.g. 512Mi, 4Gi, 8Gi)")
	fs.Int64Var(&cpuMillis, "cpu-millicores", 0, "Deprecated: actor CPU limit in millicores (overrides --cpu if > 0)")
	fs.Int64Var(&memBytes, "memory-bytes", 0, "Deprecated: actor memory limit in bytes (overrides --memory if > 0)")
	fs.IntVar(&wakeupSec, "wakeup-timeout-seconds", int(cfg.WakeupProbeTimeoutS), "Golden snapshot wakeupProbe timeout")
	fs.StringVar(&cfg.SnapshotFidelity, "snapshot-fidelity", cfg.SnapshotFidelity, "Snapshot fidelity: memory, rootfs, or volumes")
	fs.StringVar(&cfg.GoldenSnapshotMode, "golden-snapshot-mode", cfg.GoldenSnapshotMode, "Golden snapshot mode: enabled or disabled")
	fs.BoolVar(&cfg.RequireImage, "require-image", cfg.RequireImage, "Fail if the seed tag returns 404")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if image != "" {
		var split []string
		fs.Visit(func(f *flag.Flag) {
			if f.Name == "registry" || f.Name == "image-repo" || f.Name == "image-tag" {
				split = append(split, "--"+f.Name)
			}
		})
		if len(split) > 0 {
			return fmt.Errorf("set only one of --image or %s", strings.Join(split, ", "))
		}
		if err := cfg.SetImage(image); err != nil {
			return err
		}
	}
	if cpuMillis > 0 {
		cfg.CPUMillicores = cpuMillis
	} else {
		parsedCPU, err := quantity.ParseCPU(cpuStr)
		if err != nil {
			return fmt.Errorf("parse --cpu: %w", err)
		}
		cfg.CPUMillicores = parsedCPU
	}
	if memBytes > 0 {
		cfg.MemoryBytes = memBytes
	} else {
		parsedMem, err := quantity.ParseMemory(memStr)
		if err != nil {
			return fmt.Errorf("parse --memory: %w", err)
		}
		cfg.MemoryBytes = parsedMem
	}
	cfg.WakeupProbeTimeoutS = int32(wakeupSec)
	if commandCSV != "" {
		cfg.ContainerCommand = splitCSV(commandCSV)
	}
	envMap, err := parseEnvPairs(envPairs)
	if err != nil {
		return err
	}
	// Fail here rather than after the new template's agent never becomes ready.
	if _, err := agent.ParseWarmEnv(envMap[agent.WarmEnvVar]); err != nil {
		return fmt.Errorf("parse %s: %w", agent.WarmEnvVar, err)
	}
	if _, err := agent.ParseFileRoots(envMap[agent.AllowFileRootsEnvVar]); err != nil {
		return fmt.Errorf("parse %s: %w", agent.AllowFileRootsEnvVar, err)
	}
	cfg.ContainerEnv = envMap
	durableMap, err := parseEnvPairs(durablePairs)
	if err != nil {
		return err
	}
	if len(durableMap) != len(durablePairs) {
		return errors.New("duplicate --durable-dir name")
	}
	cfg.DurableDirs = durableMap

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	tlsSrc := substrate.NewTLSSource(caFile, "")
	conn, err := substrate.DialATEAPI(ateEndpoint, ateServerName, ateTokenFile, tlsSrc)
	if err != nil {
		return fmt.Errorf("dial ate-api-server: %w", err)
	}
	defer conn.Close()

	rec, err := refresh.New(cfg, conn, logger.With("component", "refresh"))
	if err != nil {
		return err
	}
	return rec.Run(ctx)
}

func runRefreshTag(args []string, logger *slog.Logger) error {
	cfg := tagrefresh.DefaultConfig()
	var (
		ateEndpoint      string
		ateServerName    string
		ateTokenFile     string
		routerURL        string
		routerServerName string
		caFile           string
		routerCertFile   string
		clusterDomain    string
		egressConfigFile string
		egressPresetsCSV string
		egressHostsCSV   string
		extraEnvPairs    envSliceFlag
		preflightSpecs   envSliceFlag
	)
	fs := flag.NewFlagSet("refresh-tag", flag.ContinueOnError)
	fs.StringVar(&ateEndpoint, "ate-api-endpoint", "api.ate-system.svc:443", "Substrate ate-api-server host:port")
	fs.StringVar(&ateServerName, "ate-api-server-name", "api.ate-system.svc", "TLS server name for ate-api-server")
	fs.StringVar(&ateTokenFile, "ate-api-token-file", "/var/run/ate/token", "Projected ServiceAccount token path")
	fs.StringVar(&routerURL, "router-url", "https://atenet-router.ate-system.svc:443", "Substrate atenet-router HTTPS URL")
	fs.StringVar(&routerServerName, "router-server-name", "atenet-router.ate-system.svc", "TLS server name for atenet-router")
	fs.StringVar(&caFile, "ca-file", "/var/run/router-ca/trust-bundle.pem", "Rotating servicedns CA trust bundle PEM path")
	fs.StringVar(&routerCertFile, "router-cert-file", "/var/run/router/credential-bundle.pem", "Rotating podidentity client certificate bundle PEM path")
	fs.StringVar(&cfg.Atespace, "atespace", cfg.Atespace, "Substrate atespace")
	fs.StringVar(&cfg.TemplatePrefix, "template-prefix", cfg.TemplatePrefix, "ActorTemplate name prefix for the base runtime template")
	fs.StringVar(&cfg.TagPrefix, "tag-prefix", cfg.TagPrefix, "Substrate Tag name prefix for incremental snapshots")
	fs.StringVar(&cfg.MaintActorPrefix, "maint-actor-prefix", cfg.MaintActorPrefix, "Actor name prefix for isolated maintenance/verify actors")
	fs.StringVar(&cfg.GitURL, "git-url", "", "Git repository URL polled for target revision (unless --revision is set)")
	fs.StringVar(&cfg.GitRef, "git-ref", cfg.GitRef, "Git branch or ref to track")
	fs.StringVar(&cfg.GitUsername, "git-username", cfg.GitUsername, "Git HTTP username when --git-token-file is set")
	fs.StringVar(&cfg.GitTokenFile, "git-token-file", "", "Optional path to a read-only git access token")
	fs.StringVar(&cfg.GitAppDir, "git-github-app-dir", "", "Optional directory holding a read-only GitHub App secret (client-id/app-id, installation-id, private-key)")
	fs.StringVar(&cfg.GitAppAPIURL, "git-github-api-url", "", "Optional GitHub API base URL for GitHub App revision polling")
	fs.StringVar(&cfg.Revision, "revision", "", "Optional explicit Git SHA override (skips git ls-remote)")
	fs.StringVar(&clusterDomain, "cluster-domain", "", "Optional Kubernetes cluster DNS domain (e.g. cluster.local) appended to short .svc hostnames in egress rules and extraEnv URLs")
	fs.StringVar(&egressConfigFile, "egress-config", "", "Optional YAML file defining maintenance actor egress presets, allowedHosts, and httpRules/httpsRules")
	fs.StringVar(&egressPresetsCSV, "egress-presets", "", "Comma-separated maintenance egress preset names")
	fs.StringVar(&egressHostsCSV, "egress-hosts", "", "Comma-separated extra maintenance TLS allowed hostnames")
	fs.Var(&extraEnvPairs, "extra-env", "Additional non-secret KEY=VALUE env var injected into POST /warm (repeatable)")
	fs.IntVar(&cfg.KeepTags, "keep-tags", cfg.KeepTags, "Number of verified ready tags to retain for rollback")
	fs.IntVar(&cfg.MaxChainDepth, "max-chain-depth", cfg.MaxChainDepth, "Maximum incremental generations before forcing a clean rebase from base template")
	fs.DurationVar(&cfg.MaxBaseAge, "max-base-age", cfg.MaxBaseAge, "Maximum age of an incremental lineage before clean rebase (0 disables)")
	fs.StringVar(&cfg.RebaseSchedule, "rebase-schedule", "", "Optional five-field cron schedule for a clean rebase, also with an unchanged revision (e.g. \"0 3 * * 0\"); the first run at or after each slot rebases")
	fs.StringVar(&cfg.RebaseTimezone, "rebase-timezone", cfg.RebaseTimezone, "IANA time zone of --rebase-schedule")
	fs.BoolVar(&cfg.Force, "force", false, "Run warm even if newest ready tag already matches target revision")
	fs.BoolVar(&cfg.ForceRebase, "force-rebase", false, "Force a clean rebase from the base template golden snapshot")
	fs.BoolVar(&cfg.SkipVerify, "skip-verify", false, "Promote the snapshot tag without the restore verification actor check")
	fs.DurationVar(&cfg.WarmTimeout, "warm-timeout", cfg.WarmTimeout, "Timeout for POST /warm execution inside maintenance actor")
	fs.DurationVar(&cfg.SuspendTimeout, "suspend-timeout", cfg.SuspendTimeout, "Timeout for SuspendActor checkpoint and CreateTag upload RPCs")
	fs.DurationVar(&cfg.TagWait, "tag-wait", cfg.TagWait, "Timeout waiting for Tag durable snapshot to reach COMPLETED")
	fs.DurationVar(&cfg.ScheduleTimeout, "schedule-timeout", cfg.ScheduleTimeout, "Timeout retrying ResumeActor while waiting for worker pool capacity")
	fs.BoolVar(&cfg.SkipWhenBusy, "skip-when-busy", false, "Skip the refresh, without starting a maintenance actor, while more than --max-idle-runners runner actors are active (also applies with --force)")
	fs.IntVar(&cfg.MaxIdleRunners, "max-idle-runners", cfg.MaxIdleRunners, "Active runner count at or below which --skip-when-busy treats the pool as idle (usually the warm standby count)")
	fs.StringVar(&cfg.RunnerActorPrefix, "runner-actor-prefix", "", "Actor name prefix counted by --skip-when-busy (empty counts every active actor except maintenance actors)")
	fs.StringVar(&cfg.ExcludeActorPrefix, "exclude-actor-prefix", "", "Actor name prefix that --skip-when-busy does not count although it matches --runner-actor-prefix")
	fs.DurationVar(&cfg.MaxTagAge, "max-tag-age", 0, "Refresh despite --skip-when-busy once the newest ready tag is this old (0 disables; a missing ready tag always refreshes)")
	fs.StringVar(&cfg.PoolNamespace, "pool-namespace", "", "Substrate WorkerPool namespace; with --pool-name and a Prometheus URL, --skip-when-busy counts the runners of all releases that share the pool")
	fs.StringVar(&cfg.PoolName, "pool-name", "", "Substrate WorkerPool name (see --pool-namespace)")
	fs.StringVar(&cfg.ColdQueuePromURL, "cold-queue-prom-url", "", "Optional Prometheus HTTP base URL for the pool-wide --skip-when-busy count (defaults to --preflight-prom-url)")
	fs.StringVar(&cfg.PreflightPromURL, "preflight-prom-url", "", "Optional Prometheus HTTP base URL queried by --preflight-check before starting a maintenance actor")
	fs.DurationVar(&cfg.PreflightTimeout, "preflight-timeout", cfg.PreflightTimeout, "Timeout for Prometheus pre-flight headroom checks and the pool-wide runner count")
	fs.Var(&preflightSpecs, "preflight-check", "Optional Prometheus pre-flight guard formatted as NAME=MIN_VALUE:PROMQL (repeatable); fails closed without starting an actor")
	if err := fs.Parse(args); err != nil {
		return err
	}

	extraEnv, err := parseEnvPairs(extraEnvPairs)
	if err != nil {
		return err
	}
	cfg.ExtraEnv = substrate.QualifyExtraEnv(extraEnv, clusterDomain)

	for _, spec := range preflightSpecs {
		chk, err := tagrefresh.ParsePreflightCheck(spec)
		if err != nil {
			return err
		}
		cfg.PreflightChecks = append(cfg.PreflightChecks, chk)
	}

	egressCfg, err := loadEgressConfig(egressConfigFile, splitCSV(egressPresetsCSV), splitCSV(egressHostsCSV))
	if err != nil {
		return err
	}
	if err := applyTagRefreshEgress(&cfg, egressCfg, clusterDomain); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	tlsSrc := substrate.NewTLSSource(caFile, routerCertFile)
	conn, err := substrate.DialATEAPI(ateEndpoint, ateServerName, ateTokenFile, tlsSrc)
	if err != nil {
		return fmt.Errorf("dial ate-api-server: %w", err)
	}
	defer conn.Close()

	rec, err := tagrefresh.New(cfg, conn, routerURL, tlsSrc.Config(routerServerName, true), logger.With("component", "tag-refresh"))
	if err != nil {
		return err
	}
	res, err := rec.Run(ctx)
	if err != nil {
		return err
	}
	logger.Info("refresh-tag finished",
		slog.Bool("skipped", res.Skipped),
		slog.String("reason", res.SkipReason),
		slog.String("tag", res.TagName),
		slog.Int("generation", res.Generation),
		slog.Bool("rebased", res.Rebased),
		slog.String("revision", res.Revision),
		slog.Duration("elapsed", res.TotalElapsed),
	)
	return nil
}

// applyTagRefreshEgress sets the egress rules of the maintenance actors. They always include the
// host of --git-url, like a github runner always reaches the server that it registers with.
func applyTagRefreshEgress(cfg *tagrefresh.Config, egress substrate.EgressConfig, clusterDomain string) error {
	egress = substrate.QualifyEgressConfig(egress, clusterDomain)
	gitHosts := tagrefresh.GitEgressHosts(cfg.GitURL)
	for i, host := range gitHosts {
		gitHosts[i] = substrate.QualifyClusterServiceHost(host, clusterDomain)
	}
	tlsHosts, err := substrate.ResolveTLSHosts(egress, gitHosts)
	if err != nil {
		return err
	}
	cfg.HTTPEgress = egress.HTTPRules
	cfg.HTTPSEgress = egress.HTTPSRules
	cfg.TLSHosts = tlsHosts
	return nil
}

func runCopySelf(args []string) error {
	if len(args) != 1 || strings.TrimSpace(args[0]) == "" {
		return errors.New("usage: ate-ci-runner copy-self <dest-path>")
	}
	exe, err := os.Executable()
	if err != nil {
		return fmt.Errorf("resolve executable: %w", err)
	}
	src, err := os.Open(exe)
	if err != nil {
		return fmt.Errorf("open %s: %w", exe, err)
	}
	defer src.Close()
	dst, err := os.OpenFile(args[0], os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
	if err != nil {
		return fmt.Errorf("create %s: %w", args[0], err)
	}
	if _, err := src.WriteTo(dst); err != nil {
		_ = dst.Close()
		return fmt.Errorf("copy binary: %w", err)
	}
	return dst.Close()
}

func loadEgressConfig(path string, presets, hosts []string) (substrate.EgressConfig, error) {
	var cfg substrate.EgressConfig
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return cfg, fmt.Errorf("read egress config %s: %w", path, err)
		}
		if err := yaml.Unmarshal(raw, &cfg); err != nil {
			return cfg, fmt.Errorf("parse egress config %s: %w", path, err)
		}
	}
	cfg.Presets = append(cfg.Presets, presets...)
	cfg.AllowedHosts = append(cfg.AllowedHosts, hosts...)
	return cfg, nil
}

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	return out
}
