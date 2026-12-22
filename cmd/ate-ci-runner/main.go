package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/jomcgi-org/ate-ci-runner/pkg/agent"
	"github.com/jomcgi-org/ate-ci-runner/pkg/controller"
	"github.com/jomcgi-org/ate-ci-runner/pkg/provider"
	"github.com/jomcgi-org/ate-ci-runner/pkg/provider/github"
	"github.com/jomcgi-org/ate-ci-runner/pkg/refresh"
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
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
	case "refresh":
		err = runRefresh(os.Args[2:], logger)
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
  ate-ci-runner serve    [flags]   Run the CI runner controller (bridges a CI provider to Substrate)
  ate-ci-runner agent    [flags]   Run the in-sandbox golden-snapshot actor entrypoint
  ate-ci-runner refresh  [flags]   Reconcile a seed OCI tag to a blue/green golden ActorTemplate
  ate-ci-runner version            Print version
`, version)
}

func runServe(args []string, logger *slog.Logger) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)

	var (
		providerName     = fs.String("provider", "github", "CI provider implementation (currently: github)")
		ghURL            = fs.String("github-url", "", "GitHub repository or organization URL for scale set registration")
		ghName           = fs.String("github-name", "", "GitHub Actions runner scale set name")
		ghGroup          = fs.String("github-runner-group", "default", "GitHub Actions runner group name")
		ghLabelsCSV      = fs.String("github-labels", "", "Comma-separated runner labels (defaults to --github-name)")
		ghSecretDir      = fs.String("github-secret-dir", "/var/run/ci-secret", "Directory holding GitHub App or PAT secret files")
		ghRunnerBinary   = fs.String("github-runner-binary", github.DefaultRunnerBinary, "Path to Runner.Listener inside the seed image")
		minRunners       = fs.Int("min-runners", 0, "Minimum warm idle runners")
		maxRunners       = fs.Int("max-runners", 4, "Maximum concurrent ephemeral runners")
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
		actorPrefix      = fs.String("actor-prefix", "ci-runner-", "Prefix for single-use ephemeral runner actors")
		dispatchMode     = fs.String("dispatch-mode", string(substrate.DispatchModeGeneric), "Actor dispatch contract: dispatch or run-jit")
		egressConfigFile = fs.String("egress-config", "", "Optional YAML file defining presets, allowedHosts, and httpRules")
		egressPresetsCSV = fs.String("egress-presets", "", "Comma-separated egress preset names (e.g. github-actions,bazel-bcr,oci-registries)")
		egressHostsCSV   = fs.String("egress-hosts", "", "Comma-separated extra TLS allowed hostnames")
		rbeEndpoint      = fs.String("rbe-endpoint", "", "Optional RBE gRPC endpoint passed to runners (e.g. grpc://nativelink.nativelink.svc.cluster.local:50051)")
		rbeService       = fs.String("rbe-http-host", "", "Optional in-cluster HTTP/h2c host:port added to actor EgressPolicy (e.g. nativelink.nativelink.svc.cluster.local:50051)")
		runnerWorkDir    = fs.String("runner-work-dir", "/tmp/runner-work", "Runner work directory inside the sandbox")
		metricsAddr      = fs.String("metrics-addr", ":9090", "Listen address for /healthz, /readyz, and /metrics")
		reapInterval     = fs.Duration("reap-interval", 30*time.Second, "Interval between background exited-actor sweeps")
		spawnTimeout     = fs.Duration("spawn-timeout", 60*time.Second, "Per-runner spawn timeout")
	)
	if err := fs.Parse(args); err != nil {
		return err
	}

	if *minRunners < 0 || *maxRunners < 1 || *minRunners > *maxRunners {
		return errors.New("invalid min-runners / max-runners bounds")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	metrics := controller.NewMetrics(*poolNamespace, *poolName)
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

	var prov provider.Provider
	switch *providerName {
	case "github":
		var err error
		prov, err = github.New(github.Config{
			RegistrationURL: *ghURL,
			ScaleSetName:    *ghName,
			RunnerGroup:     *ghGroup,
			Labels:          splitCSV(*ghLabelsCSV),
			SecretDir:       *ghSecretDir,
			RunnerBinary:    *ghRunnerBinary,
			RunnerWorkDir:   *runnerWorkDir,
			Version:         version,
		}, logger.With("provider", "github"), metrics.SetReady)
		if err != nil {
			return err
		}
	default:
		return fmt.Errorf("unsupported provider %q (supported: github)", *providerName)
	}

	egressCfg, err := loadEgressConfig(*egressConfigFile, splitCSV(*egressPresetsCSV), splitCSV(*egressHostsCSV), *rbeService)
	if err != nil {
		return err
	}
	tlsHosts, err := substrate.ResolveTLSHosts(egressCfg, prov.DefaultEgressHosts())
	if err != nil {
		return err
	}
	logger.Info("resolved actor egress policy",
		slog.Int("tls_hosts", len(tlsHosts)),
		slog.Int("http_rules", len(egressCfg.HTTPRules)),
	)

	tlsSrc := substrate.NewTLSSource(*caFile, *routerCertFile)
	conn, err := substrate.DialATEAPI(*ateEndpoint, *ateServerName, *ateTokenFile, tlsSrc)
	if err != nil {
		return fmt.Errorf("dial ate-api-server: %w", err)
	}
	defer conn.Close()

	rt := substrate.NewClient(conn, *routerURL, tlsSrc.Config(*routerServerName, true), substrate.ClientConfig{
		Atespace:     *atespace,
		TemplatePref: *templatePrefix,
		ActorPrefix:  *actorPrefix,
		DispatchMode: substrate.DispatchMode(*dispatchMode),
		HTTPEgress:   egressCfg.HTTPRules,
		TLSHosts:     tlsHosts,
		RBEEndpoint:  *rbeEndpoint,
	}, logger.With("component", "substrate"))

	ctrl := controller.New(controller.Config{
		MinRunners:       *minRunners,
		MaxRunners:       *maxRunners,
		RunnersPerWorker: *runnersPerWorker,
		ActorPrefix:      *actorPrefix,
		SpawnTimeout:     *spawnTimeout,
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
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					sweepCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
					ctrl.Reap(sweepCtx)
					cancel()
				}
			}
		}()
	}

	return prov.Run(ctx, *maxRunners, ctrl)
}

func runAgent(args []string, logger *slog.Logger) error {
	cfg := agent.DefaultConfig()
	fs := flag.NewFlagSet("agent", flag.ContinueOnError)
	fs.StringVar(&cfg.ListenAddr, "listen", cfg.ListenAddr, "Listen address for /healthz and /dispatch")
	fs.StringVar(&cfg.WorkspaceDir, "workspace", cfg.WorkspaceDir, "Workspace directory for warmup command")
	fs.StringVar(&cfg.WarmupCmd, "warmup-cmd", os.Getenv("WARMUP_CMD"), "Optional shell command executed once before serving /healthz")
	fs.StringVar(&cfg.RunnerBinary, "runner-binary", cfg.RunnerBinary, "Default runner binary for /run-jit compatibility")
	fs.StringVar(&cfg.RunnerDir, "runner-dir", cfg.RunnerDir, "Default runner directory for /run-jit compatibility")
	fs.StringVar(&cfg.EgressMITMCA, "egress-ca", cfg.EgressMITMCA, "Substrate egress-mitm CA path")
	fs.StringVar(&cfg.MetaFile, "meta-file", cfg.MetaFile, "Optional JSON metadata file reported by /healthz")
	if err := fs.Parse(args); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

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
			return nil, fmt.Errorf("invalid --env %q (want KEY=VALUE)", item)
		}
		out[k] = v
	}
	return out, nil
}

func runRefresh(args []string, logger *slog.Logger) error {
	cfg := refresh.DefaultConfig()
	var commandCSV string
	var envPairs envSliceFlag
	fs := flag.NewFlagSet("refresh", flag.ContinueOnError)
	fs.StringVar(&cfg.ATEBin, "ate-bin", cfg.ATEBin, "Path to kubectl-ate binary")
	fs.StringVar(&cfg.ATEEndpoint, "ate-endpoint", cfg.ATEEndpoint, "Substrate ate-api-server host:port")
	fs.StringVar(&cfg.ATETokenFile, "ate-token-file", cfg.ATETokenFile, "Projected ServiceAccount token path")
	fs.StringVar(&cfg.DockerConfigFile, "docker-config-file", cfg.DockerConfigFile, "Optional dockerconfigjson path for private registries")
	fs.StringVar(&cfg.RegistryHost, "registry", cfg.RegistryHost, "OCI registry host")
	fs.StringVar(&cfg.ImageRepo, "image-repo", cfg.ImageRepo, "OCI repository path (e.g. org/repo/seed)")
	fs.StringVar(&cfg.ImageTag, "image-tag", cfg.ImageTag, "Mutable OCI tag to track")
	fs.StringVar(&cfg.Atespace, "atespace", cfg.Atespace, "Substrate atespace")
	fs.StringVar(&cfg.WorkloadLabel, "workload", cfg.WorkloadLabel, "WorkerPool workload label")
	fs.StringVar(&cfg.TemplatePrefix, "template-prefix", cfg.TemplatePrefix, "Prefix for managed ActorTemplates")
	fs.StringVar(&cfg.GoldenTemplatePrefix, "golden-template-prefix", cfg.GoldenTemplatePrefix, "Prefix for golden-snapshot ActorTemplates")
	fs.StringVar(&cfg.BridgeEditor, "bridge-editor", cfg.BridgeEditor, "Principal granted editor access on atespace (optional)")
	fs.StringVar(&commandCSV, "command", "", "Comma-separated container command override")
	fs.Var(&envPairs, "env", "Container environment variable KEY=VALUE passed into the golden-snapshot ActorTemplate (repeatable)")
	fs.IntVar(&cfg.CPUMillicores, "cpu-millicores", cfg.CPUMillicores, "Actor CPU limit in millicores")
	fs.Int64Var(&cfg.MemoryBytes, "memory-bytes", cfg.MemoryBytes, "Actor memory limit in bytes")
	fs.IntVar(&cfg.WakeupProbeTimeoutS, "wakeup-timeout-seconds", cfg.WakeupProbeTimeoutS, "Golden snapshot wakeupProbe timeout")
	fs.BoolVar(&cfg.RequireImage, "require-image", cfg.RequireImage, "Fail if the seed tag returns 404")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if commandCSV != "" {
		cfg.ContainerCommand = splitCSV(commandCSV)
	}
	envMap, err := parseEnvPairs(envPairs)
	if err != nil {
		return err
	}
	cfg.ContainerEnv = envMap
	if cfg.ImageRepo == "" {
		return errors.New("--image-repo is required")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	rec := refresh.New(cfg, logger.With("component", "refresh"))
	return rec.Run(ctx)
}

func loadEgressConfig(path string, presets, hosts []string, rbeHostPort string) (substrate.EgressConfig, error) {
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
	if strings.TrimSpace(rbeHostPort) != "" {
		host, portStr, ok := strings.Cut(strings.TrimSpace(rbeHostPort), ":")
		if !ok || host == "" {
			return cfg, fmt.Errorf("invalid --rbe-http-host %q (want host:port)", rbeHostPort)
		}
		port, err := strconv.Atoi(portStr)
		if err != nil || port <= 0 || port > 65535 {
			return cfg, fmt.Errorf("invalid port in --rbe-http-host %q", rbeHostPort)
		}
		cfg.HTTPRules = append(cfg.HTTPRules, substrate.HTTPEgressRule{
			Hostnames: []string{host},
			Ports:     []int32{int32(port)},
		})
	}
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
