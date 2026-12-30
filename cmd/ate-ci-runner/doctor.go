package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jomcgi-org/ate-ci-runner/pkg/doctor"
	"github.com/jomcgi-org/ate-ci-runner/pkg/k8s"
	"github.com/jomcgi-org/ate-ci-runner/pkg/provider/github"
	"github.com/jomcgi-org/ate-ci-runner/pkg/remote"
	"github.com/jomcgi-org/ate-ci-runner/pkg/substrate"
)

var errChecksFailed = errors.New("one or more checks failed")

// runDoctor writes the report to stdout. It returns errChecksFailed if a check failed, and
// any other error if the checks could not run.
func runDoctor(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("doctor", flag.ContinueOnError)
	var remoteCfg remote.Config
	remoteAuthFlags(fs, &remoteCfg)
	var (
		format           = fs.String("format", "text", "Report format: text or json")
		timeout          = fs.Duration("timeout", 15*time.Second, "Timeout per check (checks run concurrently)")
		providerName     = fs.String("provider", "github", "CI provider implementation (github, webhook, or remote)")
		ghURL            = fs.String("github-url", "", "GitHub repository or organization URL for scale set registration")
		ghName           = fs.String("github-name", "", "GitHub Actions runner scale set name")
		ghGroup          = fs.String("github-runner-group", "default", "GitHub Actions runner group name")
		ghLabelsCSV      = fs.String("github-labels", "", "Comma-separated runner labels (defaults to --github-name)")
		ghSecretDir      = fs.String("github-secret-dir", "/var/run/ci-secret", "Directory holding provider secret files")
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
		clusterDomain    = fs.String("cluster-domain", "", "Optional Kubernetes cluster DNS domain appended to short .svc hostnames in egress rules")
		egressConfigFile = fs.String("egress-config", "", "Optional YAML file defining presets, extraPresets, allowedHosts, and httpRules")
		egressPresetsCSV = fs.String("egress-presets", "", "Comma-separated egress preset names")
		egressHostsCSV   = fs.String("egress-hosts", "", "Comma-separated extra TLS allowed hostnames")
		protectBusyPods  = fs.Bool("protect-busy-pods", false, "Also check that the ServiceAccount may list the WorkerPool pods")
		poolNamespace    = fs.String("pool-namespace", "substrate-ci-runners", "Substrate WorkerPool namespace")
		poolName         = fs.String("pool-name", "ci-runners", "Substrate WorkerPool name")
		k8sAPIURL        = fs.String("k8s-api-url", "", "Optional Kubernetes API server base URL (defaults to in-cluster KUBERNETES_SERVICE_HOST:PORT)")
		k8sTokenFile     = fs.String("k8s-token-file", "/var/run/k8s/token", "Projected Kubernetes ServiceAccount token file")
		k8sCAFile        = fs.String("k8s-ca-file", "/var/run/k8s/ca.crt", "Kubernetes API server CA bundle PEM path")
	)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *format != "text" && *format != "json" {
		return fmt.Errorf("invalid --format %q (want text or json)", *format)
	}

	var providerCheck doctor.Check
	egress := doctor.EgressOptions{
		Load: func() (substrate.EgressConfig, error) {
			return loadEgressConfig(*egressConfigFile, splitCSV(*egressPresetsCSV), splitCSV(*egressHostsCSV))
		},
		ClusterDomain: *clusterDomain,
	}
	switch *providerName {
	case "github":
		ghCfg := github.Config{
			RegistrationURL: *ghURL,
			ScaleSetName:    *ghName,
			RunnerGroup:     *ghGroup,
			Labels:          splitCSV(*ghLabelsCSV),
			SecretDir:       *ghSecretDir,
			Version:         version,
		}
		providerCheck = doctor.GitHubProvider(ghCfg)
		egress.ProviderHosts = ghCfg.EgressHosts()
		egress.SharedRunnerGroup = ghCfg.UsesOrgDefaultRunnerGroup()
	case "webhook":
		providerCheck = doctor.WebhookProvider(*ghSecretDir)
	case "remote":
		remoteCfg.SecretDir = *ghSecretDir
		providerCheck = doctor.RemoteProvider(remoteCfg)
	default:
		return fmt.Errorf("unsupported provider %q (supported: github, webhook, remote)", *providerName)
	}

	connectSubstrate := func() (doctor.SeedSource, func(), error) {
		conn, err := substrate.DialATEAPI(*ateEndpoint, *ateServerName, *ateTokenFile, substrate.NewTLSSource(*caFile, ""))
		if err != nil {
			return nil, nil, fmt.Errorf("dial ate-api-server: %w", err)
		}
		client, err := substrate.NewClient(conn, *routerURL, nil, substrate.ClientConfig{
			Atespace:     *atespace,
			TemplatePref: *templatePrefix,
			TagPrefix:    *tagPrefix,
			ActorPrefix:  "unused",
			// This client only reads templates and tags. The router has its own check.
			AllowInsecureRouter: true,
		}, nil)
		if err != nil {
			_ = conn.Close()
			return nil, nil, err
		}
		return client, func() { _ = conn.Close() }, nil
	}

	checks := []doctor.Check{
		providerCheck,
		doctor.Egress(egress),
		doctor.ControlPlane(*ateEndpoint, connectSubstrate, *tagPrefix, time.Now),
		doctor.Router(doctor.RouterOptions{
			URL:        *routerURL,
			ServerName: *routerServerName,
			CAFile:     *caFile,
			CertFile:   *routerCertFile,
		}),
	}
	if *protectBusyPods {
		checks = append(checks, doctor.Kubernetes(func() (doctor.PodCounter, error) {
			return k8s.NewPodProtector(k8s.PodProtectorConfig{
				APIBaseURL: *k8sAPIURL,
				Namespace:  *poolNamespace,
				PoolName:   *poolName,
				TokenFile:  *k8sTokenFile,
				CAFile:     *k8sCAFile,
			})
		}, *poolNamespace, *poolName))
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	report := doctor.Run(ctx, *timeout, checks)
	if err := report.Write(stdout, *format); err != nil {
		return err
	}
	if !report.OK {
		return errChecksFailed
	}
	return nil
}

func runCleanupScaleSet(args []string, logger *slog.Logger) error {
	fs := flag.NewFlagSet("cleanup-scaleset", flag.ContinueOnError)
	var (
		ghURL       = fs.String("github-url", "", "GitHub repository or organization URL of the scale set")
		ghName      = fs.String("github-name", "", "GitHub Actions runner scale set name to delete")
		ghGroup     = fs.String("github-runner-group", "default", "GitHub Actions runner group name")
		ghSecretDir = fs.String("github-secret-dir", "/var/run/ci-secret", "Directory holding provider secret files")
	)
	if err := fs.Parse(args); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	prov, err := github.New(github.Config{
		RegistrationURL: *ghURL,
		ScaleSetName:    *ghName,
		RunnerGroup:     *ghGroup,
		SecretDir:       *ghSecretDir,
		Version:         version,
	}, logger.With("provider", "github"), nil)
	if err != nil {
		return err
	}
	return prov.DeleteScaleSet(ctx)
}
