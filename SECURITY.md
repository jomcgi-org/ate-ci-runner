# Security & Trust Boundaries

`ate-ci-runner` is designed for running untrusted CI workloads (such as pull requests) inside strong per-job sandboxes with minimal cluster privileges and verifiable supply-chain provenance.

## Trust boundary architecture

```
┌───────────────────────────────────────────────────────────────────────┐
│  Controller Pod (ate-system)                                          │
│  - Holds long-lived CI credentials (e.g. GitHub App private key)      │
│  - Zero Kubernetes API RBAC (automountServiceAccountToken: false)     │
│  - Talks only to: CI API, ate-api-server (gRPC), atenet-router (mTLS) │
└───────────────────────────────┬───────────────────────────────────────┘
                                │ Single-use Bootstrap (e.g. JIT token)
                                │ over mTLS atenet-router (/dispatch)
                                ▼
┌───────────────────────────────────────────────────────────────────────┐
│  Ephemeral Runner Actor (gVisor Systrap sandbox, 1 job = 1 actor)     │
│  - Restored from immutable golden memory snapshot (~500ms)            │
│  - Never sees GitHub App key or cluster API credentials               │
│  - Worker pod: automountServiceAccountToken: false                    │
│  - Default-deny per-actor Substrate EgressPolicy (explicit allowlist) │
│  - Deleted immediately on job completion or process exit              │
└───────────────────────────────────────────────────────────────────────┘
```

## Privilege inventory

- **Controller (`ate-ci-runner serve`)**:
  - `runAsNonRoot: true`, `UID/GID 65532`, `readOnlyRootFilesystem: true`, `capabilities.drop: [ALL]`, `seccompProfile: RuntimeDefault`.
  - `automountServiceAccountToken: false` — requires **no Kubernetes `Role` or `ClusterRole`**.
  - Uses projected `serviceAccountToken` scoped solely to `api.ate-system.svc` and rotating `podCertificate` (`podidentity.podcert.ate.dev/identity`) for `atenet-router`.
- **Seed refresher (`ate-ci-runner refresh`, optional CronJob)**:
  - Same hardened pod security context (`runAsNonRoot`, read-only rootfs, dropped capabilities).
  - Resolves seed image tags to immutable `sha256` digests before creating `ActorTemplate` objects.
- **Worker pods (`WorkerPool`, optional)**:
  - `automountServiceAccountToken: false`.
  - Optional Cilium `CiliumNetworkPolicy` restricts ingress to `atenet-router:8443` and egress to `atenet-egress:8443`.

## Verifying published artifacts

Every tagged release builds and signs both the multi-arch distroless OCI image (`ko`) and the OCI Helm chart (`helm push`) from GitHub Actions with Sigstore keyless signing, SLSA Build Provenance, and an SPDX SBOM attached as OCI referrers:

```bash
# Verify SLSA provenance and SPDX SBOM via GitHub CLI
gh attestation verify oci://ghcr.io/jomcgi-org/ate-ci-runner@sha256:<digest> \
  --owner jomcgi-org

gh attestation verify oci://ghcr.io/jomcgi-org/ate-ci-runner/charts/ate-ci-runner@sha256:<digest> \
  --owner jomcgi-org

# Verify Sigstore keyless signature via cosign
cosign verify \
  --certificate-identity-regexp='https://github.com/jomcgi-org/ate-ci-runner/.github/workflows/release.yml@refs/tags/v.*' \
  --certificate-oidc-issuer='https://token.actions.githubusercontent.com' \
  ghcr.io/jomcgi-org/ate-ci-runner@sha256:<digest>
```

## Reporting vulnerabilities

Please report security issues privately via GitHub Security Advisories on `jomcgi-org/ate-ci-runner`.
