{{- define "ate-ci-runner.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "ate-ci-runner.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
CronJob names have a 52-character Kubernetes limit (63 minus 11-char job timestamp suffix).
Truncates cleanly with a 6-char sha256 hash when fullname + suffix exceeds 52 characters.
*/}}
{{- define "ate-ci-runner.cronjobName" -}}
{{- $base := include "ate-ci-runner.fullname" .ctx -}}
{{- $full := printf "%s-%s" $base .suffix -}}
{{- if le (len $full) 52 -}}
{{- $full -}}
{{- else -}}
{{- $hash := sha256sum $full | trunc 6 -}}
{{- $prefixLen := sub (sub 52 (len .suffix)) 8 -}}
{{- printf "%s-%s-%s" ($base | trunc (int $prefixLen) | trimSuffix "-") $hash .suffix -}}
{{- end -}}
{{- end -}}

{{- define "ate-ci-runner.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/name: {{ include "ate-ci-runner.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "ate-ci-runner.selectorLabels" -}}
app.kubernetes.io/name: {{ include "ate-ci-runner.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "ate-ci-runner.controllerSelectorLabels" -}}
{{ include "ate-ci-runner.selectorLabels" . }}
app.kubernetes.io/component: controller
{{- end -}}

{{- define "ate-ci-runner.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "ate-ci-runner.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "ate-ci-runner.workerServiceAccountName" -}}
{{- if .Values.workerPool.serviceAccountName -}}
{{- .Values.workerPool.serviceAccountName -}}
{{- else -}}
{{- printf "%s-worker" .Values.workerPool.name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/* Release-scoped defaults prevent cross-release collisions in a shared cluster. */}}
{{- define "ate-ci-runner.atespace" -}}
{{- default (include "ate-ci-runner.fullname" .) .Values.substrate.atespace -}}
{{- end -}}

{{- define "ate-ci-runner.templatePrefix" -}}
{{- if .Values.substrate.templatePrefix -}}
{{- .Values.substrate.templatePrefix -}}
{{- else -}}
{{- printf "%s-gs-" (include "ate-ci-runner.fullname" .) -}}
{{- end -}}
{{- end -}}

{{- define "ate-ci-runner.actorPrefix" -}}
{{- if .Values.substrate.actorPrefix -}}
{{- .Values.substrate.actorPrefix -}}
{{- else -}}
{{- printf "%s-" (include "ate-ci-runner.fullname" .) -}}
{{- end -}}
{{- end -}}

{{- define "ate-ci-runner.goldenTemplatePrefix" -}}
{{- if .Values.seedRefresh.goldenTemplatePrefix -}}
{{- .Values.seedRefresh.goldenTemplatePrefix -}}
{{- else -}}
{{- include "ate-ci-runner.templatePrefix" . -}}
{{- end -}}
{{- end -}}

{{- define "ate-ci-runner.tagPrefix" -}}
{{- if .Values.tagRefresh.tagPrefix -}}
{{- .Values.tagRefresh.tagPrefix -}}
{{- else if .Values.substrate.tagPrefix -}}
{{- .Values.substrate.tagPrefix -}}
{{- else if .Values.tagRefresh.enabled -}}
{{- printf "%s-t-" (include "ate-ci-runner.fullname" .) -}}
{{- else -}}
{{- "" -}}
{{- end -}}
{{- end -}}

{{- define "ate-ci-runner.tagRefreshServiceAccountName" -}}
{{- if .Values.tagRefresh.serviceAccountName -}}
{{- .Values.tagRefresh.serviceAccountName -}}
{{- else -}}
{{- printf "%s-tag-refresh" (include "ate-ci-runner.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/*
HTTP API of the webhook or remote provider as YAML, or empty for a provider without one:
  name:    provider type and port name
  port:    listen port
  service: values of the Service, only if the Service exposes the API
  ingress: network policy peers, only if the network policy opens the port
*/}}
{{- define "ate-ci-runner.httpAPI" -}}
{{- $type := .Values.provider.type -}}
{{- if has $type (list "webhook" "remote") -}}
{{- $cfg := index .Values.provider $type -}}
{{- $api := dict "name" $type "port" (int $cfg.port) -}}
{{- $peers := index .Values.networkPolicy (printf "%sIngress" $type) -}}
{{- $loopback := and (eq $type "remote") (or (hasPrefix "127." $cfg.host) (eq "::1" $cfg.host)) -}}
{{- if and $cfg.service.enabled (not $loopback) -}}
{{- $_ := set $api "service" $cfg.service -}}
{{- end -}}
{{- /* Without credentials, open the port only for peers that the values name. */ -}}
{{- $closed := and (eq $type "remote") $cfg.allowUnauthenticated (not (or $peers.namespaceSelector $peers.podSelector)) -}}
{{- if not (or $loopback $closed) -}}
{{- $_ := set $api "ingress" $peers -}}
{{- end -}}
{{- toYaml $api -}}
{{- end -}}
{{- end -}}

{{/* Non-empty when the provider needs provider.existingSecret. */}}
{{- define "ate-ci-runner.needsProviderSecret" -}}
{{- $remote := .Values.provider.remote -}}
{{- if not (and (eq .Values.provider.type "remote") (or $remote.allowUnauthenticated (($remote.auth).oidc).issuer)) -}}
true
{{- end -}}
{{- end -}}

{{/* Per-user authentication flags of the remote provider, for the controller and doctor. */}}
{{- define "ate-ci-runner.remoteAuthArgs" -}}
{{- $auth := default dict .Values.provider.remote.auth -}}
{{- $oidc := default dict $auth.oidc -}}
{{- if and $auth.identityHeader $oidc.issuer -}}
{{- fail "provider.remote.auth.identityHeader and provider.remote.auth.oidc.issuer are mutually exclusive" -}}
{{- end -}}
{{- if and $oidc.issuer (not $oidc.audience) -}}
{{- fail "provider.remote.auth.oidc.issuer requires provider.remote.auth.oidc.audience" -}}
{{- end -}}
{{- if and $oidc.issuer .Values.provider.remote.allowUnauthenticated -}}
{{- fail "provider.remote.auth.oidc.issuer cannot be combined with provider.remote.allowUnauthenticated" -}}
{{- end -}}
{{- if and $oidc.useSubstrateCA $oidc.caConfigMap -}}
{{- fail "provider.remote.auth.oidc.useSubstrateCA and provider.remote.auth.oidc.caConfigMap are mutually exclusive" -}}
{{- end -}}
{{- if and $oidc.useSubstrateCA (not $oidc.issuer) -}}
{{- fail "provider.remote.auth.oidc.useSubstrateCA requires provider.remote.auth.oidc.issuer" -}}
{{- end -}}
{{- $args := list -}}
{{- range $flag, $value := dict
  "identity-header" $auth.identityHeader
  "groups-header" $auth.groupsHeader
  "oidc-issuer" $oidc.issuer
  "oidc-audience" $oidc.audience
  "oidc-jwks-url" $oidc.jwksUrl
  "oidc-user-claim" $oidc.userClaim
  "oidc-groups-claim" $oidc.groupsClaim
-}}
{{- if not (kindIs "invalid" $value) -}}
{{- if not (kindIs "string" $value) -}}
{{- fail (printf "provider.remote.auth: %s must be a string (use --set-string)" $flag) -}}
{{- end -}}
{{- if $value -}}
{{- $args = append $args (printf "--remote-%s=%s" $flag $value) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if not (kindIs "invalid" $oidc.caConfigMap) -}}
{{- if not (kindIs "string" $oidc.caConfigMap) -}}
{{- fail "provider.remote.auth.oidc.caConfigMap must be a string" -}}
{{- end -}}
{{- if $oidc.caConfigMap -}}
{{- $caKey := default "ca.crt" $oidc.caKey -}}
{{- if not (kindIs "string" $caKey) -}}
{{- fail "provider.remote.auth.oidc.caKey must be a string" -}}
{{- end -}}
{{- $args = append $args (printf "--remote-oidc-ca-file=/var/run/oidc-ca/%s" $caKey) -}}
{{- end -}}
{{- end -}}
{{- if $oidc.useSubstrateCA -}}
{{- $args = append $args "--remote-oidc-ca-file=/var/run/router-ca/trust-bundle.pem" -}}
{{- end -}}
{{- range $flag, $names := dict
  "allowed-users" $auth.allowedUsers
  "allowed-groups" $auth.allowedGroups
  "admin-users" $auth.adminUsers
  "admin-groups" $auth.adminGroups
-}}
{{- if $names -}}
{{- range $names -}}
{{- if contains "," (toString .) -}}
{{- fail (printf "provider.remote.auth: the name %q must not contain a comma" (toString .)) -}}
{{- end -}}
{{- end -}}
{{- $args = append $args (printf "--remote-%s=%s" $flag (join "," $names)) -}}
{{- end -}}
{{- end -}}
{{- range $args }}
- {{ . | quote }}
{{- end -}}
{{- end -}}

{{/*
Where the controller fetches the OIDC signing keys from, as YAML. Empty without OIDC.
  host, port:   only for a host outside the cluster; toFQDNs cannot match one inside the cluster
  substrateIDP: true with useSubstrateCA
  clusterHost:  only with useSubstrateCA, for a host inside the cluster
  clusterFQDN:  only if clusterHost is a short .svc name
*/}}
{{- define "ate-ci-runner.oidcEgress" -}}
{{- $oidc := default dict (.Values.provider.remote.auth).oidc -}}
{{- if and (eq .Values.provider.type "remote") $oidc.issuer -}}
{{- $address := (urlParse (default $oidc.issuer $oidc.jwksUrl)).host | lower -}}
{{- $port := regexFind ":[0-9]+$" $address -}}
{{- $host := trimSuffix $port $address -}}
{{- $clusterDomain := default "cluster.local" .Values.substrate.clusterDomain -}}
{{- $internal := or (hasSuffix ".svc" $host) (hasSuffix ".svc.cluster.local" $host) (hasSuffix (printf ".svc.%s" $clusterDomain) $host) -}}
{{- if not (or $internal (eq $host "localhost") (regexMatch "^([0-9.]+|\\[.*\\])$" $host)) -}}
host: {{ $host | quote }}
port: {{ default "443" (trimPrefix ":" $port) | quote }}
{{- end }}
{{- if $oidc.useSubstrateCA }}
substrateIDP: true
{{- if $internal }}
clusterHost: {{ $host | quote }}
{{- if hasSuffix ".svc" $host }}
clusterFQDN: {{ printf "%s.%s" $host $clusterDomain | quote }}
{{- end }}
{{- end }}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* Non-empty when the refresh trigger is enabled; validates its settings. */}}
{{- define "ate-ci-runner.triggerEnabled" -}}
{{- if and .Values.trigger .Values.trigger.enabled -}}
{{- if not (or .Values.tagRefresh.enabled .Values.seedRefresh.enabled) -}}
{{- fail "trigger.enabled requires tagRefresh.enabled or seedRefresh.enabled" -}}
{{- end -}}
{{- $port := splitList ":" (required "trigger.addr is required when trigger.enabled=true" .Values.trigger.addr) | last | int -}}
{{- $api := include "ate-ci-runner.httpAPI" . | fromYaml -}}
{{- if and (not .Values.trigger.standalone) (or (eq $port (int .Values.metrics.port)) (and $api (eq $port (int $api.port)))) -}}
{{- fail (printf "trigger.addr port %d is already used by the metrics or %s listener" $port (default "provider" $api.name)) -}}
{{- end -}}
true
{{- end -}}
{{- end -}}

{{/* Non-empty when the refresh trigger runs in its own pod instead of the controller. */}}
{{- define "ate-ci-runner.triggerStandalone" -}}
{{- if and (include "ate-ci-runner.triggerEnabled" .) .Values.trigger.standalone -}}
{{- if eq (include "ate-ci-runner.serviceAccountName" .) (include "ate-ci-runner.triggerName" .) -}}
{{- fail (printf "serviceAccount.name (%s) must not match the standalone trigger ServiceAccount name" (include "ate-ci-runner.serviceAccountName" .)) -}}
{{- end -}}
true
{{- end -}}
{{- end -}}

{{/*
Name of the standalone trigger objects: <fullname>-trigger. A StatefulSet name has the same
52-character limit as a CronJob, because its pods get the label <name>-<10-character revision>.
*/}}
{{- define "ate-ci-runner.triggerName" -}}
{{- include "ate-ci-runner.cronjobName" (dict "ctx" . "suffix" "trigger") -}}
{{- end -}}

{{/* Non-empty when the controller is a StatefulSet, whose pod is always <fullname>-0. */}}
{{- define "ate-ci-runner.controllerStatefulSet" -}}
{{- if and (eq .Values.provider.type "remote") .Values.provider.remote.statefulSet -}}
{{- if gt (len (include "ate-ci-runner.fullname" .)) 52 -}}
{{- fail "provider.remote.statefulSet requires a full name of at most 52 characters; set fullnameOverride" -}}
{{- end -}}
true
{{- end -}}
{{- end -}}

{{/* Dedicated headless governing Service for StatefulSet mode (<= 61 chars since fullname <= 52). */}}
{{- define "ate-ci-runner.controllerHeadlessServiceName" -}}
{{- printf "%s-headless" (include "ate-ci-runner.fullname" .) -}}
{{- end -}}

{{/* Non-empty when the controller needs a Kubernetes API token. */}}
{{- define "ate-ci-runner.needsKubeAPI" -}}
{{- $trigger := include "ate-ci-runner.triggerEnabled" . -}}
{{- if or .Values.workerPool.protectBusyPods (and $trigger (not .Values.trigger.standalone)) -}}
true
{{- end -}}
{{- end -}}

{{- define "ate-ci-runner.image" -}}
{{- if .Values.image.digest -}}
{{- printf "%s@%s" .Values.image.repository .Values.image.digest -}}
{{- else -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) -}}
{{- end -}}
{{- end -}}

{{/* Parse a Kubernetes CPU quantity string ("500m", "2", "1.5") into millicores. */}}
{{- define "ate-ci-runner.cpuToMillis" -}}
{{- $s := toString . | trim -}}
{{- if hasSuffix "m" $s -}}
{{- trimSuffix "m" $s | int64 -}}
{{- else -}}
{{- round (mulf (float64 $s) 1000) 0 | int64 -}}
{{- end -}}
{{- end -}}

{{/* Parse a Kubernetes memory quantity string ("512Mi", "4Gi", "1.5Gi", "2G") into MiB. */}}
{{- define "ate-ci-runner.memToMi" -}}
{{- $s := toString . | trim -}}
{{- if hasSuffix "Ti" $s -}}
{{- round (mulf (float64 (trimSuffix "Ti" $s)) 1048576) 0 | int64 -}}
{{- else if hasSuffix "Gi" $s -}}
{{- round (mulf (float64 (trimSuffix "Gi" $s)) 1024) 0 | int64 -}}
{{- else if hasSuffix "Mi" $s -}}
{{- round (float64 (trimSuffix "Mi" $s)) 0 | int64 -}}
{{- else if hasSuffix "Ki" $s -}}
{{- ceil (divf (float64 (trimSuffix "Ki" $s)) 1024) | int64 -}}
{{- else if hasSuffix "G" $s -}}
{{- ceil (mulf (float64 (trimSuffix "G" $s)) 953.674) | int64 -}}
{{- else if hasSuffix "M" $s -}}
{{- ceil (mulf (float64 (trimSuffix "M" $s)) 0.953674) | int64 -}}
{{- else -}}
{{- ceil (divf (float64 $s) 1048576) | int64 -}}
{{- end -}}
{{- end -}}

{{/* Auto-derive WorkerPool pod CPU limit: perWorker * runners.cpu + 1 core headroom. */}}
{{- define "ate-ci-runner.workerCPULimit" -}}
{{- if and .Values.workerPool.resources .Values.workerPool.resources.limits .Values.workerPool.resources.limits.cpu -}}
{{- .Values.workerPool.resources.limits.cpu -}}
{{- else -}}
{{- $per := max 1 (int .Values.runners.perWorker) -}}
{{- $runnerM := include "ate-ci-runner.cpuToMillis" .Values.runners.cpu | int64 -}}
{{- $totalM := add (mul $per $runnerM) 1000 -}}
{{- if eq (mod $totalM 1000) 0 -}}
{{- printf "%d" (div $totalM 1000) -}}
{{- else -}}
{{- printf "%dm" $totalM -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* Auto-derive WorkerPool pod memory limit: perWorker * runners.memory + 2Gi headroom. */}}
{{- define "ate-ci-runner.workerMemoryLimit" -}}
{{- if and .Values.workerPool.resources .Values.workerPool.resources.limits .Values.workerPool.resources.limits.memory -}}
{{- .Values.workerPool.resources.limits.memory -}}
{{- else -}}
{{- $per := max 1 (int .Values.runners.perWorker) -}}
{{- $runnerMi := include "ate-ci-runner.memToMi" .Values.runners.memory | int64 -}}
{{- $totalMi := add (mul $per $runnerMi) 2048 -}}
{{- if eq (mod $totalMi 1024) 0 -}}
{{- printf "%dGi" (div $totalMi 1024) -}}
{{- else -}}
{{- printf "%dMi" $totalMi -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* Auto-derive HPA minReplicas from runners.warmWorkers unless overridden. */}}
{{- define "ate-ci-runner.hpaMinReplicas" -}}
{{- if not (kindIs "invalid" .Values.hpa.minReplicas) -}}
{{- int .Values.hpa.minReplicas -}}
{{- else -}}
{{- int .Values.runners.warmWorkers -}}
{{- end -}}
{{- end -}}

{{/* Auto-derive HPA maxReplicas = ceil(runners.max / runners.perWorker) unless overridden. */}}
{{- define "ate-ci-runner.hpaMaxReplicas" -}}
{{- if not (kindIs "invalid" .Values.hpa.maxReplicas) -}}
{{- int .Values.hpa.maxReplicas -}}
{{- else -}}
{{- $max := max 1 (int .Values.runners.max) -}}
{{- $per := max 1 (int .Values.runners.perWorker) -}}
{{- $min := include "ate-ci-runner.hpaMinReplicas" . | int -}}
{{- max $min (div (add $max (sub $per 1)) $per) -}}
{{- end -}}
{{- end -}}

{{/* Auto-derive KEDA minReplicaCount from runners.warmWorkers unless overridden (supports 0). */}}
{{- define "ate-ci-runner.kedaMinReplicas" -}}
{{- if not (kindIs "invalid" .Values.keda.minReplicaCount) -}}
{{- int .Values.keda.minReplicaCount -}}
{{- else -}}
{{- int .Values.runners.warmWorkers -}}
{{- end -}}
{{- end -}}

{{/* Auto-derive KEDA maxReplicaCount = ceil(runners.max / runners.perWorker) unless overridden. */}}
{{- define "ate-ci-runner.kedaMaxReplicas" -}}
{{- if not (kindIs "invalid" .Values.keda.maxReplicaCount) -}}
{{- int .Values.keda.maxReplicaCount -}}
{{- else -}}
{{- $max := max 1 (int .Values.runners.max) -}}
{{- $per := max 1 (int .Values.runners.perWorker) -}}
{{- $min := include "ate-ci-runner.kedaMinReplicas" . | int -}}
{{- max 1 (max $min (div (add $max (sub $per 1)) $per)) -}}
{{- end -}}
{{- end -}}

{{- define "ate-ci-runner.seedRefreshServiceAccountName" -}}
{{- if .Values.seedRefresh.serviceAccountName -}}
{{- .Values.seedRefresh.serviceAccountName -}}
{{- else -}}
{{- printf "%s-refresh" (include "ate-ci-runner.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "ate-ci-runner.seedBuilderServiceAccountName" -}}
{{- if .Values.seedBuilder.serviceAccountName -}}
{{- .Values.seedBuilder.serviceAccountName -}}
{{- else if .Values.seedBuilder.createServiceAccount -}}
{{- printf "%s-seed-builder" (include "ate-ci-runner.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- "" -}}
{{- end -}}
{{- end -}}

{{/* Egress config as YAML. An empty extraPresets is omitted to keep the rendered policy short. */}}
{{- define "ate-ci-runner.egressYaml" -}}
{{- if .extraPresets -}}
{{- toYaml . -}}
{{- else -}}
{{- toYaml (omit . "extraPresets") -}}
{{- end -}}
{{- end -}}

{{/* ConfigMap with the CA bundle of the OIDC issuer, or empty. */}}
{{- define "ate-ci-runner.oidcCAConfigMap" -}}
{{- if eq .Values.provider.type "remote" -}}
{{- ((.Values.provider.remote.auth).oidc).caConfigMap -}}
{{- end -}}
{{- end -}}

{{/*
Volumes that hold the controller's identity and credentials, shared by the Deployment and the
doctor test pod. Pass (dict "ctx" . "kubeAPI" <non-empty to mount a Kubernetes API token>).
*/}}
{{- define "ate-ci-runner.controllerVolumeMounts" -}}
{{- if include "ate-ci-runner.needsProviderSecret" .ctx -}}
- name: ci-secret
  mountPath: /var/run/ci-secret
  readOnly: true
{{ end -}}
- name: egress-config
  mountPath: /etc/ate-ci-runner
  readOnly: true
- name: ate-token
  mountPath: /var/run/ate
  readOnly: true
- name: router-cert
  mountPath: /var/run/router
  readOnly: true
- name: router-ca
  mountPath: /var/run/router-ca
  readOnly: true
{{- if include "ate-ci-runner.oidcCAConfigMap" .ctx }}
- name: oidc-ca
  mountPath: /var/run/oidc-ca
  readOnly: true
{{- end }}
{{- if .kubeAPI }}
- name: k8s-api-token
  mountPath: /var/run/k8s
  readOnly: true
{{- end }}
{{- end -}}

{{- define "ate-ci-runner.controllerVolumes" -}}
{{- if include "ate-ci-runner.needsProviderSecret" .ctx -}}
- name: ci-secret
  secret:
    secretName: {{ required "provider.existingSecret is required" .ctx.Values.provider.existingSecret | quote }}
    defaultMode: 0440
{{ end -}}
- name: egress-config
  configMap:
    name: {{ include "ate-ci-runner.fullname" .ctx }}-egress
- name: ate-token
  projected:
    sources:
      - serviceAccountToken:
          audience: {{ .ctx.Values.substrate.ateApiTokenAudience | quote }}
          expirationSeconds: 3600
          path: token
- name: router-cert
  projected:
    sources:
      - podCertificate:
          signerName: podidentity.podcert.ate.dev/identity
          keyType: ECDSAP384
          credentialBundlePath: credential-bundle.pem
- name: router-ca
  projected:
    sources:
      - clusterTrustBundle:
          signerName: servicedns.podcert.ate.dev/identity
          labelSelector:
            matchLabels:
              podcert.ate.dev/canarying: live
          path: trust-bundle.pem
{{- with include "ate-ci-runner.oidcCAConfigMap" .ctx }}
- name: oidc-ca
  configMap:
    name: {{ . | quote }}
{{- end }}
{{- if .kubeAPI }}
{{ include "ate-ci-runner.kubeAPIVolume" .ctx }}
{{- end }}
{{- end -}}

{{/* Kubernetes API token and CA of the pod's ServiceAccount. */}}
{{- define "ate-ci-runner.kubeAPIVolume" -}}
- name: k8s-api-token
  projected:
    sources:
      - serviceAccountToken:
          expirationSeconds: 3600
          path: token
      - configMap:
          name: kube-root-ca.crt
          items:
            - key: ca.crt
              path: ca.crt
{{- end -}}

{{/* Non-empty when the doctor `helm test` pod is enabled. */}}
{{- define "ate-ci-runner.doctorEnabled" -}}
{{- if and .Values.doctor .Values.doctor.testHook .Values.doctor.testHook.enabled -}}
true
{{- end -}}
{{- end -}}

{{/* Non-empty when uninstalling the release also deletes the GitHub scale set. */}}
{{- define "ate-ci-runner.cleanupScaleSetEnabled" -}}
{{- if and (eq .Values.provider.type "github") .Values.provider.github.deleteScaleSetOnUninstall -}}
true
{{- end -}}
{{- end -}}

{{/* Selects the controller and the enabled hook pods, which need the same network access. */}}
{{- define "ate-ci-runner.controllerPolicySelector" -}}
{{- $hooks := list -}}
{{- if include "ate-ci-runner.doctorEnabled" . -}}
{{- $hooks = append $hooks "doctor" -}}
{{- end -}}
{{- if include "ate-ci-runner.cleanupScaleSetEnabled" . -}}
{{- $hooks = append $hooks "cleanup-scaleset" -}}
{{- end -}}
matchLabels:
{{- if $hooks }}
  {{- include "ate-ci-runner.selectorLabels" . | nindent 2 }}
matchExpressions:
  - key: app.kubernetes.io/component
    operator: In
    values: {{ toJson (prepend $hooks "controller") }}
{{- else }}
  {{- include "ate-ci-runner.controllerSelectorLabels" . | nindent 2 }}
{{- end }}
{{- end -}}
