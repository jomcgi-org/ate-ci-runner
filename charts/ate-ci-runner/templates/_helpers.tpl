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
{{- printf "%s-worker" (include "ate-ci-runner.workerPoolName" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/* Release-scoped defaults prevent cross-release collisions in a shared cluster. */}}
{{- define "ate-ci-runner.scaleSetName" -}}
{{- default (include "ate-ci-runner.fullname" .) .Values.provider.github.scaleSetName -}}
{{- end -}}

{{- define "ate-ci-runner.workerPoolName" -}}
{{- default (include "ate-ci-runner.fullname" .) .Values.workerPool.name -}}
{{- end -}}

{{- define "ate-ci-runner.workerPoolWorkloadLabel" -}}
{{- default (include "ate-ci-runner.workerPoolName" .) .Values.workerPool.workloadLabel -}}
{{- end -}}

{{- define "ate-ci-runner.workerPoolNamespace" -}}
{{- default (printf "substrate-%s" (include "ate-ci-runner.fullname" .) | trunc 63 | trimSuffix "-") .Values.workerPool.namespace -}}
{{- end -}}

{{/* Non-empty when busy worker pods are protected. An explicit value wins over the default. */}}
{{- define "ate-ci-runner.protectBusyPods" -}}
{{- $set := .Values.workerPool.protectBusyPods -}}
{{- if kindIs "invalid" $set -}}
{{- $set = and .Values.workerPool.enabled (or .Values.hpa.enabled .Values.keda.enabled) -}}
{{- end -}}
{{- if $set -}}
true
{{- end -}}
{{- end -}}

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

{{/* Repository that tagRefresh tracks. Organization and enterprise URLs name no repository. */}}
{{- define "ate-ci-runner.tagRefreshGitUrl" -}}
{{- $url := toString (default "" .Values.provider.github.registrationUrl) | trim -}}
{{- if .Values.tagRefresh.git.url -}}
{{- .Values.tagRefresh.git.url -}}
{{- else if and (eq .Values.provider.type "github") (regexMatch "^https://[^/@?#\\s]+/[^/?#\\s]+/[^/?#\\s]+/?$" $url) (not (regexMatch "(?i)^https://[^/]+/enterprises/" $url)) -}}
{{- printf "%s.git" ($url | trimSuffix "/" | trimSuffix ".git") -}}
{{- else -}}
{{- fail "tagRefresh.git.url is required when tagRefresh.enabled=true, unless provider.github.registrationUrl is the URL of a repository (https://<host>/<owner>/<repo>)" -}}
{{- end -}}
{{- end -}}

{{/*
Egress config of the maintenance actors as YAML. The rules of tagRefresh.egress come first and
replace an inherited rule for the same hostname and port, which can carry other credentials. The other
hostnames and ports of the inherited rule stay.
*/}}
{{- define "ate-ci-runner.tagRefreshEgressYaml" -}}
{{- $own := .Values.tagRefresh.egress -}}
{{- if $own.inherit -}}
{{- $base := .Values.egress -}}
{{- $out := dict -}}
{{- range $key := list "presets" "allowedHosts" -}}
{{- $_ := set $out $key (concat (default list (index $base $key)) (default list (index $own $key)) | uniq) -}}
{{- end -}}
{{- $presets := dict -}}
{{- range $source := list $base.extraPresets $own.extraPresets -}}
{{- range $name, $hosts := $source -}}
{{- $_ := set $presets $name $hosts -}}
{{- end -}}
{{- end -}}
{{- $_ := set $out "extraPresets" $presets -}}
{{- $domain := printf ".svc.%s" (default "cluster.local" $.Values.substrate.clusterDomain) -}}
{{- range $key, $defaultPorts := dict "httpRules" list "httpsRules" (list 443) -}}
{{- $rules := default list (index $own $key) -}}
{{- $replaced := dict -}}
{{- range $rule := $rules -}}
{{- range $host := $rule.hostnames -}}
{{- range $port := default $defaultPorts $rule.ports -}}
{{- $_ := set $replaced (printf "%s:%d" (lower $host | replace $domain ".svc") (int $port)) true -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- range $rule := default list (index $base $key) -}}
{{- $ports := default $defaultPorts $rule.ports -}}
{{- $hosts := list -}}
{{- $split := list -}}
{{- range $host := $rule.hostnames -}}
{{- $left := list -}}
{{- range $port := $ports -}}
{{- if not (hasKey $replaced (printf "%s:%d" (lower $host | replace $domain ".svc") (int $port))) -}}
{{- $left = append $left $port -}}
{{- end -}}
{{- end -}}
{{- if eq (len $left) (len $ports) -}}
{{- $hosts = append $hosts $host -}}
{{- else if $left -}}
{{- $split = append $split (merge (dict "hostnames" (list $host) "ports" $left) (deepCopy $rule)) -}}
{{- end -}}
{{- end -}}
{{- if $hosts -}}
{{- $rules = append $rules (set (deepCopy $rule) "hostnames" $hosts) -}}
{{- end -}}
{{- $rules = concat $rules $split -}}
{{- end -}}
{{- $_ := set $out $key (uniq $rules) -}}
{{- end -}}
{{- include "ate-ci-runner.egressYaml" $out -}}
{{- else -}}
{{- include "ate-ci-runner.egressYaml" (omit $own "inherit") -}}
{{- end -}}
{{- end -}}

{{/* "true" or "false": whether the cold-queue gate counts all actors in the atespace. */}}
{{- define "ate-ci-runner.coldQueueCountAllActors" -}}
{{- $set := .Values.tagRefresh.coldQueue.countAllActors -}}
{{- if kindIs "invalid" $set -}}
{{- $set = include "ate-ci-runner.remoteEnabled" . -}}
{{- end -}}
{{- if $set -}}true{{- else -}}false{{- end -}}
{{- end -}}

{{/* DurableDir volumes of the seed template as YAML (name: mount path). */}}
{{- define "ate-ci-runner.durableDirs" -}}
{{- $dirs := deepCopy (default dict .Values.seedRefresh.durableDirs) -}}
{{- if hasKey $dirs "workspace" -}}
{{- if not $dirs.workspace -}}
{{- $dirs = omit $dirs "workspace" -}}
{{- end -}}
{{- else if .Values.tagRefresh.enabled -}}
{{- $taken := has "/ws" (values $dirs) -}}
{{- range .Values.seedRefresh.imageVolumes -}}
{{- if or (eq (toString .name) "workspace") (eq (toString .mountPath) "/ws") -}}
{{- $taken = true -}}
{{- end -}}
{{- end -}}
{{- if not $taken -}}
{{- $_ := set $dirs "workspace" "/ws" -}}
{{- end -}}
{{- end -}}
{{- toYaml $dirs -}}
{{- end -}}

{{/*
Registry of an image reference. Like the refresher, it takes the first path component as the registry
only if that has a "." or ":".
*/}}
{{- define "ate-ci-runner.imageRegistry" -}}
{{- $parts := splitList "/" (toString . | trim) -}}
{{- if and (gt (len $parts) 1) (regexMatch "[.:]" (first $parts)) -}}
{{- first $parts -}}
{{- else -}}
docker.io
{{- end -}}
{{- end -}}

{{/* Registry of the seed image as YAML (hosts, port), for network policies. */}}
{{- define "ate-ci-runner.seedRegistry" -}}
{{- $registry := .Values.seedRefresh.registryHost -}}
{{- with .Values.seedRefresh.image -}}
{{- $registry = include "ate-ci-runner.imageRegistry" . -}}
{{- end -}}
{{- $port := regexFind ":[0-9]+$" $registry -}}
{{- $host := trimSuffix $port $registry -}}
{{- $hosts := has $host (list "docker.io" "index.docker.io") | ternary (list "index.docker.io" "auth.docker.io") (list $host) -}}
{{- toYaml (dict "hosts" $hosts "port" (default "443" (trimPrefix ":" $port))) -}}
{{- end -}}

{{/*
Ports of the registries that seedRefresh reads, as a YAML list that starts with 443. It does not look
up image volumes with a digest.
*/}}
{{- define "ate-ci-runner.seedRegistryPorts" -}}
{{- $ports := list 443 (include "ate-ci-runner.seedRegistry" . | fromYaml).port -}}
{{- range .Values.seedRefresh.imageVolumes -}}
{{- if not (contains "@" (toString .reference)) -}}
{{- $ports = append $ports (include "ate-ci-runner.imageRegistry" .reference | regexFind ":[0-9]+$" | trimPrefix ":" | default "443") -}}
{{- end -}}
{{- end -}}
{{- $unique := list -}}
{{- range $ports -}}
{{- $unique = append $unique (int .) -}}
{{- end -}}
{{- toYaml (uniq $unique) -}}
{{- end -}}

{{- define "ate-ci-runner.tagRefreshServiceAccountName" -}}
{{- if .Values.tagRefresh.serviceAccountName -}}
{{- .Values.tagRefresh.serviceAccountName -}}
{{- else -}}
{{- printf "%s-tag-refresh" (include "ate-ci-runner.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/* Non-empty when the release also runs the remote pod. */}}
{{- define "ate-ci-runner.remoteEnabled" -}}
{{- if (.Values.remote).enabled -}}
{{- if eq .Values.provider.type "remote" -}}
{{- fail "use either provider.type=remote or remote.enabled=true, not both" -}}
{{- end -}}
true
{{- end -}}
{{- end -}}

{{/*
Prefix of the session actors of the remote pod. Each controller deletes the unknown actors with its
prefix. The default starts with the prefix of the CI runners, so the controller gets
--exclude-actor-prefix. The remote pod has no exclusion, so its prefix must not cover other actors. CI
runners are named <substrate.actorPrefix><8 hex digits>.
*/}}
{{- define "ate-ci-runner.remoteActorPrefix" -}}
{{- $ci := include "ate-ci-runner.actorPrefix" . -}}
{{- $prefix := default (printf "%sremote-" $ci) .Values.remote.actorPrefix -}}
{{- if hasPrefix $prefix $ci -}}
{{- fail (printf "remote.actorPrefix (%s) must differ from substrate.actorPrefix (%s) and must not be the start of it" $prefix $ci) -}}
{{- end -}}
{{- if and (hasPrefix $ci $prefix) (regexMatch "^[0-9a-f]" (trimPrefix $ci $prefix)) -}}
{{- fail (printf "remote.actorPrefix (%s) must not continue substrate.actorPrefix (%s) with a hex digit (0-9, a-f), because the names of generated CI runners have a hex suffix; use for example %sremote-" $prefix $ci $ci) -}}
{{- end -}}
{{- if and .Values.tagRefresh.enabled (hasPrefix $prefix .Values.tagRefresh.maintActorPrefix) -}}
{{- fail (printf "remote.actorPrefix (%s) must not be the start of tagRefresh.maintActorPrefix (%s)" $prefix .Values.tagRefresh.maintActorPrefix) -}}
{{- end -}}
{{- $prefix -}}
{{- end -}}

{{/*
The two pods that run `serve`, as YAML with the same keys, so that one set of templates renders both:
the controller of provider.type, and the optional remote pod of remote.enabled.
  type:       provider type
  component:  app.kubernetes.io/component, and the container name
  name:       object name
  longName:   name before it is shortened
  path:       values path of config, for error messages
  config:     provider settings
  secret:     Secret with the provider credentials; secretPath is its values path
  actorPrefix, minRunners, maxRunners, resources
*/}}
{{- define "ate-ci-runner.controllerPod" -}}
{{- $type := .Values.provider.type -}}
{{- $name := include "ate-ci-runner.fullname" . -}}
{{- toYaml (dict
  "type" $type
  "component" "controller"
  "name" $name
  "longName" $name
  "path" (printf "provider.%s" $type)
  "config" (default dict (index .Values.provider $type))
  "secret" .Values.provider.existingSecret
  "secretPath" "provider.existingSecret"
  "actorPrefix" (include "ate-ci-runner.actorPrefix" .)
  "minRunners" .Values.runners.min
  "maxRunners" .Values.runners.max
  "resources" .Values.resources
) -}}
{{- end -}}

{{- define "ate-ci-runner.remotePod" -}}
{{- if include "ate-ci-runner.remoteEnabled" . -}}
{{- $secret := .Values.remote.existingSecret -}}
{{- if and $secret (eq $secret (default "" .Values.provider.existingSecret)) -}}
{{- fail "remote.existingSecret must not be provider.existingSecret, because the remote pod must not get the CI credentials" -}}
{{- end -}}
{{- toYaml (dict
  "type" "remote"
  "component" "remote"
  "name" (include "ate-ci-runner.cronjobName" (dict "ctx" . "suffix" "remote"))
  "longName" (printf "%s-remote" (include "ate-ci-runner.fullname" .))
  "path" "remote"
  "config" .Values.remote
  "secret" $secret
  "secretPath" "remote.existingSecret"
  "actorPrefix" (include "ate-ci-runner.remoteActorPrefix" .)
  "minRunners" 0
  "maxRunners" .Values.remote.max
  "resources" (default .Values.resources .Values.remote.resources)
) -}}
{{- end -}}
{{- end -}}

{{/* Selector labels of a pod. Pass (dict "ctx" . "pod" <pod>). */}}
{{- define "ate-ci-runner.podSelectorLabels" -}}
{{ include "ate-ci-runner.selectorLabels" .ctx }}
app.kubernetes.io/component: {{ .pod.component }}
{{- end -}}

{{/*
HTTP API of the webhook or remote provider as YAML, or empty for a provider without one. Pass
(dict "ctx" . "pod" <pod>).
  name:    provider type and port name
  port:    listen port
  service: values of the Service, only if the Service exposes the API
  ingress: network policy peers, only if the network policy opens the port
*/}}
{{- define "ate-ci-runner.httpAPI" -}}
{{- $type := .pod.type -}}
{{- if has $type (list "webhook" "remote") -}}
{{- $cfg := .pod.config -}}
{{- $api := dict "name" $type "port" (int $cfg.port) -}}
{{- $peers := index .ctx.Values.networkPolicy (printf "%sIngress" $type) -}}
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

{{/* Non-empty when the pod needs its Secret. Pass the pod. */}}
{{- define "ate-ci-runner.needsProviderSecret" -}}
{{- if not (and (eq .type "remote") (or .config.allowUnauthenticated ((.config.auth).oidc).issuer)) -}}
true
{{- end -}}
{{- end -}}

{{/* Per-user authentication flags of the remote provider, for the pod and doctor. Pass the pod. */}}
{{- define "ate-ci-runner.remoteAuthArgs" -}}
{{- $path := printf "%s.auth" .path -}}
{{- $auth := default dict .config.auth -}}
{{- $oidc := default dict $auth.oidc -}}
{{- if and $auth.identityHeader $oidc.issuer -}}
{{- fail (printf "%[1]s.identityHeader and %[1]s.oidc.issuer are mutually exclusive" $path) -}}
{{- end -}}
{{- if and $oidc.issuer (not $oidc.audience) -}}
{{- fail (printf "%[1]s.oidc.issuer requires %[1]s.oidc.audience" $path) -}}
{{- end -}}
{{- if and $oidc.issuer .config.allowUnauthenticated -}}
{{- fail (printf "%[1]s.oidc.issuer cannot be combined with %[2]s.allowUnauthenticated" $path .path) -}}
{{- end -}}
{{- if and $oidc.useSubstrateCA $oidc.caConfigMap -}}
{{- fail (printf "%[1]s.oidc.useSubstrateCA and %[1]s.oidc.caConfigMap are mutually exclusive" $path) -}}
{{- end -}}
{{- if and $oidc.useSubstrateCA (not $oidc.issuer) -}}
{{- fail (printf "%[1]s.oidc.useSubstrateCA requires %[1]s.oidc.issuer" $path) -}}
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
{{- fail (printf "%s: %s must be a string (use --set-string)" $path $flag) -}}
{{- end -}}
{{- if $value -}}
{{- $args = append $args (printf "--remote-%s=%s" $flag $value) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if not (kindIs "invalid" $oidc.caConfigMap) -}}
{{- if not (kindIs "string" $oidc.caConfigMap) -}}
{{- fail (printf "%s.oidc.caConfigMap must be a string" $path) -}}
{{- end -}}
{{- if $oidc.caConfigMap -}}
{{- $caKey := default "ca.crt" $oidc.caKey -}}
{{- if not (kindIs "string" $caKey) -}}
{{- fail (printf "%s.oidc.caKey must be a string" $path) -}}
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
{{- fail (printf "%s: the name %q must not contain a comma" $path (toString .)) -}}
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
Host and port of an http or https URL as YAML, for network policies. Empty for other URLs. Pass
(dict "ctx" . "url" <url>).
  internal: true for a Service in the cluster
  fqdn:     true if toFQDNs can match the host: not in the cluster, localhost, or an IP address
*/}}
{{- define "ate-ci-runner.urlAddress" -}}
{{- $url := toString .url | trim -}}
{{- if regexMatch "(?i)^https?://" $url -}}
{{- $parsed := urlParse $url -}}
{{- $address := lower $parsed.host -}}
{{- $port := regexFind ":[0-9]+$" $address -}}
{{- $host := trimSuffix $port $address -}}
{{- $clusterDomain := default "cluster.local" .ctx.Values.substrate.clusterDomain -}}
{{- $internal := or (hasSuffix ".svc" $host) (hasSuffix ".svc.cluster.local" $host) (hasSuffix (printf ".svc.%s" $clusterDomain) $host) -}}
{{- toYaml (dict
  "host" $host
  "port" (default (eq (lower $parsed.scheme) "http" | ternary "80" "443") (trimPrefix ":" $port))
  "internal" $internal
  "fqdn" (not (or $internal (eq $host "localhost") (regexMatch "^([0-9.]+|\\[.*\\])$" $host)))
) -}}
{{- end -}}
{{- end -}}

{{/*
Where the pod fetches the OIDC signing keys from, as YAML. Empty without OIDC. Pass
(dict "ctx" . "pod" <pod>).
  host, port:   only for a host outside the cluster; toFQDNs cannot match one inside the cluster
  substrateIDP: true with useSubstrateCA
  clusterHost:  only with useSubstrateCA, for a host inside the cluster
  clusterFQDN:  only if clusterHost is a short .svc name
*/}}
{{- define "ate-ci-runner.oidcEgress" -}}
{{- $oidc := default dict (.pod.config.auth).oidc -}}
{{- if and (eq .pod.type "remote") $oidc.issuer -}}
{{- $address := include "ate-ci-runner.urlAddress" (dict "ctx" .ctx "url" (default $oidc.issuer $oidc.jwksUrl)) | fromYaml -}}
{{- $clusterDomain := default "cluster.local" .ctx.Values.substrate.clusterDomain -}}
{{- if $address.fqdn -}}
host: {{ $address.host | quote }}
port: {{ $address.port | quote }}
{{- end }}
{{- if $oidc.useSubstrateCA }}
substrateIDP: true
{{- if $address.internal }}
clusterHost: {{ $address.host | quote }}
{{- if hasSuffix ".svc" $address.host }}
clusterFQDN: {{ printf "%s.%s" $address.host $clusterDomain | quote }}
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
{{- $api := include "ate-ci-runner.httpAPI" (dict "ctx" . "pod" (include "ate-ci-runner.controllerPod" . | fromYaml)) | fromYaml -}}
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

{{/* Non-empty when the pod belongs to a StatefulSet, so that it is always <name>-0. Pass the pod. */}}
{{- define "ate-ci-runner.statefulSet" -}}
{{- if and (eq .type "remote") .config.statefulSet -}}
{{- if gt (len .longName) 52 -}}
{{- fail (printf "%s.statefulSet requires the name %s to have at most 52 characters; set fullnameOverride" .path .longName) -}}
{{- end -}}
true
{{- end -}}
{{- end -}}

{{/* Dedicated headless governing Service for StatefulSet mode (<= 61 chars since the name <= 52). */}}
{{- define "ate-ci-runner.headlessServiceName" -}}
{{- printf "%s-headless" .name -}}
{{- end -}}

{{/* Non-empty when the pod needs a Kubernetes API token. Pass (dict "ctx" . "pod" <pod>). */}}
{{- define "ate-ci-runner.needsKubeAPI" -}}
{{- $trigger := and (eq .pod.component "controller") (include "ate-ci-runner.triggerEnabled" .ctx) (not .ctx.Values.trigger.standalone) -}}
{{- if or (include "ate-ci-runner.protectBusyPods" .ctx) $trigger -}}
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

{{/* Actors of this release that can hold a worker: runners.max, plus remote.max with the remote pod. */}}
{{- define "ate-ci-runner.maxActors" -}}
{{- $max := max 1 (int .Values.runners.max) -}}
{{- if include "ate-ci-runner.remoteEnabled" . -}}
{{- $max = add $max (int .Values.remote.max) -}}
{{- end -}}
{{- $max -}}
{{- end -}}

{{/* Auto-derive HPA maxReplicas = ceil(maxActors / runners.perWorker) unless overridden. */}}
{{- define "ate-ci-runner.hpaMaxReplicas" -}}
{{- if not (kindIs "invalid" .Values.hpa.maxReplicas) -}}
{{- int .Values.hpa.maxReplicas -}}
{{- else -}}
{{- $max := include "ate-ci-runner.maxActors" . | int -}}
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

{{/* Auto-derive KEDA maxReplicaCount = ceil(maxActors / runners.perWorker) unless overridden. */}}
{{- define "ate-ci-runner.kedaMaxReplicas" -}}
{{- if not (kindIs "invalid" .Values.keda.maxReplicaCount) -}}
{{- int .Values.keda.maxReplicaCount -}}
{{- else -}}
{{- $max := include "ate-ci-runner.maxActors" . | int -}}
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

{{/* ConfigMap with the CA bundle of the OIDC issuer, or empty. Pass the pod. */}}
{{- define "ate-ci-runner.oidcCAConfigMap" -}}
{{- if eq .type "remote" -}}
{{- ((.config.auth).oidc).caConfigMap -}}
{{- end -}}
{{- end -}}

{{/*
Volumes that hold the identity and credentials of a pod, shared by the workloads and the doctor test
pod. Pass (dict "ctx" . "pod" <pod> "kubeAPI" <non-empty to mount a Kubernetes API token>).
*/}}
{{- define "ate-ci-runner.controllerVolumeMounts" -}}
{{- if include "ate-ci-runner.needsProviderSecret" .pod -}}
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
{{- if include "ate-ci-runner.oidcCAConfigMap" .pod }}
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
{{- if include "ate-ci-runner.needsProviderSecret" .pod -}}
- name: ci-secret
  secret:
    secretName: {{ required (printf "%s is required%s" .pod.secretPath (eq .pod.type "remote" | ternary (printf ", unless %s.auth.oidc.issuer or %s.allowUnauthenticated is set" .pod.path .pod.path) "")) .pod.secret | quote }}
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
{{- with include "ate-ci-runner.oidcCAConfigMap" .pod }}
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
