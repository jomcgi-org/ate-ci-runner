{{/*
Workload and Services of a pod that runs `serve`. The controller (deployment.yaml, service.yaml) and
the remote pod (remote.yaml) both render these, so provider.type=remote and remote.enabled=true cannot
differ. Pass (dict "ctx" . "pod" <pod>).
*/}}
{{- define "ate-ci-runner.serveWorkload" -}}
{{- $args := . -}}
{{- $ctx := .ctx -}}
{{- $pod := .pod -}}
{{- $api := include "ate-ci-runner.httpAPI" $args | fromYaml -}}
{{- $statefulSet := include "ate-ci-runner.statefulSet" $pod -}}
{{- $kubeAPI := include "ate-ci-runner.needsKubeAPI" $args -}}
{{- if and $api (eq (int $api.port) (int $ctx.Values.metrics.port)) -}}
{{- fail (printf "%s.port and metrics.port must differ (both are %d)" $pod.path (int $api.port)) -}}
{{- end -}}
{{- with $ctx -}}
apiVersion: apps/v1
kind: {{ if $statefulSet }}StatefulSet{{ else }}Deployment{{ end }}
metadata:
  name: {{ $pod.name }}
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "ate-ci-runner.labels" . | nindent 4 }}
    app.kubernetes.io/component: {{ $pod.component }}
spec:
  replicas: 1
  revisionHistoryLimit: 3
  {{- if $statefulSet }}
  serviceName: {{ include "ate-ci-runner.headlessServiceName" $pod }}
  podManagementPolicy: Parallel
  # Like Recreate, this stops the old pod before it starts the new one.
  updateStrategy:
    type: RollingUpdate
  {{- else }}
  # One active listener session per scale set; Recreate prevents competing sessions on rollout.
  strategy:
    type: Recreate
  {{- end }}
  selector:
    matchLabels:
      {{- include "ate-ci-runner.podSelectorLabels" $args | nindent 6 }}
  template:
    metadata:
      labels:
        {{- include "ate-ci-runner.podSelectorLabels" $args | nindent 8 }}
        {{- with .Values.podLabels }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
      annotations:
        checksum/egress: {{ include "ate-ci-runner.egressYaml" .Values.egress | sha256sum }}
        {{- if .Values.metrics.prometheusScrapeAnnotations }}
        prometheus.io/scrape: "true"
        prometheus.io/port: {{ .Values.metrics.port | quote }}
        {{- end }}
        {{- with .Values.podAnnotations }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
    spec:
      serviceAccountName: {{ include "ate-ci-runner.serviceAccountName" . }}
      automountServiceAccountToken: false
      enableServiceLinks: false
      {{- with .Values.priorityClassName }}
      priorityClassName: {{ . | quote }}
      {{- end }}
      {{- with .Values.nodeSelector }}
      nodeSelector:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .Values.tolerations }}
      tolerations:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .Values.imagePullSecrets }}
      imagePullSecrets:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        fsGroup: 65532
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: {{ $pod.component }}
          image: {{ include "ate-ci-runner.image" . | quote }}
          imagePullPolicy: {{ .Values.image.pullPolicy }}
          args:
            - serve
            - {{ printf "--provider=%s" $pod.type | quote }}
            {{- if eq $pod.type "github" }}
            - {{ printf "--github-url=%s" (required "provider.github.registrationUrl is required" .Values.provider.github.registrationUrl) | quote }}
            - {{ printf "--github-name=%s" (include "ate-ci-runner.scaleSetName" .) | quote }}
            - {{ printf "--github-runner-group=%s" .Values.provider.github.runnerGroup | quote }}
            {{- if .Values.provider.github.labels }}
            - {{ printf "--github-labels=%s" (join "," .Values.provider.github.labels) | quote }}
            {{- end }}
            - --github-secret-dir=/var/run/ci-secret
            - {{ printf "--github-runner-binary=%s" .Values.provider.github.runnerBinary | quote }}
            {{- else if eq $pod.type "webhook" }}
            - --github-secret-dir=/var/run/ci-secret
            - {{ printf "--webhook-addr=:%d" (int $pod.config.port) | quote }}
            {{- else if eq $pod.type "remote" }}
            {{- with $pod.config }}
            {{- if .allowUnauthenticated }}
            - --remote-allow-unauthenticated=true
            {{- else if include "ate-ci-runner.needsProviderSecret" $pod }}
            - --github-secret-dir=/var/run/ci-secret
            {{- end }}
            {{- with include "ate-ci-runner.remoteAuthArgs" $pod | trim }}
            {{- . | nindent 12 }}
            {{- end }}
            - {{ printf "--remote-addr=%s:%d" (contains ":" .host | ternary (printf "[%s]" .host) .host) (int .port) | quote }}
            - {{ printf "--remote-idle-suspend=%s" .idleSuspend | quote }}
            - {{ printf "--remote-session-ttl=%s" .sessionTTL | quote }}
            - {{ printf "--remote-stale-suspended-ttl=%s" .staleSuspendedTTL | quote }}
            - {{ printf "--remote-max-suspended=%d" (int .maxSuspended) | quote }}
            {{- if .maxActivePerUser }}
            - {{ printf "--remote-max-active-per-user=%d" (int .maxActivePerUser) | quote }}
            {{- end }}
            {{- if .maxSuspendedPerUser }}
            - {{ printf "--remote-max-suspended-per-user=%d" (int .maxSuspendedPerUser) | quote }}
            {{- end }}
            - {{ printf "--remote-invalidate-on-new-tag=%s" .invalidateOnNewTag | quote }}
            - {{ printf "--remote-max-body-mb=%d" (int .maxBodyMB) | quote }}
            {{- end }}
            {{- end }}
            - {{ printf "--min-runners=%d" (int $pod.minRunners) | quote }}
            - {{ printf "--max-runners=%d" (int $pod.maxRunners) | quote }}
            - {{ printf "--runners-per-worker=%d" (int .Values.runners.perWorker) | quote }}
            - {{ printf "--pool-namespace=%s" (include "ate-ci-runner.workerPoolNamespace" .) | quote }}
            - {{ printf "--pool-name=%s" (include "ate-ci-runner.workerPoolName" .) | quote }}
            - {{ printf "--ate-api-endpoint=%s" .Values.substrate.ateApiEndpoint | quote }}
            - {{ printf "--ate-api-server-name=%s" .Values.substrate.ateApiServerName | quote }}
            - --ate-api-token-file=/var/run/ate/token
            - {{ printf "--router-url=%s" .Values.substrate.routerUrl | quote }}
            - {{ printf "--router-server-name=%s" .Values.substrate.routerServerName | quote }}
            - --ca-file=/var/run/router-ca/trust-bundle.pem
            - --router-cert-file=/var/run/router/credential-bundle.pem
            - {{ printf "--atespace=%s" (include "ate-ci-runner.atespace" .) | quote }}
            - {{ printf "--template-prefix=%s" (include "ate-ci-runner.templatePrefix" .) | quote }}
            {{- $tagPrefix := include "ate-ci-runner.tagPrefix" . }}
            {{- if $tagPrefix }}
            - {{ printf "--tag-prefix=%s" $tagPrefix | quote }}
            {{- end }}
            - {{ printf "--actor-prefix=%s" $pod.actorPrefix | quote }}
            {{- if and (eq $pod.component "controller") (include "ate-ci-runner.remoteEnabled" .) }}
            - {{ printf "--exclude-actor-prefix=%s" (include "ate-ci-runner.remoteActorPrefix" .) | quote }}
            {{- end }}
            {{- if .Values.substrate.clusterDomain }}
            - {{ printf "--cluster-domain=%s" .Values.substrate.clusterDomain | quote }}
            {{- end }}
            - --egress-config=/etc/ate-ci-runner/egress.yaml
            {{- range $k := keys .Values.runners.extraEnv | sortAlpha }}
            - {{ printf "--extra-env=%s=%s" $k (index $ctx.Values.runners.extraEnv $k) | quote }}
            {{- end }}
            - {{ printf "--runner-work-dir=%s" .Values.runners.workDir | quote }}
            - {{ printf "--metrics-addr=:%d" (int .Values.metrics.port) | quote }}
            - {{ printf "--reap-interval=%s" .Values.runners.reapInterval | quote }}
            - {{ printf "--spawn-timeout=%s" .Values.runners.spawnTimeout | quote }}
            {{- if and .Values.runners.deleteOnShutdown (eq $pod.component "controller") }}
            - --delete-on-shutdown=true
            {{- end }}
            {{- if include "ate-ci-runner.protectBusyPods" . }}
            - --protect-busy-pods=true
            {{- end }}
            {{- if and (eq $pod.component "controller") (include "ate-ci-runner.triggerEnabled" .) (not .Values.trigger.standalone) }}
            - {{ printf "--trigger-addr=%s" .Values.trigger.addr | quote }}
            - {{ printf "--trigger-namespace=%s" .Release.Namespace | quote }}
            {{- if .Values.tagRefresh.enabled }}
            - {{ printf "--trigger-tag-refresh-cronjob=%s" (include "ate-ci-runner.cronjobName" (dict "ctx" . "suffix" "tag-refresh")) | quote }}
            {{- end }}
            {{- if .Values.seedRefresh.enabled }}
            - {{ printf "--trigger-seed-refresh-cronjob=%s" (include "ate-ci-runner.cronjobName" (dict "ctx" . "suffix" "refresh")) | quote }}
            {{- end }}
            {{- end }}
            {{- if $kubeAPI }}
            - --k8s-token-file=/var/run/k8s/token
            - --k8s-ca-file=/var/run/k8s/ca.crt
            {{- end }}
          ports:
            - name: metrics
              containerPort: {{ int .Values.metrics.port }}
              protocol: TCP
            {{- if $api }}
            - name: {{ $api.name }}
              containerPort: {{ int $api.port }}
              protocol: TCP
            {{- end }}
          livenessProbe:
            httpGet:
              path: /healthz
              port: metrics
            initialDelaySeconds: 5
            periodSeconds: 15
          readinessProbe:
            httpGet:
              path: /readyz
              port: metrics
            initialDelaySeconds: 5
            periodSeconds: 10
          resources:
            {{- toYaml $pod.resources | nindent 12 }}
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop:
                - ALL
          volumeMounts:
            {{- include "ate-ci-runner.controllerVolumeMounts" (dict "ctx" . "pod" $pod "kubeAPI" $kubeAPI) | nindent 12 }}
            {{- if eq $pod.type "remote" }}
            - name: uploads
              mountPath: /tmp
            {{- end }}
      volumes:
        {{- include "ate-ci-runner.controllerVolumes" (dict "ctx" . "pod" $pod "kubeAPI" $kubeAPI) | nindent 8 }}
        {{- if eq $pod.type "remote" }}
        # Holds request bodies until the sandbox has them; the controller accepts
        # {{ if eq $pod.component "remote" }}remote.max{{ else }}runners.max{{ end }} + 2 at a time.
        - name: uploads
          emptyDir:
            sizeLimit: {{ printf "%dMi" (add 64 (mul (add 2 (int $pod.maxRunners)) (int $pod.config.maxBodyMB))) }}
        {{- end }}
{{- end -}}
{{- end -}}

{{- define "ate-ci-runner.serveServices" -}}
{{- $args := . -}}
{{- $pod := .pod -}}
{{- $api := include "ate-ci-runner.httpAPI" $args | fromYaml -}}
{{- $statefulSet := include "ate-ci-runner.statefulSet" $pod -}}
{{- with .ctx -}}
{{- $metricsSvc := or .Values.metrics.service.enabled .Values.metrics.serviceMonitor.enabled -}}
{{- if or $api.service $metricsSvc }}
apiVersion: v1
kind: Service
metadata:
  name: {{ $pod.name }}
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "ate-ci-runner.labels" . | nindent 4 }}
    app.kubernetes.io/component: {{ $pod.component }}
  {{- $ann := merge (dict) (default (dict) .Values.metrics.service.annotations) (default (dict) (default (dict) $api.service).annotations) }}
  {{- if $ann }}
  annotations:
    {{- toYaml $ann | nindent 4 }}
  {{- end }}
spec:
  type: {{ if $api.service }}{{ $api.service.type }}{{ else }}{{ .Values.metrics.service.type }}{{ end }}
  selector:
    {{- include "ate-ci-runner.podSelectorLabels" $args | nindent 4 }}
  ports:
    {{- if $api.service }}
    - name: {{ $api.name }}
      port: {{ int $api.port }}
      targetPort: {{ $api.name }}
      protocol: TCP
    {{- end }}
    {{- if $metricsSvc }}
    - name: metrics
      port: {{ int .Values.metrics.port }}
      targetPort: metrics
      protocol: TCP
    {{- end }}
{{- end }}
{{- if $statefulSet }}
{{- if or $api.service $metricsSvc }}
---
{{- end }}
# Dedicated headless governing Service for the {{ $pod.component }} StatefulSet so changing API or metrics
# Service settings never mutates an immutable clusterIP.
apiVersion: v1
kind: Service
metadata:
  name: {{ include "ate-ci-runner.headlessServiceName" $pod }}
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "ate-ci-runner.labels" . | nindent 4 }}
    app.kubernetes.io/component: {{ $pod.component }}
spec:
  clusterIP: None
  selector:
    {{- include "ate-ci-runner.podSelectorLabels" $args | nindent 4 }}
{{- end }}
{{- end -}}
{{- end -}}

{{- define "ate-ci-runner.serveServiceMonitor" -}}
{{- $args := . -}}
{{- $pod := .pod -}}
{{- with .ctx -}}
{{- if .Values.metrics.serviceMonitor.enabled }}
apiVersion: monitoring.coreos.com/v1
kind: ServiceMonitor
metadata:
  name: {{ $pod.name }}
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "ate-ci-runner.labels" . | nindent 4 }}
    {{- with .Values.metrics.serviceMonitor.labels }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
spec:
  selector:
    matchLabels:
      {{- include "ate-ci-runner.podSelectorLabels" $args | nindent 6 }}
  endpoints:
    - port: metrics
      path: /metrics
      interval: {{ .Values.metrics.serviceMonitor.interval | quote }}
      scrapeTimeout: {{ .Values.metrics.serviceMonitor.scrapeTimeout | quote }}
      {{- with .Values.metrics.serviceMonitor.relabelings }}
      relabelings:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .Values.metrics.serviceMonitor.metricRelabelings }}
      metricRelabelings:
        {{- toYaml . | nindent 8 }}
      {{- end }}
{{- end }}
{{- end -}}
{{- end -}}
