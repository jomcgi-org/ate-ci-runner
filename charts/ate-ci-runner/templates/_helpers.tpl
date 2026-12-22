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
Usage: {{ include "ate-ci-runner.cronjobName" (dict "ctx" . "suffix" "refresh") }}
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

{{/* Release-scoped defaults prevent cross-release collisions in a shared cluster (H4). */}}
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

{{- define "ate-ci-runner.image" -}}
{{- if .Values.image.digest -}}
{{- printf "%s@%s" .Values.image.repository .Values.image.digest -}}
{{- else -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) -}}
{{- end -}}
{{- end -}}
