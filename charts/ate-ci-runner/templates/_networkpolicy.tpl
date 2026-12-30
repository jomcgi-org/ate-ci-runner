{{/*
Network policies of the pods that run `serve` (the controller and the remote pod), for each
networkPolicy.mode. Pass (dict "ctx" . "pod" <pod>).
*/}}
{{- define "ate-ci-runner.kubernetesServePolicy" -}}
{{- $args := . -}}
{{- $pod := .pod -}}
{{- $substrateNS := default "ate-system" .ctx.Values.networkPolicy.substrateNamespace -}}
{{- $api := include "ate-ci-runner.httpAPI" $args | fromYaml -}}
{{- $oidc := include "ate-ci-runner.oidcEgress" $args | fromYaml -}}
{{- $kubeAPI := include "ate-ci-runner.needsKubeAPI" $args -}}
{{- with .ctx -}}
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: {{ $pod.name }}
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "ate-ci-runner.labels" . | nindent 4 }}
spec:
  podSelector:
    {{- if eq $pod.component "controller" }}
    {{- include "ate-ci-runner.controllerPolicySelector" . | nindent 4 }}
    {{- else }}
    matchLabels:
      {{- include "ate-ci-runner.podSelectorLabels" $args | nindent 6 }}
    {{- end }}
  policyTypes:
    - Ingress
    - Egress
  ingress:
    - ports:
        - port: {{ int .Values.metrics.port }}
          protocol: TCP
      {{- $mPeer := dict }}
      {{- if .Values.networkPolicy.metricsIngress.namespaceSelector }}
      {{- $_ := set $mPeer "namespaceSelector" .Values.networkPolicy.metricsIngress.namespaceSelector }}
      {{- end }}
      {{- if .Values.networkPolicy.metricsIngress.podSelector }}
      {{- $_ := set $mPeer "podSelector" .Values.networkPolicy.metricsIngress.podSelector }}
      {{- end }}
      {{- if $mPeer }}
      from:
        - {{- toYaml $mPeer | nindent 10 }}
      {{- end }}
    {{- if hasKey $api "ingress" }}
    - ports:
        - port: {{ int $api.port }}
          protocol: TCP
      {{- $wPeer := dict }}
      {{- if $api.ingress.namespaceSelector }}
      {{- $_ := set $wPeer "namespaceSelector" $api.ingress.namespaceSelector }}
      {{- end }}
      {{- if $api.ingress.podSelector }}
      {{- $_ := set $wPeer "podSelector" $api.ingress.podSelector }}
      {{- end }}
      {{- if $wPeer }}
      from:
        - {{- toYaml $wPeer | nindent 10 }}
      {{- end }}
    {{- end }}
    {{- if eq $pod.component "controller" }}
    {{- with .Values.networkPolicy.kubernetes.extraIngress }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
    {{- end }}
  egress:
    - to:
        - namespaceSelector:
            matchLabels:
              {{- toYaml .Values.networkPolicy.kubernetes.dnsNamespaceLabels | nindent 14 }}
      ports:
        - port: 53
          protocol: UDP
        - port: 53
          protocol: TCP
    - to:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: {{ $substrateNS | quote }}
          podSelector:
            matchLabels:
              app: ate-api-server
      ports:
        - port: 443
          protocol: TCP
    - to:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: {{ $substrateNS | quote }}
          podSelector:
            matchLabels:
              app: atenet-router
      ports:
        - port: 443
          protocol: TCP
        - port: 8443
          protocol: TCP
    {{- if $oidc.substrateIDP }}
    - to:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: {{ $substrateNS | quote }}
          podSelector:
            matchLabels:
              app: ate-idp-server
      ports:
        - port: 443
          protocol: TCP
        - port: 8443
          protocol: TCP
    {{- end }}
    {{- with .Values.networkPolicy.kubernetes.egressHttpsCIDRs }}
    - to:
        {{- range . }}
        - ipBlock:
            {{- toYaml . | nindent 12 }}
        {{- end }}
      ports:
        - port: 443
          protocol: TCP
        {{- if $kubeAPI }}
        # The port of most API servers behind the Service, which some CNIs match instead of 443.
        - port: 6443
          protocol: TCP
        {{- end }}
    {{- end }}
    {{- with .Values.networkPolicy.kubernetes.extraEgress }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
{{- end -}}
{{- end -}}

{{- define "ate-ci-runner.ciliumServePolicy" -}}
{{- $args := . -}}
{{- $pod := .pod -}}
{{- $substrateNS := default "ate-system" .ctx.Values.networkPolicy.substrateNamespace -}}
{{- $api := include "ate-ci-runner.httpAPI" $args | fromYaml -}}
{{- $oidc := include "ate-ci-runner.oidcEgress" $args | fromYaml -}}
{{- $kubeAPI := include "ate-ci-runner.needsKubeAPI" $args -}}
{{- with .ctx -}}
apiVersion: cilium.io/v2
kind: CiliumNetworkPolicy
metadata:
  name: {{ $pod.name }}
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "ate-ci-runner.labels" . | nindent 4 }}
spec:
  endpointSelector:
    {{- if eq $pod.component "controller" }}
    {{- include "ate-ci-runner.controllerPolicySelector" . | nindent 4 }}
    {{- else }}
    matchLabels:
      {{- include "ate-ci-runner.podSelectorLabels" $args | nindent 6 }}
    {{- end }}
  ingress:
    - toPorts:
        - ports:
            - port: {{ .Values.metrics.port | quote }}
              protocol: TCP
      {{- if or .Values.networkPolicy.metricsIngress.namespaceSelector .Values.networkPolicy.metricsIngress.podSelector }}
      fromEndpoints:
        - matchLabels:
            {{- with .Values.networkPolicy.metricsIngress.namespaceSelector.matchLabels }}
            {{- range $k, $v := . }}
            {{ printf "io.cilium.k8s.namespace.labels.%s" $k }}: {{ $v | quote }}
            {{- end }}
            {{- end }}
            {{- with .Values.networkPolicy.metricsIngress.podSelector.matchLabels }}
            {{- range $k, $v := . }}
            {{ $k }}: {{ $v | quote }}
            {{- end }}
            {{- end }}
          {{- with .Values.networkPolicy.metricsIngress.podSelector.matchExpressions }}
          matchExpressions:
            {{- toYaml . | nindent 12 }}
          {{- end }}
      {{- end }}
    {{- if hasKey $api "ingress" }}
    - toPorts:
        - ports:
            - port: {{ $api.port | quote }}
              protocol: TCP
      {{- if or $api.ingress.namespaceSelector $api.ingress.podSelector }}
      fromEndpoints:
        - matchLabels:
            {{- with $api.ingress.namespaceSelector.matchLabels }}
            {{- range $k, $v := . }}
            {{ printf "io.cilium.k8s.namespace.labels.%s" $k }}: {{ $v | quote }}
            {{- end }}
            {{- end }}
            {{- with $api.ingress.podSelector.matchLabels }}
            {{- range $k, $v := . }}
            {{ $k }}: {{ $v | quote }}
            {{- end }}
            {{- end }}
          {{- with $api.ingress.podSelector.matchExpressions }}
          matchExpressions:
            {{- toYaml . | nindent 12 }}
          {{- end }}
      {{- end }}
    {{- end }}
    {{- if eq $pod.component "controller" }}
    {{- with .Values.networkPolicy.cilium.extraIngress }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
    {{- end }}
  egress:
    - toEndpoints:
        - matchLabels:
            k8s:io.kubernetes.pod.namespace: kube-system
            k8s:k8s-app: kube-dns
      toPorts:
        - ports:
            - port: "53"
              protocol: ANY
          rules:
            dns:
              - matchPattern: {{ printf "%s*" .Values.substrate.ateApiServerName | quote }}
              - matchPattern: {{ printf "%s*" .Values.substrate.routerServerName | quote }}
              {{- if $kubeAPI }}
              - matchPattern: "kubernetes.default.svc*"
              {{- end }}
              {{- range .Values.networkPolicy.cilium.dnsHostnames }}
              - matchName: {{ . | quote }}
              {{- end }}
              {{- range .Values.networkPolicy.cilium.dnsPatterns }}
              - matchPattern: {{ . | quote }}
              {{- end }}
              {{- if $oidc.host }}
              - matchName: {{ $oidc.host | quote }}
              {{- end }}
              {{- with $oidc.clusterHost }}
              - matchPattern: {{ printf "%s*" . | quote }}
              {{- end }}
              {{- with $oidc.clusterFQDN }}
              {{- /* The * above does not match dots, and resolvers add the cluster domain. */}}
              - matchName: {{ . | quote }}
              {{- end }}
    - toEndpoints:
        - matchLabels:
            k8s:io.kubernetes.pod.namespace: {{ $substrateNS | quote }}
            app: ate-api-server
      toPorts:
        - ports:
            - port: "443"
              protocol: TCP
    - toEndpoints:
        - matchLabels:
            k8s:io.kubernetes.pod.namespace: {{ $substrateNS | quote }}
            app: atenet-router
      toPorts:
        - ports:
            - port: "443"
              protocol: TCP
            - port: "8443"
              protocol: TCP
    {{- if $oidc.substrateIDP }}
    - toEndpoints:
        - matchLabels:
            k8s:io.kubernetes.pod.namespace: {{ $substrateNS | quote }}
            app: ate-idp-server
      toPorts:
        - ports:
            - port: "443"
              protocol: TCP
            - port: "8443"
              protocol: TCP
    {{- end }}
    - toFQDNs:
        {{- range .Values.networkPolicy.cilium.dnsHostnames }}
        - matchName: {{ . | quote }}
        {{- end }}
        {{- range .Values.networkPolicy.cilium.dnsPatterns }}
        - matchPattern: {{ . | quote }}
        {{- end }}
      toPorts:
        - ports:
            - port: "443"
              protocol: TCP
    {{- if $oidc.host }}
    - toFQDNs:
        - matchName: {{ $oidc.host | quote }}
      toPorts:
        - ports:
            - port: {{ $oidc.port | quote }}
              protocol: TCP
    {{- end }}
    {{- if $kubeAPI }}
    - toEntities:
        - kube-apiserver
      toPorts:
        - ports:
            - port: {{ default "6443" .Values.networkPolicy.cilium.kubeApiserverPort | quote }}
              protocol: TCP
    {{- end }}
    {{- with .Values.networkPolicy.cilium.extraEgress }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
{{- end -}}
{{- end -}}
