{{/*
Copyright 2026 The Agent Substrate Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/}}

{{/*
Name of a substrate component object. A release named "substrate" keeps the
names of manifests/ate-install ("ate-api-server", "ate-controller", ...). Any
other release name prefixes each object with the release name
("team-ate-api-server"). A cluster still runs one Substrate install: the CRDs,
the SandboxConfigs and the podcertificate-controller signers are cluster-wide.

Usage:
  {{ include "substrate.fullname" (list "ate-api-server" .) }}
*/}}
{{- define "substrate.fullname" -}}
{{- $name := index . 0 -}}
{{- $ctx := index . 1 -}}
{{- if eq $ctx.Release.Name "substrate" -}}
{{- $name -}}
{{- else -}}
{{- printf "%s-%s" $ctx.Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/*
OTLP endpoint a signal exports to: otel.endpoint, or empty when the signal is
disabled or otel.endpoint is empty.

Usage:
  {{ include "substrate.otel.signalEndpoint" (list "traces" .) }}
*/}}
{{- define "substrate.otel.signalEndpoint" -}}
{{- $signal := index . 0 -}}
{{- $ctx := index . 1 -}}
{{- $cfg := index $ctx.Values.otel $signal -}}
{{- if $cfg.enabled -}}
{{- $ctx.Values.otel.endpoint -}}
{{- end -}}
{{- end -}}

{{/*
Pod identity env entries and the OTel resource attributes built from them, for
a Go component's main container. The POD_* names come first, because
OTEL_RESOURCE_ATTRIBUTES refers to them.

Usage:
  env:
  {{- include "substrate.otel.resourceEnv" . | nindent 8 }}
*/}}
{{- define "substrate.otel.resourceEnv" -}}
- name: POD_NAME
  valueFrom:
    fieldRef:
      fieldPath: metadata.name
- name: POD_NAMESPACE
  valueFrom:
    fieldRef:
      fieldPath: metadata.namespace
- name: POD_UID
  valueFrom:
    fieldRef:
      fieldPath: metadata.uid
- name: OTEL_RESOURCE_ATTRIBUTES
  value: k8s.namespace.name=$(POD_NAMESPACE),k8s.pod.name=$(POD_NAME),k8s.pod.uid=$(POD_UID),service.instance.id=$(POD_UID)
{{- end -}}

{{/*
OTEL_* env entries for a Go component, as a list of "- name/value" items.
Empty when nothing under .Values.otel is set, so callers can gate the env
key on the result.

Usage:
  {{- with include "substrate.otel.env" . }}
  {{- . | trim | nindent 8 }}
  {{- end }}
*/}}
{{- define "substrate.otel.env" -}}
{{- $otel := .Values.otel -}}
{{- if $otel.endpoint }}
- name: OTEL_EXPORTER_OTLP_ENDPOINT
  value: {{ $otel.endpoint | quote }}
{{- end }}
{{- range $signal := list "traces" "metrics" "logs" }}
{{- $cfg := index $otel $signal }}
{{- if not (include "substrate.otel.signalEndpoint" (list $signal $)) }}
{{- /* Disabled, or enabled with no endpoint: request no OTLP export, since
       otlp without one retries localhost:4317. Enabled metrics keep the
       scraped endpoint with "prometheus"; otherwise the SDK name "none".
       Actor events still go to stdout. */}}
- name: OTEL_{{ upper $signal }}_EXPORTER
  value: {{ ternary "prometheus" "none" (and $cfg.enabled (eq $signal "metrics")) }}
{{- end }}
{{- end }}
{{- if include "substrate.otel.signalEndpoint" (list "logs" .) }}
{{- /* Only logs need turning on: serverboot defaults actor events to stdout.
       Traces and metrics default to OTLP, so they need no such branch.
       Gated on an endpoint, since otlp without one retries localhost:4317. */}}
- name: OTEL_LOGS_EXPORTER
  value: otlp
{{- end }}
{{- if include "substrate.otel.signalEndpoint" (list "traces" .) }}
- name: OTEL_TRACES_SAMPLER
  value: parentbased_traceidratio
- name: OTEL_TRACES_SAMPLER_ARG
  value: {{ $otel.traces.samplingRatio | quote }}
{{- end }}
{{- end -}}

{{/*
Build an image reference for a substrate component binary.

Usage:
  {{ include "substrate.componentImage" (list "ateapi" .) }}

Produces  {image.registry}/{name}:{tag}  where tag is resolved as:
  1. image.tag value, if set and not the sentinel "<none>"
  2. .Chart.AppVersion, if image.tag is empty
  3. no tag (no colon) when image.tag is the sentinel "<none>"

Use the "<none>" sentinel with a ko:// registry to emit refs without a tag, so
`ko resolve` supplies the digest at build time.
*/}}
{{- define "substrate.componentImage" -}}
{{- $name := index . 0 -}}
{{- $ctx := index . 1 -}}
{{/* image.registry is the registry host only, joined onto image.repository,
     so one global.imageRegistry value redirects every image. A path in
     registry would render a doubled prefix that fails only at pod start, so
     it fails the render here instead and names the split. A ko:// registry is
     an importpath prefix for `ko resolve`, so the guard lets it through.
     A trailing slash is dropped, and so is an empty repository. */}}
{{- $own := $ctx.Values.image.registry | trimSuffix "/" -}}
{{- if and (contains "/" $own) (not (hasPrefix "ko://" $own)) -}}
{{- fail (printf "image.registry (%q) carries a path. It is now the registry host only: keep the path in image.repository, e.g. registry: ghcr.io, repository: agent-substrate/substrate." $ctx.Values.image.registry) -}}
{{- end -}}
{{- $registry := (($ctx.Values.global).imageRegistry) | default $own | trimSuffix "/" -}}
{{- $ref := list $registry ($ctx.Values.image.repository | trimAll "/") $name | compact | join "/" -}}
{{- $tag := $ctx.Values.image.tag | default $ctx.Chart.AppVersion -}}
{{- if ne $tag "<none>" -}}
{{- printf "%s:%s" $ref $tag -}}
{{- else -}}
{{- $ref -}}
{{- end -}}
{{- end -}}

{{/*
Rewrite a full image reference ({registry}/{path}:{tag}) onto global.imageRegistry.

Full image references, such as objectStorePlugin.image, are single strings,
some digest-pinned, so the mirror knob has to edit the string. The first path segment is a registry only when
it contains "." or ":" (the containerd rule); otherwise the reference is
docker.io-implied and the mirror is prefixed. The repository path is preserved
either way, so a mirror copies images under their existing paths.

Usage: {{ include "substrate.thirdPartyImage" (list .Values.objectStorePlugin.image .) }}
*/}}
{{- define "substrate.thirdPartyImage" -}}
{{- $ref := index . 0 -}}
{{- $ctx := index . 1 -}}
{{- $mirror := (($ctx.Values.global).imageRegistry) | trimSuffix "/" -}}
{{- if not $mirror -}}
{{- $ref -}}
{{- else -}}
{{- $parts := splitList "/" $ref -}}
{{- $first := first $parts -}}
{{- if and (gt (len $parts) 1) (or (contains "." $first) (contains ":" $first)) -}}
{{- printf "%s/%s" $mirror (join "/" (rest $parts)) -}}
{{- else -}}
{{- printf "%s/%s" $mirror $ref -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
imagePullSecrets for a pod spec: the chart's own list merged (union) with
global.imagePullSecrets. Renders nothing when both are empty.
*/}}
{{- define "substrate.imagePullSecrets" -}}
{{- $merged := concat (.Values.imagePullSecrets | default list) (((.Values.global).imagePullSecrets) | default list) | uniq -}}
{{- if $merged -}}
imagePullSecrets:
{{- toYaml $merged | nindent 0 }}
{{- end -}}
{{- end -}}

{{/*
imagePullPolicy: global.imagePullPolicy when set, IfNotPresent otherwise. One
definition so the fallback cannot drift between pods.
*/}}
{{- define "substrate.imagePullPolicy" -}}
{{- ((.Values.global).imagePullPolicy) | default "IfNotPresent" -}}
{{- end -}}

{{/*
The labels of a pod template: the app selector label, the chart-wide
podLabels, and the component's own labels, which win over podLabels. Neither
may set app, because the workload selects its pods by it.

Usage:
  {{- include "substrate.podLabels" (list "ate-api-server" .Values.ateApi.podLabels .) | nindent 8 }}
*/}}
{{- define "substrate.podLabels" -}}
{{- $app := index . 0 -}}
{{- $ctx := index . 2 -}}
{{- $labels := merge (deepCopy (index . 1 | default dict)) (deepCopy ($ctx.Values.podLabels | default dict)) -}}
{{- if hasKey $labels "app" -}}
{{- fail "podLabels must not set app: the workloads select their pods by it" -}}
{{- end -}}
{{- toYaml (merge (dict "app" $app) $labels) -}}
{{- end -}}

{{/*
The annotations of a pod template: the chart's own, with the chart-wide
podAnnotations over them. Renders nothing when both are empty.

Usage:
  {{- with include "substrate.podAnnotations" (list (dict "prometheus.io/scrape" "true") .) }}
      annotations:
        {{- . | nindent 8 }}
  {{- end }}
*/}}
{{- define "substrate.podAnnotations" -}}
{{- $ctx := index . 1 -}}
{{- with mergeOverwrite (deepCopy (index . 0)) (deepCopy ($ctx.Values.podAnnotations | default dict)) -}}
{{- toYaml . -}}
{{- end -}}
{{- end -}}

{{/*
The data plane of the router and the egress gateway, envoy or agentgateway.
Fails the render on any other value.
*/}}
{{- define "substrate.atenetDataPlane" -}}
{{- if not (has .Values.atenetDataPlane (list "envoy" "agentgateway")) -}}
{{- fail "atenetDataPlane must be envoy or agentgateway" -}}
{{- end -}}
{{- .Values.atenetDataPlane -}}
{{- end -}}

{{/*
The egress gateway's credential providers as a JSON list of {name, address,
cacheTtl}: the bundled k8s.io provider when credentialProvider.enabled, then
atenetEgress.extraCredentialProviders, validated.
*/}}
{{- define "substrate.credentialProviderList" -}}
{{- $providers := list -}}
{{- if .Values.credentialProvider.enabled -}}
{{- $providers = append $providers (dict "name" "k8s.io" "address" (printf "%s.%s.svc:50051" (include "substrate.fullname" (list "k8s-credential-provider" .)) .Release.Namespace)) -}}
{{- end -}}
{{- $seen := dict -}}
{{- range .Values.atenetEgress.extraCredentialProviders -}}
{{- if not .name -}}
{{- fail "atenetEgress.extraCredentialProviders: each provider needs a name" -}}
{{- end -}}
{{- $unknown := omit . "name" "address" "cacheTtl" -}}
{{- if $unknown -}}
{{- fail (printf "atenetEgress.extraCredentialProviders: %s has unknown keys %s; allowed keys are name, address and cacheTtl" .name (keys $unknown | sortAlpha | join ", ")) -}}
{{- end -}}
{{- if eq .name "k8s.io" -}}
{{- fail "atenetEgress.extraCredentialProviders: k8s.io is the bundled provider; set credentialProvider.enabled instead" -}}
{{- end -}}
{{- if hasKey $seen .name -}}
{{- fail (printf "atenetEgress.extraCredentialProviders: duplicate name %q" .name) -}}
{{- end -}}
{{- if not (regexMatch "^[^:]+:[0-9]+$" (.address | default "")) -}}
{{- fail (printf "atenetEgress.extraCredentialProviders: %s needs an address as host:port" .name) -}}
{{- end -}}
{{- if and (hasKey . "cacheTtl") (not (regexMatch "^([0-9]+(ns|us|ms|s|m|h))+$" (toString .cacheTtl))) -}}
{{- fail (printf "atenetEgress.extraCredentialProviders: %s needs cacheTtl in whole ns, us, ms, s, m or h, like 30s or 0s" .name) -}}
{{- end -}}
{{- $_ := set $seen .name true -}}
{{- if and (hasKey . "cacheTtl") (ne $.Values.atenetDataPlane "agentgateway") -}}
{{- fail (printf "atenetEgress.extraCredentialProviders: %s sets cacheTtl, which only atenetDataPlane=agentgateway supports" .name) -}}
{{- end -}}
{{- $providers = append $providers (pick . "name" "address" "cacheTtl") -}}
{{- end -}}
{{- toJson $providers -}}
{{- end -}}

{{/*
The labels and annotations of a component's ServiceAccount: the chart's own
labels plus <component>.serviceAccount.labels, and
<component>.serviceAccount.annotations. A label cannot replace a label of the
chart.

Usage:
  {{- with include "substrate.serviceAccountMetadata" (list "ateController" (dict "apps" "ate-controller") .) }}
  {{- . | trim | nindent 2 }}
  {{- end }}
*/}}
{{- define "substrate.serviceAccountMetadata" -}}
{{- $component := index . 0 -}}
{{- $chartLabels := index . 1 -}}
{{- $ctx := index . 2 -}}
{{- $sa := (index $ctx.Values $component).serviceAccount | default dict -}}
{{- $userLabels := $sa.labels | default dict -}}
{{- range $key, $_ := $chartLabels -}}
{{- if hasKey $userLabels $key -}}
{{- fail (printf "%s.serviceAccount.labels must not set %s: the chart sets it" $component $key) -}}
{{- end -}}
{{- end -}}
{{- with merge (dict) $chartLabels $userLabels }}
labels:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with $sa.annotations }}
annotations:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}

{{/*
The namespace of podcertificate-controller and its CA pool Secrets, which
stay apart from the workloads in the release namespace.
*/}}
{{- define "substrate.podcertNamespace" -}}
{{- .Values.podcertificateController.namespace | default "podcertificate-controller-system" -}}
{{- end -}}

{{/* The API signs actor JWTs with the issuer served by the discovery endpoint. */}}
{{- define "substrate.actorJWTIssuer" -}}
{{- .Values.ateApi.actorJWTIssuer | default (printf "https://%s.%s.svc" (include "substrate.fullname" (list "idp" .)) .Release.Namespace) -}}
{{- end -}}

{{- define "substrate.postgres.readWriteSecretName" -}}
{{- .Values.postgres.readWriteConnectionStringSecretRef.name -}}
{{- end -}}

{{- define "substrate.postgres.ownerSecretName" -}}
{{- .Values.postgres.ownerConnectionStringSecretRef.name -}}
{{- end -}}

{{/*
The mTLS SPIFFE IDs that hold a gateway role in ate-api-server, as JSON. Unset
gives the role to the gateway of this release, or to no client when that
gateway is disabled. [] gives the role to no client.

Usage:
  {{ include "substrate.gatewaySPIFFEIDs" (list .Values.ateApi.ingressRouterSPIFFEIDs "atenet-router" .Values.atenetRouter.enabled .) }}
*/}}
{{- define "substrate.gatewaySPIFFEIDs" -}}
{{- $ids := index . 0 -}}
{{- $name := index . 1 -}}
{{- $enabled := index . 2 -}}
{{- $ctx := index . 3 -}}
{{- if and (kindIs "invalid" $ids) $enabled -}}
{{- $ids = list (printf "spiffe://cluster.local/ns/%s/sa/%s" $ctx.Release.Namespace (include "substrate.fullname" (list $name $ctx))) -}}
{{- else if not $ids -}}
{{- /* One empty value: ate-api-server and ate-controller read it as no ID. */ -}}
{{- $ids = list "" -}}
{{- end -}}
{{- toJson $ids -}}
{{- end -}}

{{/*
The SPIFFE IDs for --worker-ingress-allowed-spiffe-ids of ate-controller, as
JSON. Unset gives no ID, so the chart passes no argument and ate-controller
uses the ID of --router-service-account. [] gives one empty value, which admits
no router. While the router of this release is enabled, a list must hold its ID.

Usage:
  {{ include "substrate.workerIngressAllowedSPIFFEIDs" . }}
*/}}
{{- define "substrate.workerIngressAllowedSPIFFEIDs" -}}
{{- $allowed := .Values.ateController.workerIngressAllowedSPIFFEIDs -}}
{{- $routerEnabled := .Values.atenetRouter.enabled -}}
{{- /* null, the default, has the kind "invalid". */ -}}
{{- if not (or (kindIs "invalid" $allowed) (kindIs "slice" $allowed)) -}}
{{- fail "ateController.workerIngressAllowedSPIFFEIDs takes a list of SPIFFE IDs" -}}
{{- end -}}
{{- if kindIs "invalid" $allowed -}}
{{- toJson list -}}
{{- else -}}
{{- if $routerEnabled -}}
{{- $releaseRouterID := include "substrate.gatewaySPIFFEIDs" (list nil "atenet-router" true .) | fromJsonArray | first -}}
{{- if not (has $releaseRouterID $allowed) -}}
{{- fail (printf "ateController.workerIngressAllowedSPIFFEIDs must include %s when atenetRouter.enabled is true: each worker admits only the listed routers" $releaseRouterID) -}}
{{- end -}}
{{- end -}}
{{- include "substrate.gatewaySPIFFEIDs" (list $allowed "atenet-router" $routerEnabled .) -}}
{{- end -}}
{{- end -}}

{{/*
substrate.apiServiceHost is the in-cluster DNS name of the ate-api-server
Service, <api Service>.<release namespace>.svc. Pass the root context.
*/}}
{{- define "substrate.apiServiceHost" -}}
{{ include "substrate.fullname" (list "api" .) }}.{{ .Release.Namespace }}.svc
{{- end }}

{{/*
substrate.authenticationProviders is the JWT providers of the API server's
authentication config, from ateApi.authentication, as JSON. It renders nothing
when neither issuer nor jwtProviders is set. issuer is a shortcut for one
provider, the one the bootstrap Job creates. The checks are the ones
ate-api-server makes at startup, so a mistake fails the render instead.
*/}}
{{- define "substrate.authenticationProviders" -}}
{{- $auth := .Values.ateApi.authentication | default dict -}}
{{- $issuer := $auth.issuer | default "" -}}
{{- $providers := $auth.jwtProviders | default list -}}
{{- $unknown := omit $auth "issuer" "jwtProviders" -}}
{{- if $unknown -}}
{{- fail (printf "ateApi.authentication has unknown keys %s: set issuer or jwtProviders" (keys $unknown | sortAlpha | join ", ")) -}}
{{- end -}}
{{- if and $issuer $providers -}}
{{- fail "ateApi.authentication.issuer and ateApi.authentication.jwtProviders are mutually exclusive: set one or the other" -}}
{{- end -}}
{{- if $issuer -}}
{{- $p := dict "name" "kubernetes" "issuer" $issuer "audiences" (list (include "substrate.apiServiceHost" .)) -}}
{{- /* The in-cluster discovery endpoint needs the cluster CA and a ServiceAccount token. */ -}}
{{- if has $issuer (list "https://kubernetes.default.svc" "https://kubernetes.default.svc.cluster.local") -}}
{{- $_ := set $p "certificateAuthorityFile" "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt" -}}
{{- $_ := set $p "discoveryTokenFile" "/var/run/secrets/kubernetes.io/serviceaccount/token" -}}
{{- end -}}
{{- $providers = list $p -}}
{{- end -}}
{{- $names := dict -}}
{{- $issuers := dict -}}
{{- range $i, $p := $providers -}}
{{- $field := ternary "ateApi.authentication.issuer" (printf "ateApi.authentication.jwtProviders[%d]" $i) (not (empty $issuer)) -}}
{{- if not (kindIs "map" $p) -}}
{{- fail (printf "%s must be a map" $field) -}}
{{- end -}}
{{- $extra := omit $p "name" "issuer" "audiences" "certificateAuthorityFile" "discoveryTokenFile" -}}
{{- if $extra -}}
{{- fail (printf "%s has unknown keys %s: the allowed keys are name, issuer, audiences, certificateAuthorityFile and discoveryTokenFile" $field (keys $extra | sortAlpha | join ", ")) -}}
{{- end -}}
{{- if or (not (kindIs "string" $p.name)) (not $p.name) -}}
{{- fail (printf "%s.name is required" $field) -}}
{{- end -}}
{{- if hasKey $names $p.name -}}
{{- fail (printf "ateApi.authentication.jwtProviders has a duplicate name %q" $p.name) -}}
{{- end -}}
{{- $_ := set $names $p.name true -}}
{{- if or (not (kindIs "string" $p.issuer)) (not (regexMatch "^https://([^/?#\\s@:]+|\\[[0-9a-fA-F:]+\\])(:[0-9]+)?(/[^?#\\s]*)?$" $p.issuer)) -}}
{{- fail (printf "%s must be an HTTPS URL without query or fragment" (ternary $field (printf "%s.issuer" $field) (not (empty $issuer)))) -}}
{{- end -}}
{{- if hasKey $issuers $p.issuer -}}
{{- fail (printf "ateApi.authentication.jwtProviders has a duplicate issuer %q" $p.issuer) -}}
{{- end -}}
{{- $_ := set $issuers $p.issuer true -}}
{{- if or (not (kindIs "slice" $p.audiences)) (not $p.audiences) -}}
{{- fail (printf "%s.audiences must contain at least one audience" $field) -}}
{{- end -}}
{{- range $p.audiences -}}
{{- if or (not (kindIs "string" .)) (not .) -}}
{{- fail (printf "%s.audiences must not contain an empty audience" $field) -}}
{{- end -}}
{{- end -}}
{{- range $key := list "certificateAuthorityFile" "discoveryTokenFile" -}}
{{- if and (hasKey $p $key) (not (kindIs "string" (get $p $key))) -}}
{{- fail (printf "%s.%s must be a string" $field $key) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- with $providers }}{{ toJson . }}{{ end -}}
{{- end }}
