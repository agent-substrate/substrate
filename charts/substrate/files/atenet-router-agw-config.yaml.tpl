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

The data of the atenet-router-agentgateway-config ConfigMap,
rendered with tpl in templates/atenet-router-agw.yaml.
*/ -}}
config.yaml: |
  # yaml-language-server: $schema=https://agentgateway.dev/schema/config
  config:
    statsAddr: 0.0.0.0:15020
    backend:
      # Actor CONNECT authorities resolve through the worker atunnel.
      allowDynamicLoopback: true

{{- $traces := include "substrate.otel.signalEndpoint" (list "traces" .) }}
{{- $logs := include "substrate.otel.signalEndpoint" (list "logs" .) }}
  frontendPolicies:
    networkAuthorization:
      rules:
      - allow: >-
          source.spiffeId in {{ .Values.atenetRouter.ingressAllowedSPIFFEIDs | default list | toJson }}
{{- if $traces }}
    tracing:
      host: $AGENTGATEWAY_OTLP_TRACES_ADDRESS
      protocol: grpc
      randomSampling: {{ .Values.otel.traces.samplingRatio }}
{{- end }}
{{- if $logs }}
    # Unsampled per-request access log. It carries the ate.* actor
    # attribution, which the sampled traces cannot be aggregated on.
    # `fields` stays unset so the OTLP sink inherits the full field set.
    accessLog:
      otlp:
        host: $AGENTGATEWAY_OTLP_LOGS_ADDRESS
        protocol: grpc
{{- end }}

  backends:
  - name: dynamic
    dynamic: {}
    policies:
      http:
        version: HTTP/1.1
      backendTunnel:
        proxy:
          backend: /dynamic
        mode: connect
        policies:
          backendTLS:
            cert: /run/podidentity.podcert.ate.dev/credential-bundle.pem
            key: /run/podidentity.podcert.ate.dev/credential-bundle.pem
            root: /run/podidentity.podcert.ate.dev/trust-bundle.pem
            insecureHost: true

  gateways:
    https:
      port: 8443
      protocol: HTTPS
      tls:
        cert: /run/servicedns.podcert.ate.dev/credential-bundle.pem
        key: /run/servicedns.podcert.ate.dev/credential-bundle.pem
        root: /run/podidentity.podcert.ate.dev/trust-bundle.pem

  routes:
  - name: substrate-actors
    gateways:
    - https
    matches:
    - path:
        pathPrefix: /
    policies: &substrate-ingress
      substrateIngress:
        host: {{ include "substrate.apiServiceHost" . }}:443
        requestParking:
          budget: {{ .Values.atenetRouter.requestParking.budget | quote }}
        # AgentGateway only uses atunnel's CONNECT listener.
        connectTargetPort: 8443
        policies:
          http:
            requestTimeout: {{ .Values.atenetRouter.requestTimeout | quote }}
          backendTLS:
            cert: /run/podidentity.podcert.ate.dev/credential-bundle.pem
            key: /run/podidentity.podcert.ate.dev/credential-bundle.pem
            root: /run/servicedns-ca/trust-bundle.pem
    backends:
    - backend: /dynamic
  - name: substrate-actors-grpc
    gateways:
    - https
    matches: &grpc-matches
    - method: POST
      headers:
      - name: content-type
        value:
          regex: '(?i)^application/grpc([+;].*)?$'
    policies: *substrate-ingress
    backends: &grpc-backends
    - backend: /dynamic
      policies:
        http:
          version: HTTP/2.0

  # Terminate client CONNECT before internal HTTP routing.
  binds:
  - port: 8444
    tunnelProtocol: connect
    listeners:
    - protocol: HTTPS
      tls:
        cert: /run/servicedns.podcert.ate.dev/credential-bundle.pem
        key: /run/servicedns.podcert.ate.dev/credential-bundle.pem
        root: /run/podidentity.podcert.ate.dev/trust-bundle.pem
      routes: []
  - mode: internal
    listeners:
    - protocol: HTTP
      routes:
      - name: substrate-actors-tunneled
        matches:
        - path:
            pathPrefix: /
        policies: *substrate-ingress
        backends:
        - backend: /dynamic
      - name: substrate-actors-tunneled-grpc
        matches: *grpc-matches
        policies: *substrate-ingress
        backends: *grpc-backends
