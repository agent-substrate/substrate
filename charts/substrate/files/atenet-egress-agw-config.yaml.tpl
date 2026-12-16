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

The data of the atenet-egress-agentgateway-substrate-config ConfigMap,
rendered with tpl in templates/atenet-egress-agw.yaml.
*/ -}}
{{- $upstreamRoot := "/etc/ssl/certs/ca-certificates.crt" }}
{{- if .Values.atenetEgress.upstreamCABundle.configMap }}
{{- $upstreamRoot = "/run/egress-upstream-ca/ca-bundle.pem" }}
{{- end }}
config.yaml: |
  # yaml-language-server: $schema=https://agentgateway.dev/schema/config
  frontendPolicies:
    connect:
      mode: tunnel
    accessLog:
      add:
        substrate.connect.authority: '(destination.address.contains(":") ? "[" + destination.address + "]" : destination.address) + ":" + string(destination.port)'
    # Authorize the actor identity at CONNECT-accept, before any tunnel
    # (HTTP, TLS, or opaque TCP) is terminated. Fails closed when the
    # control plane is unreachable.
    substrateEgressActorResolution:
      host: {{ include "substrate.apiServiceHost" . }}:443
      policies:
        backendTLS:
          cert: /run/podidentity.podcert.ate.dev/credential-bundle.pem
          key: /run/podidentity.podcert.ate.dev/credential-bundle.pem
          root: /run/servicedns-ca/trust-bundle.pem

  # Bind the CONNECT front door to the pod IP so tunnel re-entry selects
  # the wildcard internal listener instead of this gateway again.
  gateways:
    egress:
      port: 8443
      bindAddress: $POD_IP
      protocol: HTTPS
      tls:
        cert: /run/servicedns.podcert.ate.dev/credential-bundle.pem
        key: /run/servicedns.podcert.ate.dev/credential-bundle.pem
        root: /run/actor-id-ca-certs/ca.crt

  binds:
  - mode: internal
    protocol: AUTO
    listeners:
    - protocol: HTTPS
      tls:
        mode: dynamicCa
        cert: /run/egress-mitm/tls.crt
        key: /run/egress-mitm/tls.key
      routes:
      # WebSocket upgrades need HTTP/1.1 to the origin, so offer only
      # http/1.1 in ALPN.
      - name: websocket-upgrade
        matches:
        - headers:
          - name: Connection
            value:
              regex: '(?i)(^|,)\s*upgrade\s*(,|$)'
          - name: Upgrade
            value:
              regex: '(?i)(^|,)\s*websocket\s*(,|$)'
        backends:
        - dynamic: {}
          policies:
            backendTLS:
              root: {{ $upstreamRoot }}
              alpn: [http/1.1]
        policies:
          substrateEgress: &egressPolicy
            host: {{ include "substrate.apiServiceHost" . }}:443
            policies:
              backendTLS:
                cert: /run/podidentity.podcert.ate.dev/credential-bundle.pem
                key: /run/podidentity.podcert.ate.dev/credential-bundle.pem
                root: /run/servicedns-ca/trust-bundle.pem
{{- /* No providers renders no credentialProviders, so every injection fails closed. */}}
{{- with include "substrate.credentialProviderList" . | fromJsonArray }}
            credentialProviders:
{{- range . }}
            - uriAuthority: {{ .name | quote }}
              {{- if hasKey . "cacheTtl" }}
              cacheTtl: {{ .cacheTtl | quote }}
              {{- end }}
              target:
                host: {{ .address | quote }}
                policies:
                  backendTLS:
                    # The name on the provider's serving certificate: the address host.
                    hostname: {{ regexReplaceAll ":[^:]*$" .address "" | quote }}
                    cert: /run/podidentity.podcert.ate.dev/credential-bundle.pem
                    key: /run/podidentity.podcert.ate.dev/credential-bundle.pem
                    root: /run/servicedns-ca/trust-bundle.pem
{{- end }}
{{- end }}
      - backends:
        - dynamic: {}
          policies:
            backendTLS:
              root: {{ $upstreamRoot }}
        policies:
          substrateEgress: *egressPolicy
    - protocol: HTTP
      routes:
      - backends:
        - dynamic:
            target: '(destination.address.contains(":") ? "[" + destination.address + "]" : destination.address) + ":" + string(destination.port)'
        policies:
          substrateEgress: *egressPolicy
    - protocol: TLS
      tcpRoutes:
      - backends:
        - dynamic: {}
