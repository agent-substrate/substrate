# Copyright 2026 The Agent Substrate Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""AdaptiveLoadSessionSpec builder for the Nighthawk egress gateway benchmark."""

from typing import Any

from nighthawk_common.spec import (
    PERMISSIVE_FAILURE_PREDICATES,
    build_session_spec,
)

UPSTREAM_SNI = "nighthawk-server.nighthawk.svc"
ACTOR_TRUST_BUNDLE = "/run/ate/egress-trust-bundle/trust-bundle.pem"
UPSTREAM_TLS_TYPE_URL = (
    "type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.UpstreamTlsContext"
)
MODE_URIS: dict[str, str] = {
    "http": f"http://{UPSTREAM_SNI}:80/",
    "mitm": f"https://{UPSTREAM_SNI}:443/",
    "passthrough": f"https://{UPSTREAM_SNI}:8443/",
}

DEFAULT_CONCURRENCY = 16
DEFAULT_CONNECTIONS = 16
DEFAULT_MAX_PENDING = 32
DEFAULT_INITIAL_RPS = 500
DEFAULT_EXP_FACTOR = 2.0
DEFAULT_MEASURING_PERIOD_S = 20
DEFAULT_CONVERGENCE_DEADLINE_S = 600
DEFAULT_TESTING_STAGE_S = 60
DEFAULT_SUCCESS_RATE_THRESHOLD = 0.998
DEFAULT_SEND_RATE_THRESHOLD = 0.9
DEFAULT_TAIL_LATENCY_SLO_MS = 25.0


def build_egress_session_spec(mode: str, *, servicedns_ca_pem: str | None = None) -> dict[str, Any]:
    target_uri = MODE_URIS[mode]
    traffic_template: dict[str, Any] = {
        "uri": target_uri,
        "concurrency": str(DEFAULT_CONCURRENCY),
        "connections": DEFAULT_CONNECTIONS,
        "max_pending_requests": DEFAULT_MAX_PENDING,
        "open_loop": True,
        "request_options": {"request_method": "GET", "request_headers": []},
        "failure_predicates": dict(PERMISSIVE_FAILURE_PREDICATES),
    }
    if target_uri.startswith("https://"):
        if mode == "mitm":
            trusted_ca: dict[str, str] = {"filename": ACTOR_TRUST_BUNDLE}
        else:
            if not servicedns_ca_pem or not servicedns_ca_pem.strip():
                raise ValueError("passthrough mode requires non-empty servicedns_ca_pem")
            trusted_ca = {"inline_string": servicedns_ca_pem}
        traffic_template["transport_socket"] = {
            "name": "envoy.transport_sockets.tls",
            "typed_config": {
                "@type": UPSTREAM_TLS_TYPE_URL,
                "sni": UPSTREAM_SNI,
                "common_tls_context": {
                    "tls_params": {"tls_maximum_protocol_version": "TLSv1_3"},
                    "alpn_protocols": ["http/1.1"],
                    "validation_context": {
                        "trusted_ca": trusted_ca,
                        "match_typed_subject_alt_names": [
                            {
                                "san_type": "DNS",
                                "matcher": {"exact": UPSTREAM_SNI},
                            },
                        ],
                    },
                },
            },
        }

    return build_session_spec(
        traffic_template,
        client_concurrency=DEFAULT_CONCURRENCY,
        initial_total_rps=DEFAULT_INITIAL_RPS,
        exponential_factor=DEFAULT_EXP_FACTOR,
        measuring_period_s=DEFAULT_MEASURING_PERIOD_S,
        convergence_deadline_s=DEFAULT_CONVERGENCE_DEADLINE_S,
        testing_stage_duration_s=DEFAULT_TESTING_STAGE_S,
        success_rate_threshold=DEFAULT_SUCCESS_RATE_THRESHOLD,
        send_rate_threshold=DEFAULT_SEND_RATE_THRESHOLD,
        tail_latency_slo_ms=DEFAULT_TAIL_LATENCY_SLO_MS,
    )
