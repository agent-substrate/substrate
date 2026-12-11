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

"""Prometheus observer running configured PromQL instant queries at teardown."""

import json
import logging
import math
import os
from pathlib import Path
import re
import time
from typing import Any
import urllib.error
import urllib.parse
import urllib.request

from pydantic import Field, StrictStr, field_validator

from .base import OBSERVERS, Model, ObserverResult, parse

logger = logging.getLogger(__name__)

DEFAULT_PROMETHEUS_URL = "http://prometheus.benchmarking.svc.cluster.local:9090"
QUERY_TIMEOUT_S = 15.0

_QUERY_NAME_RE = re.compile(r"^[a-zA-Z0-9_]+$")
_VAR_RE = re.compile(r"\$\{([^}]+)\}")
KNOWN_TEMPLATE_VARS = frozenset({
    "POD",
    "RUN_START_TS",
    "RUN_END_TS",
    "RUN_DURATION_S",
    "STEADY_START_TS",
    "STEADY_END_TS",
    "STEADY_WINDOW_S",
})


class PrometheusQuery(Model):
    """One PromQL instant query to run during final_observation."""

    name: StrictStr
    promql: StrictStr

    @field_validator("name")
    @classmethod
    def _check_name(cls, value: str) -> str:
        if not _QUERY_NAME_RE.fullmatch(value):
            raise ValueError(f"query name {value!r} must match {_QUERY_NAME_RE.pattern}")
        return value

    @field_validator("promql")
    @classmethod
    def _check_promql(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("promql must be non-empty")
        unknown = sorted(set(_VAR_RE.findall(value)) - KNOWN_TEMPLATE_VARS)
        if unknown:
            allowed = ", ".join(sorted(KNOWN_TEMPLATE_VARS))
            raise ValueError(
                f"unknown template variable(s) {', '.join(unknown)}; allowed: {allowed}"
            )
        return value


class PrometheusObserverConfig(Model):
    """Validated config for a Prometheus observer entry."""

    url: StrictStr | None = None
    queries: list[PrometheusQuery] = Field(min_length=1)

    @field_validator("url")
    @classmethod
    def _check_url(cls, value: str | None) -> str | None:
        if value is None:
            return None
        parsed = urllib.parse.urlparse(value.strip())
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise ValueError(f"invalid prometheus url {value!r}")
        return value.strip().rstrip("/")

    @field_validator("queries")
    @classmethod
    def _unique_names(cls, queries: list[PrometheusQuery]) -> list[PrometheusQuery]:
        seen: set[str] = set()
        for q in queries:
            if q.name in seen:
                raise ValueError(f"duplicate query name {q.name!r}")
            seen.add(q.name)
        return queries


def _parse_finite_float(raw: Any) -> float | None:
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return None
    return val if math.isfinite(val) else None


def _ts_pair(meta: dict[str, Any], start_key: str, end_key: str) -> tuple[int, int] | None:
    try:
        start_ts, end_ts = int(meta[start_key]), int(meta[end_key])
    except (KeyError, TypeError, ValueError):
        return None
    return (start_ts, end_ts) if end_ts > start_ts else None


def _summary_context(
    artifacts_dir: Path, fallback_start: int, fallback_end: int
) -> tuple[str | None, int, int, int, int, bool]:
    """Read (prom_url, run_start, run_end, steady_start, steady_end, from_summary)."""
    meta: dict[str, Any] = {}
    summary_path = artifacts_dir / "server_summary.json"
    if summary_path.is_file():
        try:
            doc = json.loads(summary_path.read_text(encoding="utf-8"))
            if isinstance(doc, dict) and isinstance(doc.get("metadata"), dict):
                meta = doc["metadata"]
        except (OSError, ValueError):
            pass

    run_start, run_end = _ts_pair(meta, "start_ts", "end_ts") or (fallback_start, fallback_end)
    steady = _ts_pair(meta, "steady_start_ts", "steady_end_ts")
    steady_start, steady_end = steady if steady is not None else (run_start, run_end)
    raw_url = meta.get("prom_url")
    prom_url = raw_url.strip().rstrip("/") if isinstance(raw_url, str) and raw_url.strip() else None
    return prom_url, run_start, run_end, steady_start, steady_end, steady is not None


def _query_instant(
    base_url: str,
    promql: str,
    eval_ts: int,
    timeout_s: float = QUERY_TIMEOUT_S,
) -> tuple[str, Any]:
    """Execute one Prometheus /api/v1/query request and return (resultType, result)."""
    params = urllib.parse.urlencode({"query": promql, "time": str(eval_ts)})
    req = urllib.request.Request(
        f"{base_url}/api/v1/query?{params}",
        headers={"User-Agent": "Substrate-Locust-Observer"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = None
        try:
            err_body = json.loads(exc.read().decode("utf-8", errors="replace"))
            if isinstance(err_body, dict) and err_body.get("error"):
                detail = str(err_body["error"])
        except Exception:
            detail = None
        if detail:
            raise ValueError(f"prometheus HTTP {exc.code}: {detail}") from None
        raise
    if not isinstance(payload, dict) or payload.get("status") != "success":
        err = payload.get("error") if isinstance(payload, dict) else "unexpected response"
        raise ValueError(f"prometheus query failed: {err or 'unknown error'}")
    data = payload.get("data")
    if not isinstance(data, dict):
        raise ValueError("prometheus response missing data object")
    return str(data.get("resultType") or ""), data.get("result")


def _parse_result(result_type: str, raw_result: Any) -> tuple[float | None, list[dict[str, Any]]]:
    """Parse a Prometheus scalar/vector result into `(single_value, series_list)`."""
    if result_type == "scalar":
        if not isinstance(raw_result, list) or len(raw_result) < 2:
            raise ValueError("malformed scalar result from prometheus")
        val = _parse_finite_float(raw_result[1])
        return val, [{"metric": {}, "value": val}]
    if result_type == "vector":
        if not isinstance(raw_result, list):
            raise ValueError("malformed vector result from prometheus")
        parsed: list[dict[str, Any]] = []
        for item in raw_result:
            if not isinstance(item, dict):
                continue
            pair = item.get("value")
            val = (
                _parse_finite_float(pair[1])
                if isinstance(pair, list) and len(pair) >= 2
                else None
            )
            parsed.append({"metric": item.get("metric") or {}, "value": val})
        return (parsed[0]["value"] if len(parsed) == 1 else None), parsed
    raise ValueError(
        f"unsupported prometheus resultType {result_type!r}; expected 'vector' or 'scalar'"
    )


class PrometheusObserver:
    """Final-observation Prometheus observer writing JSON under artifacts/prometheus/."""

    def __init__(self) -> None:
        self._name: str = ""
        self._cfg: PrometheusObserverConfig | None = None
        self._out_dir: Path | None = None
        self._start_ts: int = 0
        self._logger = logger

    def start(self, name: str, config: dict[str, Any], out_dir: Path) -> None:
        self._name = name
        self._cfg = parse(PrometheusObserverConfig, config)
        self._out_dir = out_dir
        self._start_ts = int(time.time())
        self._logger = logging.getLogger(f"{__name__}.{name}")

    def final_observation(self) -> ObserverResult:
        if self._cfg is None or self._out_dir is None:
            return ObserverResult(status="error", error="observer not started")

        summary_url, run_start_ts, run_end_ts, steady_start_ts, steady_end_ts, steady_from_summary = (
            _summary_context(self._out_dir.parent, self._start_ts, int(time.time()))
        )
        run_duration_s = max(run_end_ts - run_start_ts, 1)
        steady_window_s = max(steady_end_ts - steady_start_ts, 1)
        prom_url = self._cfg.url or summary_url or DEFAULT_PROMETHEUS_URL
        pod = os.environ.get("HOSTNAME", "") if os.environ.get("KUBERNETES_SERVICE_HOST") else ""
        variables = {
            "POD": pod,
            "RUN_START_TS": str(run_start_ts),
            "RUN_END_TS": str(run_end_ts),
            "RUN_DURATION_S": str(run_duration_s),
            "STEADY_START_TS": str(steady_start_ts),
            "STEADY_END_TS": str(steady_end_ts),
            "STEADY_WINDOW_S": str(steady_window_s),
        }

        values: dict[str, float | None] = {}
        series: dict[str, list[dict[str, Any]]] = {}
        errors: dict[str, str] = {}
        succeeded = 0
        failed = 0

        for q in self._cfg.queries:
            if not pod and "${POD}" in q.promql:
                self._logger.warning(
                    "query %s references ${POD} outside Kubernetes; substituting empty string",
                    q.name,
                )
            rendered = _VAR_RE.sub(lambda m: variables[m.group(1)], q.promql)
            try:
                result_type, raw_result = _query_instant(
                    prom_url, rendered, steady_end_ts, QUERY_TIMEOUT_S
                )
                values[q.name], series[q.name] = _parse_result(result_type, raw_result)
                succeeded += 1
            except Exception as exc:
                msg = str(exc) or type(exc).__name__
                errors[q.name] = msg
                values[q.name] = None
                series[q.name] = []
                failed += 1
                self._logger.warning("query %s failed: %s", q.name, msg)

        output = {
            "name": self._name,
            "url": prom_url,
            "metadata": {
                "pod": pod,
                "run_start_ts": run_start_ts,
                "run_end_ts": run_end_ts,
                "run_duration_s": run_duration_s,
                "steady_start_ts": steady_start_ts,
                "steady_end_ts": steady_end_ts,
                "steady_window_s": steady_window_s,
                "steady_window_from_summary": steady_from_summary,
            },
            "values": values,
            "series": series,
            "errors": errors,
        }
        self._out_dir.mkdir(parents=True, exist_ok=True)
        (self._out_dir / f"{self._name}.json").write_text(
            json.dumps(output, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )

        counts = {"queries": len(self._cfg.queries), "succeeded": succeeded, "failed": failed}
        if failed:
            err_summary = "; ".join(f"{k}: {v}" for k, v in errors.items())
            return ObserverResult(status="error", error=err_summary, counts=counts)
        return ObserverResult(status="ok", counts=counts)


OBSERVERS["prometheus"] = PrometheusObserver
