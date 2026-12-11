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

"""Boomer-tunable runtime flags.

Flag registration lives in the modules that own each flag:
  * --trace-probability             → common.trace.init_tracing
  * --min-wait-time / --max-wait-time → common.wait_time.init_wait_time
  * --min-live-time / --max-live-time → common.wait_time.init_wait_time
  * --resume-mode                   → common.resume_mode.add_resume_mode_arguments
  * --lifecycle-mode                → common.lifecycle_mode.add_lifecycle_mode_arguments
  * --durdir-*                      → common.durdir_config.add_durdir_arguments
  * --mem-target / --mem-churn / --mem-read → common.memload_config.add_memload_arguments
  * --cpu-cores / --cpu-duty-cycle  → common.cpuload_config.add_cpuload_arguments
  * --max-pings-per-wake            → common.ping_config.add_ping_arguments
  * --target-rps / --burst-size     → common.rate_config.add_rate_arguments

This module ties them together so boomer-Go workers can pick up the values
the operator set in the web UI form:
  * init_boomer_config(): ensures the owning init_*() hooks have run, then
    serves the current parsed values at /boomer-config on the master.
  * build_config_json(): parses an argv list and returns the JSON payload
    that runner.py hands to boomer-worker via --config-json in headless
    mode (no web UI to fetch from).
  * serve_config_headless(): the same /boomer-config payload from a plain
    HTTP server, for a headless run whose values change while it runs.

_FLAGS is the set of keys the payload carries. The Go side takes the payload
as an arbitrary JSON object, and the user class a worker runs reads and
validates the keys it documents (the dynconfig.Typed codec it registers with
its userclass.Entry), so a flag added here needs a matching field in the
class that consumes it.
"""

import argparse
import json
import logging
import os
import threading
from collections.abc import Iterable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

logger = logging.getLogger(__name__)

# Boomer-tunable flags and their types. CLI form ("--foo-bar") is converted
# to the attribute / JSON-key form ("foo_bar") by _attr().
_FLAGS = {
    "--trace-probability": float,
    "--min-wait-time": float,
    "--max-wait-time": float,
    "--min-live-time": float,
    "--max-live-time": float,
    "--durdir-file-size-bytes": int,
    "--resume-mode": str,
    "--lifecycle-mode": str,
    "--durdir-read-mode": str,
    "--durdir-template": str,
    "--mem-target": str,
    "--mem-churn": str,
    "--mem-read": str,
    "--cpu-cores": int,
    "--cpu-duty-cycle": float,
    "--max-pings-per-wake": int,
    "--sweperf-template": str,
    "--sweperf-total-steps": int,
    "--sweperf-num-cycles": int,
    "--sweperf-poll-interval-ms": int,
    "--sweperf-resume-retry-budget": float,
    "--agentsession-script": str,
    "--agentsession-script-file": str,
    "--agentsession-think-scale": float,
    "--agentsession-snapshot-steps": str,
    "--agentsession-phase-in": float,
    "--agentsession-resume-retry-budget": float,
    "--agentsession-awake": int,
    "--total-actors": int,
    "--spawn-concurrency": int,
    "--actor-deadline": float,
    "--target-rps": float,
    "--burst-size": int,
}


def _attr(flag: str) -> str:
    return flag.lstrip("-").replace("-", "_")


def parse_workload_config(raw: str | None) -> dict[str, Any]:
    """Parse and validate the WORKLOAD_CONFIG JSON object.

    Returns {} when raw is None or empty. Validates sweperf_tasks so malformed
    configs fail before starting load.
    """
    if not raw or not raw.strip():
        return {}
    try:
        obj = json.loads(raw)
    except json.JSONDecodeError as e:
        raise ValueError(f"WORKLOAD_CONFIG is not valid JSON: {e}") from e
    if not isinstance(obj, dict):
        raise ValueError("WORKLOAD_CONFIG must be a JSON object")
    if "sweperf_tasks" in obj:
        tasks = obj["sweperf_tasks"]
        if not isinstance(tasks, list) or not tasks:
            raise ValueError("WORKLOAD_CONFIG sweperf_tasks must be a non-empty list")
        seen: set[str] = set()
        for i, item in enumerate(tasks):
            if not isinstance(item, dict):
                raise ValueError(f"WORKLOAD_CONFIG sweperf_tasks[{i}] must be a JSON object")
            tmpl = item.get("template")
            steps = item.get("steps")
            if not isinstance(tmpl, str) or not tmpl.strip():
                raise ValueError(
                    f"WORKLOAD_CONFIG sweperf_tasks[{i}].template must be a non-empty string"
                )
            if isinstance(steps, bool) or not isinstance(steps, int) or steps <= 0:
                raise ValueError(
                    f"WORKLOAD_CONFIG sweperf_tasks[{i}].steps must be a positive integer"
                )
            if tmpl in seen:
                raise ValueError(f"WORKLOAD_CONFIG sweperf_tasks has duplicate template {tmpl!r}")
            seen.add(tmpl)
    return obj


def build_config_json(
    argv: Iterable[str], workload_config: dict[str, Any] | None = None
) -> str:
    """Parse `argv` and return the JSON config payload for boomer-worker's
    --config-json flag. Unknown args are ignored; unset flags are omitted so
    boomer falls back to its own defaults. Any sweperf_tasks entry from
    workload_config is included in the payload."""
    p = argparse.ArgumentParser(add_help=False)
    for flag, type_func in _FLAGS.items():
        p.add_argument(flag, type=type_func)
    parsed, _ = p.parse_known_args(argv)
    cfg: dict[str, Any] = {
        _attr(f): getattr(parsed, _attr(f))
        for f in _FLAGS
        if getattr(parsed, _attr(f)) is not None
    }
    if workload_config and "sweperf_tasks" in workload_config:
        cfg["sweperf_tasks"] = workload_config["sweperf_tasks"]
    return json.dumps(cfg) if cfg else ""


def _payload(
    parsed_options, workload_config: dict[str, Any] | None = None
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        _attr(f): getattr(parsed_options, _attr(f), None) for f in _FLAGS
    }
    if workload_config is None:
        workload_config = parse_workload_config(os.environ.get("WORKLOAD_CONFIG"))
    if "sweperf_tasks" in workload_config:
        payload["sweperf_tasks"] = workload_config["sweperf_tasks"]
    return payload


def serve_config_headless(environment, port: int) -> None:
    """Serve /boomer-config on 127.0.0.1:`port` for a headless run.

    A headless master has no Flask app, thus init_boomer_config registers no
    route and runner.py gives boomer the values one time, through
    --config-json. That is sufficient for a run that holds one set of values
    from start to end, and not for a ladder: a step changes the sample rate
    in the middle of the run (see shapes/ladder_shape.py), and boomer reads
    the new value only from this endpoint.

    The handler reads the parsed options at each request, thus it gives the
    value of the step that runs, and not the value of the command line.

    boomer and locust are in one container in a headless run, thus the
    address of the loopback interface is sufficient and the endpoint is not
    on the network.
    """

    workload_config = parse_workload_config(os.environ.get("WORKLOAD_CONFIG"))

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802 - name comes from the library
            if self.path.split("?", 1)[0] != "/boomer-config":
                self.send_error(404)
                return
            body = json.dumps(_payload(environment.parsed_options, workload_config)).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, fmt: str, *args) -> None:
            # One line for each fetch would be one line for each spawn
            # message, in the middle of the output of the run.
            pass

    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    logger.info(f"Serving /boomer-config on 127.0.0.1:{port} for boomer workers")


def init_boomer_config() -> None:
    """Ensure the owning modules have registered the boomer-tunable flags,
    then expose their current values at /boomer-config so boomer-Go workers
    can fetch them at runtime."""
    from locust import events
    from locust.argument_parser import LocustArgumentParser
    from locust.env import Environment

    from common.agentsession_config import add_agentsession_arguments  # noqa: F401
    from common.cpuload_config import add_cpuload_arguments
    from common.durdir_config import add_durdir_arguments
    from common.lifecycle_mode import add_lifecycle_mode_arguments
    from common.memload_config import add_memload_arguments
    from common.ping_config import add_ping_arguments
    from common.rate_config import add_rate_arguments
    from common.resume_mode import add_resume_mode_arguments
    from common.spawn_config import add_spawn_arguments
    from common.sweperf_config import add_sweperf_arguments
    from common.trace import init_tracing
    from common.wait_time import init_wait_time

    init_tracing()
    init_wait_time()

    @events.init_command_line_parser.add_listener
    def on_init_parser(parser: LocustArgumentParser) -> None:
        parser.add_argument(
            "--boomer-config-port",
            type=int,
            default=0,
            env_var="LOCUST_BOOMER_CONFIG_PORT",
            help=(
                "Serve /boomer-config on this port of the loopback interface "
                "in a headless run. runner.py sets it, and gives the same "
                "port to boomer as --master-web-port, when the values of the "
                "run change while it runs."
            ),
        )

    @events.init.add_listener
    def on_init(environment: Environment, **kwargs) -> None:
        if environment.web_ui is None:
            # Headless / worker process: no Flask app to register against.
            # runner.py forwards the same flags to boomer via --config-json,
            # and starts serve_config_headless when the values of the run
            # change while it runs.
            port = getattr(environment.parsed_options, "boomer_config_port", 0)
            if port:
                serve_config_headless(environment, port)
            return

        workload_config = parse_workload_config(os.environ.get("WORKLOAD_CONFIG"))

        @environment.web_ui.app.route("/boomer-config")
        def boomer_config() -> dict[str, Any]:
            return _payload(environment.parsed_options, workload_config)

        logger.info("Registered /boomer-config endpoint for boomer workers")
