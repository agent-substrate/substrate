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

"""AlarmBell plugin loader and alert dispatcher."""

import importlib
import importlib.util
import os
import sys
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

from alerts.base import AlarmBell
from alerts.exit_err import AlertFailure, ExitErr
from alerts.fail_step import FailStep, StepFailure, SweepAbort

BUILTIN_ALARM_BELLS: tuple[type[AlarmBell], ...] = (ExitErr, FailStep)
PLUGIN_GLOBAL = "ALARM_BELLS"


def load_alarm_bells(plugin_specs: Sequence[str] = ()) -> dict[str, type[AlarmBell]]:
    """Load built-in AlarmBell classes and any plugins named in plugin_specs."""
    registry: dict[str, type[AlarmBell]] = {cls.action: cls for cls in BUILTIN_ALARM_BELLS}
    for i, spec in enumerate(plugin_specs):
        path = Path(spec)
        if spec.endswith(".py") or os.sep in spec or path.is_file():
            if not path.is_file():
                raise ValueError(f"alarm bell plugin file not found: {spec!r}")
            mod_spec = importlib.util.spec_from_file_location(f"alarm_bell_plugin_{i}", path)
            if mod_spec is None or mod_spec.loader is None:
                raise ValueError(f"could not load alarm bell plugin from {spec!r}")
            mod = importlib.util.module_from_spec(mod_spec)
            sys.modules[mod_spec.name] = mod
            try:
                mod_spec.loader.exec_module(mod)
            except Exception:
                sys.modules.pop(mod_spec.name, None)
                raise
        else:
            mod = importlib.import_module(spec)

        bells = getattr(mod, PLUGIN_GLOBAL, None)
        if not isinstance(bells, (list, tuple, set)):
            raise ValueError(
                f"plugin {spec!r} must define {PLUGIN_GLOBAL} as a list of AlarmBell classes"
            )
        for cls in bells:
            action = getattr(cls, "action", None)
            act = getattr(cls, "Act", None)
            if not isinstance(cls, type) or not isinstance(action, str) or not action or not callable(act):
                raise ValueError(
                    f"plugin {spec!r} contains invalid AlarmBell {cls!r}: "
                    "expected a class with non-empty str 'action' and callable 'Act'"
                )
            if action in registry:
                raise ValueError(f"plugin {spec!r} registers duplicate action {action!r}")
            registry[action] = cls
    return registry


def iter_test_alerts(test: Mapping[str, Any]) -> Iterable[Any]:
    """Yield alert entries configured under test['evaluations']; malformed containers yield themselves."""
    for ev in test.get("evaluations") or []:
        if not isinstance(ev, dict):
            yield ev
            continue
        conditions = ev.get("conditions")
        if conditions is None:
            continue
        if not isinstance(conditions, list):
            yield conditions
            continue
        for cond in conditions:
            if not isinstance(cond, dict):
                yield cond
                continue
            if "alerts" not in cond:
                continue
            alerts = cond["alerts"]
            if isinstance(alerts, list):
                yield from alerts
            else:
                yield alerts


def context_matches(alert_contexts: Sequence[str], run_context: str | None) -> bool:
    """Return whether an alert with alert_contexts fires for run_context."""
    return "*" in alert_contexts or (run_context is not None and run_context in alert_contexts)


def dispatch_alerts(
    alerts: Sequence[Mapping[str, Any]],
    run_context: str | None,
    registry: Mapping[str, type[AlarmBell]],
) -> list[str]:
    """Run all matching alerts in order and return error descriptions for any that raised."""
    errors: list[str] = []
    for alert in alerts:
        if not context_matches(alert["contexts"], run_context):
            continue
        loc = f"{alert['evaluation']}/{alert['condition']}"
        action = alert["action"]
        bell = registry.get(action)
        if bell is None:
            print(
                f"Alert validation error: unknown action {action!r} for {loc}",
                flush=True,
            )
            errors.append(f"{loc} ({action}): unknown action")
            continue
        try:
            bell.Act(alert["message"], alert["config"])
        except (Exception, SystemExit) as e:
            print(f"Alert {loc} ({action}) failed: {e}", flush=True)
            errors.append(f"{loc} ({action}): {e}")
    return errors
