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

"""Alert message template validation and rendering."""

from typing import Any, Mapping, Optional

import jinja2
from jinja2 import meta
from jinja2.sandbox import SandboxedEnvironment


class _Missing(jinja2.ChainableUndefined):
    def __str__(self) -> str:
        return "<missing>"


class _Invalid(jinja2.ChainableUndefined):
    def __str__(self) -> str:
        return "<invalid>"


class _Values:
    """Read-only lookup proxy so metric names like 'items' don't collide with dict methods."""

    def __init__(self, values: Mapping[str, Any]) -> None:
        self._values = values

    def __getitem__(self, key: str) -> Any:
        return self._values[key]

    def __str__(self) -> str:
        parts = [f"{k}={'<missing>' if v is None else format_scalar(v)}" for k, v in self._values.items()]
        return "{" + ", ".join(parts) + "}"


def format_scalar(v: Any) -> Optional[str]:
    """Format a scalar value as a string, or None when v is None."""
    if v is None:
        return None
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, float) and v.is_integer():
        return str(int(v)) if abs(v) < 1e15 else repr(v)
    return str(v)


def _finalize(v: Any) -> Any:
    if v is None:
        return "<missing>"
    if isinstance(v, (bool, float)):
        return format_scalar(v)
    return v


_ENV = SandboxedEnvironment(
    autoescape=False,
    undefined=_Missing,
    finalize=_finalize,
)


def validate_template(template: str) -> list[str]:
    """Validate alert message Jinja2 syntax and return referenced variable names."""
    try:
        ast = _ENV.parse(template)
        return sorted(meta.find_undeclared_variables(ast))
    except jinja2.TemplateSyntaxError as e:
        raise ValueError(f"invalid alert message template: {e}") from None


def render_message(template: str, resolved: Mapping[str, Any]) -> str:
    """Render an alert message template in a single pass against resolved variable values."""
    ctx = {
        name: _Invalid() if res.invalid_reason is not None else _Values(res.values)
        for name, res in resolved.items()
    }
    try:
        return _ENV.from_string(template).render(ctx)
    except (jinja2.TemplateError, TypeError, ValueError, LookupError, ArithmeticError) as e:
        return f"{template} (render error: {e})"
