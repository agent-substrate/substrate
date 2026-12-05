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

import re
from typing import Any, Mapping, Optional

PLACEHOLDER_RE = re.compile(
    r"\{\{\s*(?P<var>[a-z][a-z0-9_]*)"
    r"(?:\.(?P<dot>[A-Za-z_][A-Za-z0-9_]*)|\[(?P<quote>['\"])(?P<bracket>[^'\"\]]+)(?P=quote)\])"
    r"\s*\}\}"
)


def format_scalar(v: Any) -> Optional[str]:
    """Format a scalar value as a string, or None when v is None."""
    if v is None:
        return None
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, float) and v.is_integer():
        return str(int(v)) if abs(v) < 1e15 else repr(v)
    return str(v)


def validate_template(template: str) -> list[str]:
    """Validate all {{...}} placeholders in template and return referenced variable names."""
    vars_used: list[str] = []
    pos = 0
    while True:
        start = template.find("{{", pos)
        if start == -1:
            break
        end = template.find("}}", start + 2)
        if end == -1:
            raise ValueError("unclosed '{{' in alert message template")
        span = template[start : end + 2]
        match = PLACEHOLDER_RE.fullmatch(span)
        if match is None:
            raise ValueError(f"invalid placeholder {span!r} in alert message template")
        vars_used.append(match.group("var"))
        pos = end + 2
    return vars_used


def render_message(template: str, resolved: Mapping[str, Any]) -> str:
    """Render an alert message template in a single pass against resolved variable values."""
    def replace(match: re.Match[str]) -> str:
        var = match.group("var")
        key = match.group("dot") or match.group("bracket")
        res = resolved.get(var)
        if res is None or res.invalid_reason is not None:
            return "<invalid>"
        val = res.values.get(key)
        formatted = format_scalar(val)
        if formatted is None:
            return "<missing>"
        return formatted

    return PLACEHOLDER_RE.sub(replace, template)
