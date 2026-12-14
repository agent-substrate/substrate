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

"""Resource-sizing and config helpers shared by workload modules."""

import re
from typing import Any

_MEMORY_SHIFTS = {
    None: 0,
    "Ki": 10,
    "Mi": 20,
    "Gi": 30,
    "Ti": 40,
}

DEFAULT_TIMEOUT_SECS = 300


def cpu_millicores(quantity: Any) -> int:
    """Convert a Kubernetes CPU quantity like '250m' or '1.5' to millicores."""
    if isinstance(quantity, bool) or not isinstance(quantity, (str, int, float)):
        raise ValueError(f"{quantity!r} is not a cpu quantity like 250m or 1.5")
    raw = str(quantity)
    if m := re.fullmatch(r"([0-9]+)m", raw):
        val = int(m.group(1))
    elif m := re.fullmatch(r"([0-9]+)(?:\.([0-9]{1,3}))?", raw):
        frac = (m.group(2) or "").ljust(3, "0")
        val = int(m.group(1)) * 1000 + int(frac)
    else:
        raise ValueError(f"{quantity!r} is not a cpu quantity like 250m or 1.5")
    return val


def memory_bytes(quantity: Any) -> int:
    """Convert a memory quantity like '256Mi' or '1Gi' to bytes."""
    if isinstance(quantity, bool) or not isinstance(quantity, (str, int)):
        raise ValueError(f"{quantity!r} is not a memory quantity like 256Mi or 1Gi")
    raw = str(quantity)
    m = re.fullmatch(r"([0-9]+)(Ki|Mi|Gi|Ti)?", raw)
    if not m:
        raise ValueError(f"{quantity!r} is not a memory quantity like 256Mi or 1Gi")
    val = int(m.group(1)) << _MEMORY_SHIFTS[m.group(2)]
    return val


def wait_timeout(value: Any, default: int = DEFAULT_TIMEOUT_SECS) -> int:
    """Validate a golden-snapshot wait timeout in positive whole seconds."""
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"workerWaitTimeout must be a positive whole number, got {value!r}")
    return value
