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

"""Base interface for alert action plugins."""

from typing import Any


class AlarmBell:
    """Base interface for alert action plugins.

    Set `sweep_control = True` on plugins that direct sweep execution by raising
    `StepFailure` or `SweepAbort` from `Act` instead of firing post-run alerts.
    """

    action: str = ""
    sweep_control: bool = False

    @staticmethod
    def Act(message: str, config: Any) -> None:
        raise NotImplementedError
