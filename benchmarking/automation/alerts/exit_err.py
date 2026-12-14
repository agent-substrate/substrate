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

"""Built-in exit_err AlarmBell plugin."""

from typing import Any

from alerts.base import AlarmBell


class AlertFailure(Exception):
    """Raised by ExitErr to fail the orchestrator run."""


class ExitErr(AlarmBell):
    action = "exit_err"

    @staticmethod
    def Act(message: str, config: Any) -> None:
        raise AlertFailure(message)
