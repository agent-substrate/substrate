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

"""Storage benchmark runtime flags."""

from locust import events
from locust.argument_parser import LocustArgumentParser


@events.init_command_line_parser.add_listener
def add_storage_arguments(parser: LocustArgumentParser) -> None:
    parser.add_argument(
        "--storage-mode",
        type=str,
        choices=["lifecycle", "density", "script"],
        default="lifecycle",
        env_var="LOCUST_STORAGE_MODE",
        help="Storage benchmark mode: lifecycle, density, or script (default: lifecycle)",
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--storage-template",
        type=str,
        default="glutton-storage",
        env_var="LOCUST_STORAGE_TEMPLATE",
        help="ActorTemplate name for the storage benchmark (default: glutton-storage)",
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--storage-template-atespace",
        type=str,
        default="benchmark-workloads",
        env_var="LOCUST_STORAGE_TEMPLATE_ATESPACE",
        help="Atespace of the ActorTemplate (default: benchmark-workloads)",
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--storage-actors",
        type=int,
        default=1,
        env_var="LOCUST_STORAGE_ACTORS",
        help="Actors per cycle in lifecycle mode, or total actors in script mode (bounded by --storage-create-concurrency) (default: 1)",
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--storage-repeat",
        type=int,
        default=30,
        env_var="LOCUST_STORAGE_REPEAT",
        help="Number of cycles in lifecycle mode (default: 30)",
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--storage-create-concurrency",
        type=int,
        default=20,
        env_var="LOCUST_STORAGE_CREATE_CONCURRENCY",
        help="Concurrent calls in create/resume/suspend phases and concurrent actors in script mode; 0 means all at once (default: 20)",
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--storage-delete-concurrency",
        type=int,
        default=0,
        env_var="LOCUST_STORAGE_DELETE_CONCURRENCY",
        help="Concurrent DeleteActor calls; 0 means all at once (default: 0)",
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--storage-settle",
        type=float,
        default=15.0,
        env_var="LOCUST_STORAGE_SETTLE",
        help="Seconds to pause between phases, excluded from call times (default: 15.0)",
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--storage-call-timeout",
        type=float,
        default=900.0,
        env_var="LOCUST_STORAGE_CALL_TIMEOUT",
        help="Seconds before a single API call times out (default: 900.0)",
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--storage-max-conflict-retries",
        type=int,
        default=20,
        env_var="LOCUST_STORAGE_MAX_CONFLICT_RETRIES",
        help="Retries on Aborted concurrent update conflicts (default: 20)",
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--storage-retry-contention",
        type=str,
        default="false",
        env_var="LOCUST_STORAGE_RETRY_CONTENTION",
        help="Retry ResumeActor on volume concurrency contention (true/false, default: false)",
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--storage-retry-no-room",
        type=str,
        default="false",
        env_var="LOCUST_STORAGE_RETRY_NO_ROOM",
        help="Retry ResumeActor when no worker has room (true/false, default: false)",
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--storage-density-start",
        type=int,
        default=40,
        env_var="LOCUST_STORAGE_DENSITY_START",
        help="Actors in the first density step (default: 40)",
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--storage-density-step",
        type=int,
        default=20,
        env_var="LOCUST_STORAGE_DENSITY_STEP",
        help="Actors added in each later density step (default: 20)",
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--storage-density-max",
        type=int,
        default=200,
        env_var="LOCUST_STORAGE_DENSITY_MAX",
        help="Maximum actors in density mode (default: 200)",
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--storage-preview",
        type=str,
        default="true",
        env_var="LOCUST_STORAGE_PREVIEW",
        help="Send Ate-Preview-Allowed header on ateapi calls (true/false, default: true)",
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--storage-script",
        type=str,
        default="",
        env_var="LOCUST_STORAGE_SCRIPT",
        help="Built-in script name (build or gitrepos) or inline steps for script mode",
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--storage-script-file",
        type=str,
        default="",
        env_var="LOCUST_STORAGE_SCRIPT_FILE",
        help="Path to a .steps file for script mode",
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--storage-idle",
        type=float,
        default=60.0,
        env_var="LOCUST_STORAGE_IDLE",
        help="Seconds an actor stays suspended during each cycle in script mode (default: 60.0)",
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--storage-env",
        type=str,
        default="",
        env_var="LOCUST_STORAGE_ENV",
        help="Comma-separated KEY=VALUE environment variables for script mode commands",
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--storage-allow-http",
        type=str,
        default="",
        env_var="LOCUST_STORAGE_ALLOW_HTTP",
        help="Comma-separated HOST:PORT destinations allowed in the actor egress policy",
        include_in_web_ui=True,
    )
