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

"""Request-rate runtime flags, for boomer user classes that pace
(resumepaused, and agentsession in turnover mode)."""

from locust import events
from locust.argument_parser import LocustArgumentParser


@events.init_command_line_parser.add_listener
def add_rate_arguments(parser: LocustArgumentParser) -> None:
    parser.add_argument(
        "--target-rps",
        type=float,
        default=0.0,
        env_var="LOCUST_TARGET_RPS",
        help=(
            "Requests/s cap for resumepaused, or swaps/s for agentsession "
            "turnover mode (--agentsession-awake). 0 disables both. "
            "A --ladder step with @target_rps changes it while the run "
            "continues"
        ),
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--burst-size",
        type=int,
        default=0,
        env_var="LOCUST_BURST_SIZE",
        help=(
            "For resumepaused only: release cold resumes in waves of up to "
            "this many users every burst_size/target_rps seconds instead of "
            "spacing them one by one. 0 paces smoothly; positive values "
            "require --target-rps > 0"
        ),
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--actor-spec-mode",
        type=str,
        default="",
        env_var="LOCUST_ACTOR_SPEC_MODE",
        help=(
            "For resumepaused only: actor spec storage mode to benchmark "
            "(shared_template, per_actor_template, or self_contained). "
            "Empty keeps the default glutton template."
        ),
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--actor-spec-bytes",
        type=int,
        default=0,
        env_var="LOCUST_ACTOR_SPEC_BYTES",
        help=(
            "For resumepaused only: target serialized ActorSpec size in bytes "
            "(padded with realistic high-entropy env vars). 0 leaves the base "
            "template unchanged."
        ),
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--dormant-actor-pct",
        type=int,
        default=0,
        env_var="LOCUST_DORMANT_ACTOR_PCT",
        help=(
            "For resumepaused only: percentage (0-100) of cycles targeting a "
            "random pre-seeded dormant actor from --dormant-actor-prefix / "
            "--dormant-actor-count instead of the user's own actor."
        ),
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--dormant-actor-prefix",
        type=str,
        default="",
        env_var="LOCUST_DORMANT_ACTOR_PREFIX",
        help=(
            "For resumepaused only: name prefix of pre-seeded dormant actors "
            "(formatted as <prefix><9-digit index>, e.g. dormant-000000000)."
        ),
        include_in_web_ui=True,
    )
    parser.add_argument(
        "--dormant-actor-count",
        type=int,
        default=0,
        env_var="LOCUST_DORMANT_ACTOR_COUNT",
        help=(
            "For resumepaused only: number of pre-seeded dormant actors "
            "available for --dormant-actor-pct sampling."
        ),
        include_in_web_ui=True,
    )
