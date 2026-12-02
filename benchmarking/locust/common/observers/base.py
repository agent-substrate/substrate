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

"""Runner execution protocol and registry for Substrate benchmark observers."""

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Literal, Protocol, TypeVar

from pydantic import BaseModel, ConfigDict, ValidationError


class Model(BaseModel):
    """A config shape: unknown keys are errors and loaded values don't change."""

    model_config = ConfigDict(extra="forbid", frozen=True)


ModelT = TypeVar("ModelT", bound=BaseModel)


def parse(model: type[ModelT], obj: Any) -> ModelT:
    """obj as a model, or ValueError with describe's message."""
    try:
        return model.model_validate(obj)
    except ValidationError as e:
        raise ValueError(describe(e)) from None


def describe(e: ValidationError) -> str:
    """e's errors on one line, each after where it is in the input."""

    def text(err: Any) -> str:
        return str(err["ctx"]["error"]) if err["type"] == "value_error" else err["msg"]

    return "; ".join(
        f"{'.'.join(map(str, err['loc']))}: {text(err)}" if err["loc"] else text(err)
        for err in e.errors()
    )


@dataclass(frozen=True)
class ObserverResult:
    status: Literal["ok", "error"] = "ok"
    error: str | None = None
    counts: dict[str, int] = field(default_factory=dict)


class Observer(Protocol):
    def start(self, name: str, config: dict[str, Any], out_dir: Path) -> None:
        """Initialize the observer and capture any pre-load baseline.

        All artifacts must be written under out_dir (<artifacts>/<type>/).
        """
        ...

    def final_observation(self) -> ObserverResult:
        """Stop background work, cancel in-flight requests, remove the temp
        files it created, and capture final state."""
        ...


OBSERVERS: dict[str, Callable[[], Observer]] = {}
