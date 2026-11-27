from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Awaitable, Callable, Literal, Protocol
import hashlib
import json

from .presentation import Display, Presentation


def identity(*parts: str) -> str:
    return hashlib.sha256(json.dumps(parts, ensure_ascii=False).encode()).hexdigest()


@dataclass(frozen=True)
class Message:
    scope: str
    id: str
    conversation: str
    user: str
    text: str

    @property
    def key(self) -> str:
        return identity(self.scope, self.id)

    @property
    def session(self) -> str:
        return identity(self.scope, self.conversation, self.user)


class Status(StrEnum):
    COMPLETED = 'completed'
    WAITING = 'waiting'
    DENIED = 'denied'
    FAILED = 'failed'
    UNKNOWN = 'unknown'


@dataclass(frozen=True, init=False)
class Reply:
    status: Status
    presentation: Presentation

    def __init__(self, status: Status, text: str | Display | Presentation):
        object.__setattr__(self, 'status', status)
        body = text if isinstance(text, Presentation) else Presentation(
            display=text if isinstance(text, Display) else Display.prose(text))
        object.__setattr__(self, 'presentation', body)

    def __setstate__(self, state):
        # Old completed DBOS replies used the dataclass fields status/text.
        self.__init__(state['status'], state['presentation'] if 'presentation' in state else state['text'])

    @property
    def text(self):
        # Completed DBOS records from the previous release contain only text.
        return self.presentation.text if 'presentation' in self.__dict__ else self.__dict__['text']


@dataclass(frozen=True)
class Actor:
    subject: str | None = None
    permissions: frozenset[str] = field(default_factory=frozenset)


@dataclass(frozen=True)
class Action:
    # Check trusted identity, inputs and authoritative state before execution.
    guard: Callable[[Actor, dict], Awaitable[bool]]
    # Return a confirmed receipt only; uncertain results must raise.
    execute: Callable[[dict, str], Awaitable[dict]]
    # A trusted adapter declaration, never inferred from an LLM or confirmation flag.
    recovery: Literal['read', 'idempotent', 'manual'] = 'manual'
    # Read-only query by the original command ID. None means still unknown,
    # never permission to execute the mutation again.
    lookup: Callable[[dict, str], Awaitable[dict | None]] | None = None

    def __post_init__(self):
        if self.recovery not in {'read', 'idempotent', 'manual'}:
            raise ValueError('invalid_action_recovery')


@dataclass(frozen=True)
class ModelResult:
    text: str
    input_tokens: int
    output_tokens: int
    knowledge_ids: tuple[str, ...] = ()


class Model(Protocol):
    async def generate(self, *, instructions: str, text: str) -> ModelResult:
        """Produce an answer or raise ModelCallFailed; never execute business actions."""
        ...


@dataclass(frozen=True)
class Limits:
    seconds: float = 60
    steps: int = 16
    calls: int = 8
    concurrent: int = 4
    pending: int = 64

    def __post_init__(self):
        if not 0 < self.seconds <= 240 or any(type(v) is not int or v < 1 for v in
                (self.steps, self.calls, self.concurrent, self.pending)):
            raise ValueError('invalid_limits')


class LimitReached(Exception):
    pass


class ActionBlocked(Exception):
    pass


class OutcomeUnknown(Exception):
    pass


class ModelCallFailed(RuntimeError):
    """The model adapter couldn't produce an answer; no business action is implied."""


class ReadFailed(RuntimeError):
    """A read exhausted its retry allowance without changing the business state."""
