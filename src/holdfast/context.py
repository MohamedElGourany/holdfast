"""What a workflow uses to do things: the `ctx` it gets as its first argument."""

import asyncio
import functools
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Concatenate, ParamSpec, TypeVar, overload
from uuid import UUID

from . import codec
from .app import OPTIONS, Call, StepOptions
from .database import Connection
from .errors import WaitTimeout
from .execution import Execution
from .retry import Duration, in_seconds

P = ParamSpec("P")
T = TypeVar("T")
A = TypeVar("A")
B = TypeVar("B")
C = TypeVar("C")
D = TypeVar("D")


@dataclass(frozen=True)
class Decision:
    """The answer to an approval. It is true if a person said yes."""

    approved: bool
    by: str | None = None
    note: str | None = None
    timed_out: bool = False

    def __bool__(self) -> bool:
        return self.approved


class Context:
    """The code of a workflow may run many times for one run. These rules keep it on the same path:

    - Do everything that reaches out of the process, or that takes long, in a step.
    - Take the time and random values from here.
    - Use `gather` for things that happen at the same time.
    """

    def __init__(self, execution: Execution) -> None:
        self._execution = execution

    @property
    def run_id(self) -> UUID:
        return self._execution.owner.run_id

    def key(self, label: str) -> str:
        """An idempotency key for one effect of this run, to pass to the service that carries it out.

        A step can also ask for one itself, with `current_step().key`.
        """
        return f"{self.run_id}:{label}"

    @overload
    async def step(self, function: Callable[P, Awaitable[T]], /, *args: P.args, **kwargs: P.kwargs) -> T: ...

    @overload
    async def step(self, function: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs) -> T: ...

    async def step(self, function: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        """Runs a function and records what it returns. Once recorded, it is never run again for this run.

        If the process dies in the middle, the step runs again. Its effect on the outside may then happen twice
        unless the other side recognises an idempotency key, see `key`.

        Ordinary functions run in a thread. Raises `StepError` when the step has failed for good.
        """
        options = _options(function)
        return await self._execution.step("step", function, options, _name(function, options), args, kwargs)

    async def transaction(
        self, function: Callable[Concatenate[Connection, P], Awaitable[T]], /, *args: P.args, **kwargs: P.kwargs
    ) -> T:
        """Runs a function in a transaction of the database Holdfast lives in, which gets a connection first.

        The changes and the record of the step are committed together, so they take effect exactly once. This is
        true for what goes through that connection and for nothing else.
        """
        options = _options(function)
        name = _name(function, options)
        result: T = await self._execution.step("transaction", function, options, name, args, kwargs)
        return result

    async def sleep(self, duration: Duration) -> None:
        """Waits. A long wait takes up no worker and survives restarts."""
        await self._execution.sleep(in_seconds(duration))

    @overload
    async def wait_for(self, signal: str, type: type[T], *, timeout: Duration | None = None) -> T: ...

    @overload
    async def wait_for(self, signal: str, type: Any = Any, *, timeout: Duration | None = None) -> Any: ...

    async def wait_for(self, signal: str, type: Any = Any, *, timeout: Duration | None = None) -> Any:
        """Waits for a signal sent with `Holdfast.signal` and returns what came with it.

        Signals that arrive before the wait are kept, and each is used once, the oldest first.
        Raises `WaitTimeout` if none comes in time.
        """
        seconds = None if timeout is None else in_seconds(timeout)
        answer = await self._execution.wait("signal", signal, None, seconds)
        if "timed_out" in answer:
            raise WaitTimeout(f"no signal {signal!r} arrived in time")
        return codec.decode(codec.encode(answer["value"]), type)

    async def approval(self, question: str, details: Any = None, *, timeout: Duration | None = None) -> Decision:
        """Waits until a person says yes or no, in the dashboard or through `Holdfast.decide`.

        Without an answer in time the decision is no, with `timed_out` set.
        """
        seconds = None if timeout is None else in_seconds(timeout)
        answer = await self._execution.wait("approval", question, codec.encode_arguments({"details": details}), seconds)
        if "timed_out" in answer:
            return Decision(False, timed_out=True)
        value = answer["value"]
        return Decision(bool(value["approved"]), value.get("by"), value.get("note"))

    async def run(self, call: Call[T], *, priority: int = 0) -> T:
        """Runs another workflow as a child and waits for its result. Raises `ChildError` if it fails."""
        result: T = await self._execution.child(call, priority)
        return result

    @overload
    async def gather(self, a: Awaitable[A], b: Awaitable[B], /) -> tuple[A, B]: ...

    @overload
    async def gather(self, a: Awaitable[A], b: Awaitable[B], c: Awaitable[C], /) -> tuple[A, B, C]: ...

    @overload
    async def gather(
        self, a: Awaitable[A], b: Awaitable[B], c: Awaitable[C], d: Awaitable[D], /
    ) -> tuple[A, B, C, D]: ...

    @overload
    async def gather(self, *branches: Awaitable[T], limit: int | None = None) -> tuple[T, ...]: ...

    async def gather(self, *branches: Awaitable[Any], limit: int | None = None) -> tuple[Any, ...]:
        """Does several things at the same time, at most `limit` of them at once.

        A branch is a request like `ctx.step(...)`, or a call of an async function of your own that makes several.
        This waits for all branches, also if one fails, and then raises the first error in the order of the arguments.
        """
        if limit is not None and limit < 1:
            raise ValueError("limit must be at least 1")
        for branch in branches:
            if not asyncio.iscoroutine(branch):
                raise TypeError(f"gather() needs calls of async functions, and got {branch!r}.")
        return tuple(await self._execution.gather(branches, limit))

    async def now(self) -> datetime:
        """The time in UTC, read once from the database and then always the same."""
        record = await self._execution.mark("now", "now")
        assert record is not None and record.output is not None
        return datetime.fromisoformat(codec.decode(record.output)).astimezone(UTC)

    def random(self) -> float:
        """A random number from 0 up to 1 that is the same in every replay."""
        return (int.from_bytes(self._execution.draw()[:7]) >> 3) / (1 << 53)

    def uuid(self) -> UUID:
        """A random UUID that is the same in every replay.

        It follows from the id of the run, so whoever knows that id can compute it. Do not use it as a secret.
        """
        return UUID(bytes=self._execution.draw()[:16], version=4)

    async def patched(self, name: str) -> bool:
        """Whether to take a new way through the code.

        `if await ctx.patched("check-address"): ...` is false for runs that already went past this place when the
        code was changed, and true for all others. Once the old runs are done, remove the condition.
        """
        return await self._execution.mark("patch", name) is not None


def _options(function: Callable[..., Any]) -> StepOptions:
    options = getattr(function, OPTIONS, None)
    return options if isinstance(options, StepOptions) else StepOptions()


def _name(function: Any, options: StepOptions) -> str:
    if options.name:
        return options.name
    while isinstance(function, functools.partial):
        function = function.func
    name = getattr(function, "__name__", None) or type(function).__name__
    if name == "<lambda>":
        raise TypeError('A lambda has no name to record. Use a function, or step(name="...")(lambda: ...).')
    return str(name)
