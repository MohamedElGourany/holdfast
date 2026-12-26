"""Runs the code of a workflow against its history.

The function starts from the top each time a worker takes the run. Whatever it asks of its context and is in the
history already is answered from there, so it gets to the place where it stopped without repeating work.

**Positions.** Each request has a path. At the top level, requests are numbered 1, 2, 3. `gather` takes a number for
itself, and branch 0 of a gather at 5 numbers its own requests (5, 0, 1), (5, 0, 2) and so on. Every branch runs in a
task of its own, and only that task may make requests for the branch. So the order in which parallel work happens to
finish has no influence on any path.

**Parking.** The run is let go when nothing can happen until a time or an event. `_active` counts the branches that
run code or a step. When it drops to zero, all others wait, and the run is parked.
"""

import asyncio
import contextvars
import hashlib
import inspect
import json
import logging
import os.path
import time
import traceback
from collections.abc import Awaitable, Callable, Iterator, Sequence
from concurrent.futures import Executor
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any, Literal
from uuid import UUID, uuid5

import asyncpg

from . import codec
from .app import Call, StepOptions, Workflow
from .database import Connection, is_disconnect, is_open
from .errors import ChildError, LeaseLost, NonDeterminismError, StepError
from .points import reach
from .queue import Claimed
from .store import CancelRequested, Owner, Path, Start, StepRecord, Store

log = logging.getLogger("holdfast")

LINGER = 1.0
"""A run that will go on within this many seconds stays in memory."""

CLEANUP = 5.0
"""How long code that is being stopped may take before it is left behind."""

MAX_DROPS = 10

Ending = Literal["completed", "failed", "cancelled", "parked", "released", "lost"]


@dataclass(frozen=True)
class StepInfo:
    """What a step can find out about itself, with `current_step()`."""

    run_id: UUID
    path: Path
    name: str
    attempt: int
    interruptions: int
    """How many earlier attempts were cut off by a crash. Each of them may have done its work or not."""

    @property
    def key(self) -> str:
        """An idempotency key: the same for all attempts at this step, and different for every other step."""
        return f"{self.run_id}:{'.'.join(map(str, self.path))}"


class _Dropped(Exception):
    """The connection broke during a transaction."""


@dataclass
class _Wait:
    waiter: "asyncio.Future[None]"
    deadline: float | None
    inbox: int | None
    """The count of events that the last check of this wait has seen. None if it only waits for a time."""


@dataclass
class Scope:
    """One line of requests that follow each other: the workflow itself or a branch of a gather."""

    path: Path
    task: "asyncio.Task[Any] | None"
    position: int = 0
    draws: int = 0
    busy: str = ""
    """The request that is under way. A second one at the same time would make the numbering depend on timing."""
    wait: _Wait | None = field(default=None, repr=False)


_scope: contextvars.ContextVar[Scope] = contextvars.ContextVar("holdfast_scope")
_step: contextvars.ContextVar[StepInfo] = contextvars.ContextVar("holdfast_step")


def current_step() -> StepInfo:
    """The step this code runs in. Works in async and in ordinary step functions."""
    try:
        return _step.get()
    except LookupError:
        raise RuntimeError("This code does not run as a step.") from None


class Execution:
    """One tenure: from taking a run to finishing, parking or losing it."""

    def __init__(
        self,
        store: Store,
        claimed: Claimed,
        workflow: Workflow[..., Any],
        threads: Executor | None = None,
    ) -> None:
        self.owner: Owner = claimed.owner
        self.workflow = workflow
        self._store = store
        self._claimed = claimed
        self._threads = threads
        self._history: dict[Path, StepRecord] = {}
        self._visited: set[Path] = set()
        self._last: dict[Path, int] = {}
        """The highest recorded position within each scope."""
        self._gathers: set[Path] = set()
        """The positions of gathers, known from the requests inside of them."""
        self._waiting: dict[int, _Wait] = {}
        self._active = 1
        self._changed = asyncio.Event()
        self._parking = False
        self._closed = False
        self._draining = False
        self._stepping = 0
        self._stop: Literal["", "cancelled", "released", "lost", "broken", "trouble"] = ""
        self._problem: BaseException | None = None
        self._branches: set[asyncio.Task[Any]] = set()
        self._checks = asyncio.Lock()

    # Called by the worker

    async def run(self, context: Any) -> Ending:
        if self._claimed.cancel_requested:
            return await self._finish("cancelled", None, None)
        self._load(await self._store.history(self.owner.run_id))
        reach("claimed", self.workflow.name)
        main = asyncio.create_task(self._main(context), name=f"holdfast-run-{self.owner.run_id}")
        self._branches.add(main)
        main.add_done_callback(lambda _: self._changed.set())
        try:
            parked = await self._watch(main)
        finally:
            await self._close()
        if parked:
            return "parked"
        if self._stop == "lost":
            return "lost"
        if self._stop == "released":
            return await self._end("released", self._store.release(self.owner))
        if self._stop == "cancelled":
            return await self._finish("cancelled", None, None)
        if self._stop == "trouble":
            assert self._problem is not None
            raise self._problem
        if self._stop == "broken":
            assert self._problem is not None
            return await self._finish("failed", None, error_text(self._problem))
        error = main.exception()
        if error is None:
            return await self._finish("completed", main.result(), None)
        return await self._finish("failed", None, error_text(error))

    def stop(self, reason: Literal["cancelled", "released", "lost"]) -> None:
        """Ends the tenure from outside."""
        if not self._stop:
            self._stop = reason
            self._changed.set()

    def drain(self) -> None:
        """Lets the steps in progress finish, starts no others, and then gives the run back."""
        self._draining = True
        self._check_drained()

    def _check_drained(self) -> None:
        if self._draining and self._stepping == 0:
            self.stop("released")

    def poke(self) -> None:
        """Has every wait look again, since there may be news."""
        for wait in list(self._waiting.values()):
            if wait.inbox is not None:
                self._wake(wait)

    # The life of the tenure

    async def _main(self, context: Any) -> str:
        _scope.set(Scope((), asyncio.current_task()))
        arguments = self.workflow.arguments(self._claimed.input)
        try:
            result = await self.workflow.function(context, **arguments)
        except SystemExit as error:
            raise RuntimeError(f"The workflow tried to end the process ({error}).") from None
        except asyncio.CancelledError:
            if self._closed or self._stop:
                raise
            raise RuntimeError("The workflow raised CancelledError itself.") from None
        self._check_leftovers()
        return codec.encode(result, self.workflow.returns)

    async def _watch(self, main: "asyncio.Task[str]") -> bool:
        """Waits until the tenure is over. Returns whether the run was parked."""
        while True:
            await self._changed.wait()
            self._changed.clear()
            if self._stop or main.done():
                return False
            if self._active == 0 and await self._park():
                return True

    async def _park(self) -> bool:
        waits = list(self._waiting.values())
        deadline = min((w.deadline for w in waits if w.deadline is not None), default=None)
        wake_in = None if deadline is None else max(0.0, deadline - time.monotonic())
        if wake_in is not None and wake_in < LINGER:
            return False
        # The lowest count, because another wait may have looked before an event that the others have seen.
        inbox = min((w.inbox for w in waits if w.inbox is not None), default=None)
        self._parking = True
        try:
            reach("park", self.workflow.name)
            answer = await self._store.park(self.owner, wake_in, inbox)
            reach("parked", self.workflow.name)
        except LeaseLost:
            self.stop("lost")
            return False
        finally:
            self._parking = False
        if answer == "parked":
            return True
        if answer == "cancel":
            self.stop("cancelled")
        for wait in waits:
            self._wake(wait)
        return False

    async def _close(self) -> None:
        """Stops all code of the workflow. From here on, requests to the context are refused."""
        self._closed = True
        for task in self._branches:
            task.cancel()
        _, stubborn = await asyncio.wait(self._branches, timeout=CLEANUP)
        for task in stubborn:
            log.error("run %s: %s ignores that it was cancelled", self.owner.run_id, task.get_name())
        for task in self._branches - stubborn:
            if not task.cancelled():
                task.exception()  # Marks it as seen.

    async def _finish(self, status: Literal["completed", "failed", "cancelled"], output: Any, error: Any) -> Ending:
        reach("finish", self.workflow.name)
        ending = await self._end(status, self._store.finish(self.owner, status, output, error))
        reach("finished", self.workflow.name)
        return ending

    async def _end(self, ending: Ending, write: Awaitable[None]) -> Ending:
        try:
            await write
        except LeaseLost:
            return "lost"
        return ending

    def _break(self, problem: BaseException) -> None:
        """Fails the run in a way the workflow cannot catch."""
        if not self._stop:
            self._stop, self._problem = "broken", problem
            self._changed.set()

    # Positions and history

    def _load(self, history: Sequence[StepRecord]) -> None:
        for record in history:
            self._history[record.path] = record
            for length in range(0, len(record.path), 2):
                scope = record.path[:length]
                self._last[scope] = max(self._last.get(scope, 0), record.path[length])
            self._gathers.update(record.path[:length] for length in range(1, len(record.path), 2))

    def scope(self, request: str) -> Scope:
        """The scope of the code that is running, after checking that it may make a request now."""
        if self._closed:
            raise asyncio.CancelledError
        scope = _scope.get(None)
        if scope is None or scope.task is not asyncio.current_task():
            raise RuntimeError(
                f"{request} was called from a task that the workflow did not start with ctx.gather(). Use ctx.gather() "
                "for parallel work, because the order in which other tasks run differs from one replay to the next."
            )
        if scope.busy:
            raise RuntimeError(f"{request} was called inside of {scope.busy}. A step cannot use the context.")
        return scope

    @contextmanager
    def request(self, what: str) -> Iterator[Scope]:
        scope = self.scope(what)
        scope.busy = what
        try:
            yield scope
        except asyncio.CancelledError:
            if not self._closed and not self._stop:
                self._break(
                    NonDeterminismError(
                        f"The workflow cancelled {what} itself, for example with asyncio.timeout(). Whether that "
                        "happens depends on how fast this machine is today, so a replay could take another way. Use "
                        "the timeout of the step or of the wait."
                    )
                )
            raise
        finally:
            scope.busy = ""

    def place(self, scope: Scope, kind: str, name: str, input: str | None = None) -> tuple[Path, StepRecord | None]:
        """The next position of the scope and what is recorded there. Breaks the run if that is something else."""
        while True:
            scope.position += 1
            path = (*scope.path, scope.position)
            record = self._history.get(path)
            if record is None or record.kind != "patch" or kind == "patch":
                break
            self._visited.add(path)  # A patch whose old branch has been removed from the code.
        self._visited.add(path)
        asked = f"{kind} {name!r}" if name != kind else kind
        if record is None:
            if self._is_past(path):
                self._mismatch(path, "parallel work" if path in self._gathers else "nothing, or a gather()", asked)
        elif (record.kind, record.name) != (kind, name):
            self._mismatch(path, _title(record), asked)
        elif input is not None and record.input is not None and not codec.same(input, record.input):
            self._mismatch(
                path,
                f"{asked} with {_short(record.input)}",
                f"it with {_short(input)}",
                "The arguments of a step may only depend on the input of the workflow and on what the context returned."
                " A common cause is reading the clock or a random number without ctx.now() or ctx.random().",
            )
        return path, record

    def place_gather(self, scope: Scope) -> Path:
        scope.position += 1
        path = (*scope.path, scope.position)
        record = self._history.get(path)
        while record is not None and record.kind == "patch":
            self._visited.add(path)
            scope.position += 1
            path = (*scope.path, scope.position)
            record = self._history.get(path)
        if record is not None:
            self._mismatch(path, _title(record), "gather()")
        return path

    def patch(self, scope: Scope, name: str) -> Path | None:
        """Where to record a patch, or None if the run went past this place with the old code."""
        path = (*scope.path, scope.position + 1)
        record = self._history.get(path)
        if (record is None and self._is_past(path)) or (record is not None and record.kind != "patch"):
            return None
        path, _ = self.place(scope, "patch", name)
        return path

    def _is_past(self, path: Path) -> bool:
        """Whether the recorded run got to this position or beyond."""
        return self._last.get(path[:-1], 0) >= path[-1]

    def _check_leftovers(self) -> None:
        left = sorted(path for path, r in self._history.items() if path not in self._visited and r.kind != "patch")
        if left:
            self._mismatch(left[0], _title(self._history[left[0]]), "nothing more, the workflow returned")

    def _mismatch(self, path: Path, recorded: str, asked: str, hint: str = "") -> None:
        self._break(
            NonDeterminismError(
                f"The code of workflow {self.workflow.name!r} does not match what this run has recorded at position "
                f"{'.'.join(map(str, path))}.\n  recorded: {recorded}\n  the code asks for: {asked}\n"
                + (
                    hint
                    or "The code changed while the run was in flight. Put the change behind `if await "
                    'ctx.patched("..."):`, or register it as a new version of the workflow and keep the old one until '
                    "its runs are done."
                )
                + "\nThen retry the run. The steps it has finished are kept."
            )
        )
        raise asyncio.CancelledError

    # Waiting

    async def block(self, deadline: float | None, inbox: int | None) -> None:
        """Waits for a time or for news. May return early, so callers check again."""
        if deadline is not None and deadline <= time.monotonic():
            return
        loop = asyncio.get_running_loop()
        wait = _Wait(loop.create_future(), deadline, inbox)
        self._waiting[id(wait)] = wait
        timer = None if deadline is None else loop.call_later(deadline - time.monotonic(), self._wake, wait)
        self._leave()
        try:
            await wait.waiter
        finally:
            if timer is not None:
                timer.cancel()
            self._waiting.pop(id(wait), None)

    def _wake(self, wait: _Wait) -> None:
        if self._parking or wait.waiter.done():
            return  # If parking fails, everything is woken anyway.
        self._active += 1  # Now and not when the task gets its turn, or the run could be parked in between.
        self._waiting.pop(id(wait), None)
        wait.waiter.set_result(None)

    def _leave(self) -> None:
        self._active -= 1
        if self._active == 0:
            self._changed.set()

    async def write(self, write: Awaitable[Any]) -> Any:
        try:
            return await write
        except LeaseLost:
            self.stop("lost")
            raise asyncio.CancelledError from None
        except CancelRequested:
            self.stop("cancelled")
            raise asyncio.CancelledError from None
        except Exception as error:
            # Not the fault of the workflow, so its code does not get to see this. The worker decides what to do.
            if not self._stop:
                self._problem = error
                self._stop = "trouble"
                self._changed.set()
            raise asyncio.CancelledError from None

    # Requests

    async def step(
        self,
        kind: Literal["step", "transaction"],
        function: Callable[..., Any],
        options: StepOptions,
        name: str,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> Any:
        with self.request(f"{kind} {name!r}") as scope:
            input = codec.encode_arguments(_name_arguments(function, args, kwargs, skip=kind == "transaction"))
            returns = codec.return_annotation(function)
            path, record = self.place(scope, kind, name, input)
            if record is not None and record.status in ("completed", "failed"):
                return settle(record, returns)
            drops = 0
            attempt, failures = (record.attempt, record.failures) if record is not None else (0, 0)
            if record is not None and record.status == "backoff" and record.deadline is not None:
                await self.block(record.deadline, None)
            while True:
                if self._draining:
                    self._check_drained()
                    await asyncio.get_running_loop().create_future()  # Until the run is given back.
                start = Start(path, kind, name, input, attempt + 1)
                begun = await self.write(self._store.begin(self.owner, start))
                if begun.status in ("completed", "failed"):
                    return settle(begun, returns)
                attempt = begun.attempt
                info = StepInfo(self.owner.run_id, path, name, attempt, begun.interruptions)
                reach("begun", name)
                self._stepping += 1
                try:
                    if drops >= MAX_DROPS:
                        drops = 0
                        raise ConnectionError(f"the transaction lost its connection {MAX_DROPS} times in a row")
                    if kind == "transaction":
                        output = await self._transact(function, args, kwargs, info, options, start, returns)
                    else:
                        value = await self._invoke(function, args, kwargs, info, options.timeout)
                        reach("effect", name)
                        output = codec.encode(value, returns)
                        codec.decode(output, returns)  # Better to fail now than in every replay.
                        await self.write(self._store.complete(self.owner, start, output))
                        reach("recorded", name)
                    return codec.decode(output, returns)
                except LeaseLost:
                    self.stop("lost")
                    raise asyncio.CancelledError from None
                except _Dropped as error:
                    # Perhaps the commit went through and only the answer got lost. Then the next `begin` finds the
                    # step completed. That is why this is not recorded as a failure.
                    log.warning("run %s: %s lost its connection: %s", self.owner.run_id, name, error)
                    drops += 1
                    await asyncio.sleep(min(2, 0.1 * 2**drops))
                    continue
                except (Exception, SystemExit) as error:
                    failures += 1
                    delay = options.retry.delay(failures, error)
                    text = error_text(error)
                    log.info("run %s: %s failed (%s): %s", self.owner.run_id, name, failures, error)
                    await self.write(self._store.fail(self.owner, start, text, delay))
                    if delay is None:
                        raise _step_error(name, path, text) from None
                    retry_at = time.monotonic() + delay
                finally:
                    self._stepping -= 1
                    self._check_drained()
                await self.block(retry_at, None)

    async def _invoke(
        self,
        function: Callable[..., Any],
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        info: StepInfo,
        timeout: float | None,
    ) -> Any:
        token = _step.set(info)
        limit = asyncio.timeout(timeout)
        try:
            async with limit:
                if inspect.iscoroutinefunction(inspect.unwrap(function)):
                    return await function(*args, **kwargs)
                # In a thread, so that a slow function does not keep the worker from extending its lease.
                context = contextvars.copy_context()
                result = await asyncio.get_running_loop().run_in_executor(
                    self._threads, context.run, _call_in_thread, function, args, kwargs
                )
                return await result if inspect.isawaitable(result) else result
        except TimeoutError:
            if limit.expired():
                raise TimeoutError(f"took longer than {timeout:g} seconds") from None
            raise
        except asyncio.CancelledError:
            task = asyncio.current_task()
            if self._closed or self._stop or (task is not None and task.cancelling()):
                raise
            raise RuntimeError("The step was cancelled from inside.") from None
        finally:
            _step.reset(token)

    async def _transact(
        self,
        function: Callable[..., Any],
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        info: StepInfo,
        options: StepOptions,
        start: Start,
        returns: Any,
    ) -> str:
        """Runs the function and records its result in the same transaction."""
        connection: Connection | None = None
        try:
            async with self._store.database.connection() as connection:
                try:
                    async with connection.transaction():
                        value = await self._invoke(function, (connection, *args), kwargs, info, options.timeout)
                        output = codec.encode(value, returns)
                        codec.decode(output, returns)
                        if not connection.is_in_transaction():
                            raise RuntimeError("The step ended the transaction it was given.")
                        # Last, because this locks the run until the commit.
                        await self._store.complete_with(connection, self.owner, start, output)
                        reach("commit", info.name)
                    reach("committed", info.name)
                    return output
                except LeaseLost:
                    await self._store.note_refusal(connection, self.owner)
                    raise
                except asyncio.CancelledError:
                    # Hang up. The server rolls back, and there is nothing to negotiate about.
                    connection.terminate()
                    raise
                except Exception as error:
                    if isinstance(error, asyncpg.InternalClientError):
                        connection.terminate()
                    if not is_open(connection):
                        raise _Dropped(str(error)) from error
                    raise
                finally:
                    if is_open(connection):
                        await connection.reset()  # The function may have changed settings of the session.
        except Exception as error:
            if connection is None and is_disconnect(error):
                raise _Dropped(str(error)) from error
            raise

    async def gather(self, branches: Sequence[Awaitable[Any]], limit: int | None) -> list[Any]:
        """Runs branches side by side and waits for all of them, also if one fails."""
        try:
            with self.request("gather()") as scope:
                path = self.place_gather(scope)
                if not branches:
                    return []
                results: list[Any] = [None] * len(branches)
                errors: dict[int, BaseException] = {}
                queue = iter(enumerate(branches))
                done = asyncio.get_running_loop().create_future()
                runners = min(len(branches), limit or len(branches))
                left = runners

                async def runner() -> None:
                    nonlocal left
                    for index, branch in queue:
                        _scope.set(Scope((*path, index), asyncio.current_task()))
                        try:
                            results[index] = await branch
                        except BaseException as error:
                            if self._closed or self._stop:
                                raise
                            errors[index] = error
                    left -= 1
                    if left == 0:
                        # This runner's place in the count goes to the code that waits for the gather.
                        done.set_result(None)
                    else:
                        self._leave()

                self._active += runners - 1
                for number in range(runners):
                    task = asyncio.create_task(runner(), name=f"holdfast-branch-{number}")
                    self._branches.add(task)
                await done
                if errors:
                    # Always the first in the order of the code, and not the first in time.
                    first, *others = (errors[index] for index in sorted(errors))
                    _siblings(first).extend(others)
                    raise first
                return results
        finally:
            for branch in branches:
                if inspect.iscoroutine(branch) and inspect.getcoroutinestate(branch) == inspect.CORO_CREATED:
                    branch.close()  # It never got to run, and Python would complain about that.

    async def wait(
        self, kind: Literal["signal", "approval"], name: str, details: str | None, timeout: float | None
    ) -> Any:
        """Returns `{"value": ...}` or `{"timed_out": true}`."""
        with self.request(f"{kind} {name!r}") as scope:
            path, record = self.place(scope, kind, name)
            if record is None:
                record = await self.write(self._store.open_wait(self.owner, path, kind, name, details or "{}", timeout))
                reach("waiting", name)
            signal = approval_signal(path) if kind == "approval" else name
            while record.output is None:
                async with self._checks:
                    output, inbox = await self.write(self._store.take_signal(self.owner, path, signal))
                if output is not None:
                    reach("signalled", name)
                    return json.loads(output)
                if record.deadline is not None and record.deadline <= time.monotonic():
                    record.output = json.dumps({"timed_out": True})
                    await self.write(self._store.end_wait(self.owner, path, record.output))
                    break
                await self.block(record.deadline, inbox)
            return json.loads(record.output)

    async def sleep(self, seconds: float) -> None:
        with self.request("sleep") as scope:
            path, record = self.place(scope, "sleep", "sleep")
            if record is None:
                details = json.dumps({"seconds": seconds})
                record = await self.write(self._store.open_wait(self.owner, path, "sleep", "sleep", details, seconds))
            if record.status == "completed":
                return
            while record.deadline is not None and record.deadline > time.monotonic():
                await self.block(record.deadline, None)
            await self.write(self._store.end_wait(self.owner, path, "null"))

    async def child(self, call: Call[Any], priority: int) -> Any:
        workflow = call.workflow
        with self.request(f"child {workflow.name!r}") as scope:
            path, record = self.place(scope, "child", workflow.name, call.input)
            if record is None:
                # Always the same id for the same place, so that a repeated start finds the run that is there. After a
                # retry by a person it has to be a new one, since the old run belongs to steps that were dropped.
                child = uuid5(self.owner.run_id, f"{path}/{self._claimed.retries}")
                record = await self.write(
                    self._store.start_child(
                        self.owner, path, child, workflow.name, workflow.version, workflow.queue, call.input, priority
                    )
                )
                reach("child", workflow.name)
            assert record.child_id is not None
            while record.status == "waiting":
                async with self._checks:
                    found, inbox = await self.write(self._store.take_child(self.owner, path, record.child_id))
                if found is not None:
                    record = found
                else:
                    await self.block(None, inbox)
            return settle(record, workflow.returns)

    async def mark(self, kind: Literal["now", "patch"], name: str) -> StepRecord | None:
        with self.request(f"{kind}()") as scope:
            if kind == "patch":
                path = self.patch(scope, name)
                if path is None:
                    return None
                record = self._history.get(path)
            else:
                path, record = self.place(scope, kind, name)
            if record is None:
                record = await self.write(self._store.mark(self.owner, path, kind, name))
            return record

    def draw(self) -> bytes:
        """Random bytes that are the same in every replay. They follow from the id of the run and the position."""
        scope = self.scope("random()")
        scope.draws += 1
        seed = f"{self.owner.run_id}/{scope.path}/{scope.draws}"
        return hashlib.sha256(seed.encode()).digest()


def approval_signal(path: Sequence[int]) -> str:
    return f"approval:{'.'.join(map(str, path))}"


def settle(record: StepRecord, returns: Any) -> Any:
    """Returns the recorded result, or raises the recorded failure."""
    if record.status == "failed":
        raise _step_error(record.name, record.path, record.error or "{}", record.kind)
    return codec.decode(record.output or "null", returns)


def _step_error(name: str, path: Path, text: str, kind: str = "step") -> StepError:
    error = json.loads(text)
    make = ChildError if kind == "child" else StepError
    return make(name, path, error.get("type", "Error"), error.get("message", ""))


def _siblings(error: BaseException) -> list[BaseException]:
    """Other errors of the same gather, kept on the one that is raised."""
    if not hasattr(error, "__holdfast_siblings__"):
        error.__holdfast_siblings__ = []  # type: ignore[attr-defined]
    siblings: list[BaseException] = error.__holdfast_siblings__  # type: ignore[attr-defined]
    return siblings


def failed_paths(error: BaseException | None) -> list[Path]:
    """The steps whose failure ended a run, found through the errors that were raised because of them."""
    paths: list[Path] = []
    seen: set[int] = set()
    queue = [error]
    while queue:
        current = queue.pop()
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        queue.extend(getattr(current, "__holdfast_siblings__", ()))
        if isinstance(current, StepError):
            paths.append(current.path)
        else:
            queue.append(current.__cause__ or (None if current.__suppress_context__ else current.__context__))
    return sorted(paths)


_OWN_FILES = (os.path.dirname(__file__), os.path.dirname(inspect.getfile(Executor)))


def error_text(error: BaseException) -> str:
    """An error as JSON. The trace starts where the code of the user starts."""
    trace = error.__traceback__
    while trace is not None and os.path.dirname(trace.tb_frame.f_code.co_filename) in _OWN_FILES:
        trace = trace.tb_next
    lines = [] if trace is None else traceback.format_tb(trace, limit=-20)
    # Only what str() and repr() of a stranger's exception can do wrong is caught here.
    try:
        message = str(error)
    except Exception:
        message = "(the error has no readable message)"
    if isinstance(error, SystemExit):
        message = f"the step tried to end the process ({message})"
    details: dict[str, Any] = {"type": type(error).__name__, "message": codec.clean(message)}
    if lines and not isinstance(error, NonDeterminismError):
        details["trace"] = codec.clean("".join(lines))
    paths = failed_paths(error)
    if paths:
        details["steps"] = [list(path) for path in paths]
    return json.dumps(details)


def _call_in_thread(function: Callable[..., Any], args: tuple[Any, ...], kwargs: dict[str, Any]) -> Any:
    try:
        return function(*args, **kwargs)
    except StopIteration as error:
        # A future cannot carry this one, and the step would hang.
        raise RuntimeError("The step raised StopIteration.") from error


def _name_arguments(
    function: Callable[..., Any], args: tuple[Any, ...], kwargs: dict[str, Any], *, skip: bool
) -> dict[str, Any]:
    """The arguments by name, for people who read the history."""
    try:
        signature = inspect.signature(function)
    except (ValueError, TypeError):  # Some functions written in C do not tell.
        return {"args": list(args), **kwargs}
    bound = signature.bind(*((None, *args) if skip else args), **kwargs)
    names = list(bound.arguments)
    return {name: bound.arguments[name] for name in (names[1:] if skip else names)}


def _title(record: StepRecord) -> str:
    return f"{record.kind} {record.name!r}" if record.name != record.kind else record.kind


def _short(text: str) -> str:
    return text if len(text) <= 300 else f"{text[:300]}..."
