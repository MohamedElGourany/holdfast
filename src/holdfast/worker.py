"""The process that carries out runs."""

import asyncio
import contextlib
import logging
import os
import socket
import time
from collections.abc import Callable, Coroutine, Iterable
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from uuid import UUID, uuid4

import asyncpg

from .app import App
from .client import Holdfast
from .context import Context
from .database import is_transient
from .errors import LeaseLost
from .execution import CLEANUP, Execution, error_text
from .queue import Claimed, WorkerQueue
from .store import Store

log = logging.getLogger("holdfast")


class Worker:
    """Takes runs from the queues and carries them out, up to `slots` at the same time.

    The worker holds one lease for all of its runs and extends it three times per `lease`. If it cannot, because the
    process hangs, the machine is gone or the network is down, other workers take over when the lease has run out.
    A shorter lease means a faster takeover, and more false alarms.

    The lease is extended from the event loop on purpose: a loop that is blocked cannot do useful work either. So an
    async step must not block. Ordinary functions run in threads and may take as long as they like.
    """

    def __init__(
        self,
        holdfast: Holdfast,
        app: App,
        *,
        queues: Iterable[str] | None = None,
        slots: int = 10,
        lease: float = 30.0,
        poll: float = 1.0,
        max_losses: int = 10,
        grace: float = 20.0,
        name: str | None = None,
    ) -> None:
        if slots < 1 or lease <= 0 or poll <= 0 or max_losses < 1:
            raise ValueError("slots, lease, poll and max_losses have to be positive")
        if not app.workflows:
            raise ValueError("The app has no workflows.")
        self.name = name or f"{socket.gethostname()}:{os.getpid()}"
        self._holdfast = holdfast
        self._app = app
        self._queues = list(queues) if queues is not None else sorted(app.queues)
        self._slots = slots
        self._lease = lease
        self._poll = poll
        self._max_losses = max_losses
        self._grace = grace
        self._store = Store(holdfast.database)
        self._threads = ThreadPoolExecutor(max_workers=max(slots, 4), thread_name_prefix="holdfast-step")
        self._executions: dict[UUID, Execution] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        self._news = asyncio.Event()
        self._stopping = asyncio.Event()
        self._doubt = asyncio.Event()
        """Set when a write was refused, which means that the lease may be gone."""
        self._limited: set[str] = set()
        self._wake_in: float | None = None

    def stop(self) -> None:
        """Takes no more runs and lets `run` return soon.

        Steps in progress get `grace` seconds to finish. Then the runs are given back, and other workers continue them.
        """
        self._stopping.set()
        self._news.set()

    async def run(self) -> None:
        """Works until `stop` is called."""
        await self._holdfast.database.check_schema()
        first = WorkerQueue(self._holdfast.database, uuid4())
        await first.publish(self._app.queues.values(), self._app.schedules.values())
        try:
            with self._holdfast.listener.subscribe(self._hear):
                while not self._stopping.is_set():
                    # A worker whose lease ran out does not come back. It starts over under a new id, so that there is
                    # never a doubt about which runs are its own.
                    await self._serve(WorkerQueue(self._holdfast.database, uuid4()))
        finally:
            self._threads.shutdown(wait=False, cancel_futures=True)

    async def _serve(self, queue: WorkerQueue) -> None:
        """One lease, from beginning to end."""
        await queue.register(self.name, self._queues, self._slots, self._lease)
        self._limited = await queue.limited_queues()
        log.info("worker %s (%s) is ready for %s", self.name, queue.worker, ", ".join(self._queues))
        lost = asyncio.Event()
        duties = [
            asyncio.create_task(self._extend(queue, lost)),
            asyncio.create_task(self._forever(self._look_after, queue)),
            asyncio.create_task(self._forever(self._take_runs, queue, lost)),
        ]
        ends = [asyncio.create_task(lost.wait()), asyncio.create_task(self._stopping.wait())]
        try:
            await asyncio.wait(ends, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in (*duties[1:], *ends):
                task.cancel()
            await asyncio.wait([*duties[1:], *ends])
            await self._let_go(lost.is_set())
            duties[0].cancel()
            await asyncio.wait(duties[:1])
        if lost.is_set():
            log.warning("worker %s (%s) lost its lease", self.name, queue.worker)
        else:
            await queue.leave()

    async def _let_go(self, lost: bool) -> None:
        for execution in self._executions.values():
            if lost:
                execution.stop("lost")
            else:
                execution.drain()
        if self._tasks and not lost:
            await asyncio.wait(self._tasks, timeout=self._grace)
        for execution in self._executions.values():
            execution.stop("released")
        if self._tasks:
            await asyncio.wait(self._tasks, timeout=2 * CLEANUP)
        for task in self._tasks:  # Without a database they would try to write forever.
            task.cancel()

    # Duties

    async def _forever(self, duty: Callable[..., Coroutine[Any, Any, None]], *args: Any) -> None:
        while True:
            try:
                await duty(*args)
            except Exception:
                log.exception("worker %s: %s failed", self.name, duty.__name__)
            await asyncio.sleep(self._poll)

    async def _extend(self, queue: WorkerQueue, lost: asyncio.Event) -> None:
        """Extends the lease on a connection of its own, so that busy runs cannot get in the way."""
        connection: asyncpg.Connection[asyncpg.Record] | None = None
        valid_until = time.monotonic() + self._lease
        interval = self._lease / 3
        try:
            while True:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._doubt.wait(), interval)
                self._doubt.clear()
                asked = time.monotonic()
                try:
                    async with asyncio.timeout(max(0.1, valid_until - asked)):
                        if connection is None or connection.is_closed():
                            connection = await self._holdfast.database.connect()
                        if not await queue.extend_lease(connection, self._lease):
                            lost.set()
                            return
                    # Counted from before the question, so this is never later than what the database thinks.
                    valid_until = asked + self._lease
                    interval = self._lease / 3
                except Exception as error:
                    if not (is_transient(error) or isinstance(error, TimeoutError)):
                        log.exception("worker %s cannot extend its lease", self.name)
                    if connection is not None:
                        connection.terminate()
                        connection = None
                    if time.monotonic() >= valid_until:
                        lost.set()
                        return
                    interval = min(0.5, self._lease / 10)
        finally:
            if connection is not None:
                connection.terminate()

    async def _look_after(self, queue: WorkerQueue) -> None:
        while True:
            requeued, failed = await queue.reap(self._max_losses)
            if requeued or failed:
                log.warning("took back %s runs of lost workers, and gave up on %s", requeued, failed)
            for name in await queue.run_schedules():
                log.info("schedule %s started a run", name)
            self._limited = await queue.limited_queues()
            for run_id in await queue.cancelled():
                if run_id in self._executions:
                    self._executions[run_id].stop("cancelled")
            for execution in self._executions.values():
                execution.poke()
            wake_in = await queue.fire_timers()
            self._news.set()
            await asyncio.sleep(self._poll if wake_in is None else min(self._poll, wake_in + 0.005))

    async def _take_runs(self, queue: WorkerQueue, lost: asyncio.Event) -> None:
        while True:
            self._news.clear()
            for name in self._queues:
                free = self._slots - len(self._tasks)
                if free < 1:
                    break
                try:
                    claimed = await queue.claim(name, self._app.workflows, free, name in self._limited)
                except Exception as error:
                    if not is_transient(error):
                        raise
                    log.warning("worker %s: %s", self.name, error or type(error).__name__)
                    # Nothing is known about what this worker has now, except for what it had before.
                    await queue.drop_strays(self._executions)
                    self._news.set()
                    await asyncio.sleep(0.1)
                    break
                for run in claimed:
                    self._begin(run, lost)
            await self._news.wait()

    def _begin(self, claimed: Claimed, lost: asyncio.Event) -> None:
        workflow = self._app.workflows[claimed.workflow, claimed.version]
        execution = Execution(self._store, claimed, workflow, self._threads)
        run_id = claimed.owner.run_id
        self._executions[run_id] = execution
        task = asyncio.create_task(self._carry_out(execution), name=f"holdfast-{run_id}")
        self._tasks.add(task)

        def done(task: asyncio.Task[None]) -> None:
            self._tasks.discard(task)
            if self._executions.get(run_id) is execution:
                del self._executions[run_id]
            self._news.set()

        task.add_done_callback(done)

    async def _carry_out(self, execution: Execution) -> None:
        run_id, name = execution.owner.run_id, execution.workflow.name
        try:
            ending = await execution.run(Context(execution))
        except Exception as error:
            # Something is wrong with this process, the database or Holdfast itself, and not with the workflow. The run
            # gets another chance elsewhere, as if this worker had died.
            log.exception("run %s of %s stopped unexpectedly", run_id, name)
            with contextlib.suppress(LeaseLost):
                await self._store.abandon(execution.owner, error_text(error), self._max_losses)
            return
        if ending == "lost":
            self._doubt.set()
        log.info("run %s of %s: %s", run_id, name, ending)

    # Notifications

    def _hear(self, message: str) -> None:
        kind, _, rest = message.partition(":")
        if kind == "run":
            for run_id, execution in self._executions.items():
                if str(run_id) == rest:
                    execution.poke()
        elif kind == "queue" and rest not in self._queues:
            return
        self._news.set()
