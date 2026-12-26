"""The side that starts runs and talks to them."""

import asyncio
import contextlib
import json
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Generic, Literal, TypeVar
from uuid import UUID, uuid4

import asyncpg

from . import codec
from .app import Call
from .database import CHANNEL, Connection, Database, Listener
from .errors import KeyConflict, NotFound, PayloadError, RunCancelled, RunFailed, SchemaError, WrongState
from .execution import approval_signal
from .retry import Duration, in_seconds
from .store import Path

T = TypeVar("T")
Status = Literal["queued", "running", "waiting", "completed", "failed", "cancelled"]

# Raises the count of events in the row of the run and wakes it. That this always updates the row, whatever its state,
# is what keeps a run from parking at the wrong moment, see `Store.park`.
_TELL = """UPDATE holdfast.runs
    SET inbox = inbox + 1, status = CASE status WHEN 'waiting' THEN 'queued' ELSE status END,
        available_at = CASE status WHEN 'waiting' THEN clock_timestamp() ELSE available_at END"""


@dataclass(frozen=True)
class Run(Generic[T]):
    """A run that was started."""

    id: UUID
    _holdfast: "Holdfast"
    _returns: Any

    async def status(self) -> Status:
        return (await self._holdfast._read_run(self.id))["status"]  # type: ignore[no-any-return]

    async def result(self, timeout: Duration | None = None) -> T:
        """Waits for the run to end. Raises `RunFailed` or `RunCancelled`, or TimeoutError if it takes too long."""
        row = await self._holdfast._wait(self.id, None if timeout is None else in_seconds(timeout))
        if row["status"] == "failed":
            error = json.loads(row["error"])
            raise RunFailed(self.id, error["type"], error["message"])
        if row["status"] == "cancelled":
            raise RunCancelled(f"run {self.id} was cancelled")
        value: T = codec.decode(row["output"], self._returns)
        return value


class Holdfast:
    """A connection to the database that holds the runs. Use it as `async with Holdfast(dsn) as holdfast:`."""

    def __init__(self, dsn: str, *, pool_size: int = 10, statement_cache_size: int = 100) -> None:
        self.database = Database(dsn, pool_size=pool_size, statement_cache_size=statement_cache_size)
        self.listener = Listener(self.database)

    async def __aenter__(self) -> "Holdfast":
        await self.database.open()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.listener.close()
        await self.database.close()

    async def migrate(self) -> list[str]:
        """Creates or updates the tables. Any number of processes may do this at the same time."""
        return await self.database.migrate()

    async def _run(self, work: Callable[[Connection], Awaitable[T]]) -> T:
        try:
            return await self.database.run(work)
        except (asyncpg.UndefinedTableError, asyncpg.UndefinedColumnError, asyncpg.InvalidSchemaNameError) as error:
            raise SchemaError(f"{error}. Run `holdfast migrate` first.") from None

    # Starting

    async def start(
        self,
        call: Call[T],
        *,
        key: str | None = None,
        queue: str | None = None,
        priority: int = 0,
        delay: Duration = 0,
        concurrency_key: str | None = None,
        connection: Connection | None = None,
    ) -> Run[T]:
        """Starts a run: `await holdfast.start(refund("A-1"), key="refund-A-1")`.

        With a `key` there is only ever one run of the workflow for that key, and starting it again returns the same
        run. With a `connection`, the run is part of the transaction that is open there: it exists once that
        transaction is committed, and never if it is rolled back.
        """
        run_id = uuid4()  # Chosen here, so that repeating the insert after a broken connection changes nothing.

        async def work(connection: Connection) -> UUID:
            return await insert_run(
                connection,
                run_id,
                call,
                key=key,
                queue=queue or call.workflow.queue,
                priority=priority,
                delay=in_seconds(delay),
                concurrency_key=concurrency_key,
            )

        found = await self._run(work) if connection is None else await work(connection)
        return Run(found, self, call.workflow.returns)

    # Talking to a run

    async def signal(self, run_id: UUID, name: str, payload: Any = None) -> None:
        """Sends a signal for `ctx.wait_for`. It is kept until the workflow asks for it."""
        if name.startswith("approval:"):
            raise ValueError("Names that start with 'approval:' are reserved. Use decide().")
        signal_id = uuid4()
        text = json.dumps(json.loads(codec.encode_arguments({"payload": payload}))["payload"])

        async def work(connection: Connection) -> None:
            sent = await connection.fetchval(
                f"""
                WITH run AS ({_TELL} WHERE id = $1 AND finished_at IS NULL RETURNING id, queue), sent AS (
                    INSERT INTO holdfast.signals (id, run_id, name, payload) SELECT $2, id, $3, $4 FROM run
                    ON CONFLICT (id) DO NOTHING
                )
                SELECT 1, pg_notify($5, 'run:' || id), pg_notify($5, 'queue:' || queue) FROM run
                """,
                run_id,
                signal_id,
                name,
                text,
                CHANNEL,
            )
            if sent is None:
                await _explain(connection, run_id, "take a signal")

        await self._run(work)

    async def decide(
        self,
        run_id: UUID,
        approved: bool,
        *,
        path: Path | None = None,
        by: str | None = None,
        note: str | None = None,
    ) -> None:
        """Answers an approval. The first answer counts, and later ones raise `WrongState`.

        `path` says which one is meant, and is only needed if the run waits for several at the same time.
        """
        decision_id = uuid4()
        payload = {"approved": approved, "by": by and codec.clean(by, 200), "note": note and codec.clean(note, 2000)}

        async def work(connection: Connection) -> None:
            async with connection.transaction():
                run = await connection.fetchrow(
                    f"{_TELL} WHERE id = $1 AND finished_at IS NULL RETURNING queue", run_id
                )
                if run is None:
                    await _explain(connection, run_id, "take a decision")
                    return
                rows = await connection.fetch(
                    "SELECT path FROM holdfast.steps WHERE run_id = $1 AND kind = 'approval' AND status = 'waiting'",
                    run_id,
                )
                open_paths = [tuple(row["path"]) for row in rows]
                if path is None and len(open_paths) > 1:
                    raise WrongState("The run waits for several approvals. Say which one with `path`.")
                chosen = path if path is not None else next(iter(open_paths), None)
                if chosen is None or chosen not in open_paths:
                    raise NotFound(f"run {run_id} does not wait for this approval")
                stored = await connection.fetchval(
                    """
                    INSERT INTO holdfast.signals (id, run_id, name, payload) VALUES ($1, $2, $3, $4)
                    ON CONFLICT DO NOTHING RETURNING 1
                    """,
                    decision_id,
                    run_id,
                    approval_signal(chosen),
                    json.dumps(payload),
                )
                if stored is None:
                    if await connection.fetchval("SELECT 1 FROM holdfast.signals WHERE id = $1", decision_id):
                        return  # Our own, from a try whose answer got lost.
                    raise WrongState("Somebody has decided this already.")
                await _act(connection, run_id, "approve" if approved else "reject", by, {"path": chosen, "note": note})
                await _notify(connection, f"run:{run_id}", f"queue:{run['queue']}")

        await self._run(work)

    async def cancel(self, run_id: UUID, *, by: str | None = None) -> None:
        """Stops a run and its children. A run that is being worked on stops within about a second.

        Async steps are interrupted. A step in a thread cannot be, so it runs to its end, and its result is dropped.
        """

        async def work(connection: Connection) -> None:
            async with connection.transaction():
                if not await _cancel_tree(connection, run_id):
                    await _explain(connection, run_id, "be cancelled")
                await _act(connection, run_id, "cancel", by, {})

        await self._run(work)

    async def retry(self, run_id: UUID, *, by: str | None = None) -> list[str]:
        """Continues a failed or cancelled run from the step that failed.

        Steps that finished before it are kept. What the workflow did after the failure, for example to clean up,
        is dropped from the history, and the names of those steps are returned.
        """

        async def work(connection: Connection) -> list[str]:
            async with connection.transaction():
                dropped = await _retry(connection, run_id)
                await _act(connection, run_id, "retry", by, {"dropped": dropped})
                return dropped

        return await self._run(work)

    async def prune(self, older_than: timedelta) -> int:
        """Deletes runs that ended before that time, with their history and their keys. Returns how many."""

        async def work(connection: Connection) -> int:
            deleted = await connection.fetch(
                """
                DELETE FROM holdfast.runs WHERE id IN (
                    SELECT r.id FROM holdfast.runs r LEFT JOIN holdfast.runs parent ON parent.id = r.parent_id
                    WHERE r.finished_at < now() - $1::interval AND (parent.id IS NULL OR parent.finished_at IS NOT NULL)
                    LIMIT 1000
                ) RETURNING 1
                """,
                older_than,
            )
            return len(deleted)

        async def forget_workers(connection: Connection) -> None:
            await connection.execute(
                "DELETE FROM holdfast.workers w WHERE ended_at < now() - $1::interval "
                "AND NOT EXISTS (SELECT 1 FROM holdfast.tenures t WHERE t.worker = w.id)",
                older_than,
            )

        total = 0
        while count := await self._run(work):
            total += count
        await self._run(forget_workers)
        return total

    # Reading

    async def find(self, run_id: UUID, returns: type[T] | Any = Any) -> Run[T]:
        """The handle of a run that was started earlier or elsewhere."""
        await self._read_run(run_id)
        return Run(run_id, self, returns)

    async def _read_run(self, run_id: UUID) -> asyncpg.Record:
        async def work(connection: Connection) -> asyncpg.Record | None:
            return await connection.fetchrow(
                "SELECT status, output, error, finished_at FROM holdfast.runs WHERE id = $1", run_id
            )

        row = await self._run(work)
        if row is None:
            raise NotFound(f"there is no run {run_id}")
        return row

    async def _wait(self, run_id: UUID, timeout: float | None) -> asyncpg.Record:
        deadline = None if timeout is None else time.monotonic() + timeout
        news = asyncio.Event()
        messages = ("", f"run:{run_id}")
        with self.listener.subscribe(lambda message: news.set() if message in messages else None):
            while True:
                news.clear()
                row = await self._read_run(run_id)
                if row["finished_at"] is not None:
                    return row
                left = None if deadline is None else deadline - time.monotonic()
                if left is not None and left <= 0:
                    raise TimeoutError(f"run {run_id} is still {row['status']}")
                # Looks again after a while in any case, because a notification can get lost.
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(news.wait(), min(2.0, left) if left is not None else 2.0)


async def insert_run(
    connection: Connection,
    run_id: UUID,
    call: Call[Any],
    *,
    key: str | None,
    queue: str,
    priority: int,
    delay: float,
    concurrency_key: str | None,
) -> UUID:
    created = await connection.fetchval(
        """
        WITH created AS (
            INSERT INTO holdfast.runs
                (id, workflow, version, queue, key, priority, concurrency_key, input, status, available_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, CASE WHEN $9::float8 > 0 THEN 'waiting' ELSE 'queued' END,
                clock_timestamp() + $9::float8 * interval '1 second')
            ON CONFLICT DO NOTHING RETURNING id
        )
        SELECT id, pg_notify($10, 'queue:' || $4) FROM created
        """,
        run_id,
        call.workflow.name,
        call.workflow.version,
        queue,
        key,
        priority,
        concurrency_key,
        call.input,
        delay,
        CHANNEL,
    )
    if created is not None:
        return run_id
    found = await connection.fetchrow(
        "SELECT id, input FROM holdfast.runs WHERE id = $1 OR (workflow = $2 AND key = $3) ORDER BY id = $1 DESC",
        run_id,
        call.workflow.name,
        key,
    )
    if found is None:
        raise WrongState(f"A run of {call.workflow.name} with the key {key!r} was started at the same moment.")
    if not codec.same(found["input"], call.input):
        raise KeyConflict(f"The run of {call.workflow.name} with the key {key!r} was started with other arguments.")
    existing: UUID = found["id"]
    return existing


async def _notify(connection: Connection, *messages: str) -> None:
    for message in messages:
        await connection.execute("SELECT pg_notify($1, $2)", CHANNEL, message)


async def _act(connection: Connection, run_id: UUID, kind: str, actor: str | None, detail: dict[str, Any]) -> None:
    detail = {k: codec.clean(v, 2000) if isinstance(v, str) else v for k, v in detail.items()}
    await connection.execute(
        "INSERT INTO holdfast.actions (id, run_id, kind, actor, detail) VALUES ($1, $2, $3, $4, $5)",
        uuid4(),
        run_id,
        kind,
        actor and codec.clean(actor, 200),
        json.dumps(detail),
    )


async def _explain(connection: Connection, run_id: UUID, what: str) -> None:
    status = await connection.fetchval("SELECT status FROM holdfast.runs WHERE id = $1", run_id)
    if status is None:
        raise NotFound(f"there is no run {run_id}")
    raise WrongState(f"run {run_id} is {status}, so it cannot {what}")


async def _cancel_tree(connection: Connection, run_id: UUID) -> bool:
    """Marks runs that are being worked on, and ends the others at once. Parents come before their children."""
    row = await connection.fetchrow(
        """
        UPDATE holdfast.runs
        SET cancel_requested = true, inbox = inbox + 1,
            status = CASE WHEN status = 'running' THEN status ELSE 'cancelled' END,
            finished_at = CASE WHEN status = 'running' THEN NULL ELSE clock_timestamp() END
        WHERE id = $1 AND finished_at IS NULL RETURNING status, parent_id
        """,
        run_id,
    )
    if row is None:
        return False
    if row["status"] == "cancelled":
        await connection.execute(
            "UPDATE holdfast.steps SET status = 'interrupted' WHERE run_id = $1 AND status IN ('running', 'waiting')",
            run_id,
        )
        parent = await connection.fetchrow(
            f"{_TELL} WHERE id = $1 AND finished_at IS NULL RETURNING id, queue", row["parent_id"]
        )
        if parent is not None:
            await _notify(connection, f"run:{parent['id']}", f"queue:{parent['queue']}")
    await _notify(connection, f"run:{run_id}")
    children = await connection.fetch(
        "SELECT id FROM holdfast.runs WHERE parent_id = $1 AND finished_at IS NULL ORDER BY id", run_id
    )
    for child in children:
        await _cancel_tree(connection, child["id"])
    return True


async def _retry(connection: Connection, run_id: UUID) -> list[str]:
    run = await connection.fetchrow(
        "SELECT status, error, queue, workflow FROM holdfast.runs WHERE id = $1 FOR UPDATE", run_id
    )
    if run is None or run["status"] not in ("failed", "cancelled"):
        await _explain(connection, run_id, "be retried")
        raise AssertionError
    failed = [tuple(path) for path in json.loads(run["error"] or "{}").get("steps", [])]
    steps = await connection.fetch(
        "SELECT path, name, kind, status, child_id FROM holdfast.steps WHERE run_id = $1 ORDER BY path", run_id
    )
    dropped = {tuple(step["path"]): step["name"] for step in steps if _is_dropped(tuple(step["path"]), failed)}
    gone = list(dropped)
    await connection.execute(
        "DELETE FROM holdfast.steps WHERE run_id = $1 AND path = ANY(SELECT p::int[] FROM unnest($2::text[]) p)",
        run_id,
        [_array(path) for path in gone],
    )
    # Signals that were used by dropped waits can be used again. Decisions belong to one question, which will be asked
    # anew.
    await connection.execute(
        "DELETE FROM holdfast.signals WHERE run_id = $1 AND name = ANY($2::text[])",
        run_id,
        [approval_signal(path) for path in gone],
    )
    await connection.execute(
        "UPDATE holdfast.signals SET taken_by = NULL "
        "WHERE run_id = $1 AND taken_by = ANY(SELECT p::int[] FROM unnest($2::text[]) p)",
        run_id,
        [_array(path) for path in gone],
    )
    for step in steps:
        if tuple(step["path"]) in dropped:
            continue
        again = tuple(step["path"]) in failed
        if step["kind"] == "child" and (again or step["status"] == "interrupted"):
            child = await connection.fetchval("SELECT status FROM holdfast.runs WHERE id = $1", step["child_id"])
            if child in ("failed", "cancelled"):
                await _retry(connection, step["child_id"])
        if step["kind"] not in ("step", "transaction") and (again or step["status"] == "interrupted"):
            await connection.execute(
                "UPDATE holdfast.steps SET status = 'waiting', error = NULL, finished_at = NULL "
                "WHERE run_id = $1 AND path = $2",
                run_id,
                step["path"],
            )
        elif again:
            # Starts counting failures from zero, and may be called with other arguments, since those are often what
            # was wrong.
            await connection.execute(
                "UPDATE holdfast.steps SET status = 'backoff', failures = 0, wake_at = NULL, input = NULL "
                "WHERE run_id = $1 AND path = $2",
                run_id,
                step["path"],
            )
    await connection.execute(
        """
        UPDATE holdfast.runs
        SET status = 'queued', error = NULL, finished_at = NULL, cancel_requested = false, retries = retries + 1,
            available_at = clock_timestamp()
        WHERE id = $1
        """,
        run_id,
    )
    await _notify(connection, f"queue:{run['queue']}")
    return list(dropped.values())


def _is_dropped(path: Path, failed: list[Path]) -> bool:
    return any(comes_after(path, other) for other in failed)


def comes_after(path: Path, other: Path) -> bool:
    """Whether the workflow can only have asked for `path` after it knew the outcome of `other`.

    Paths alternate between a number in a sequence and the number of a branch. Two paths that part at a branch belong to
    things that ran side by side.
    """
    for index, (one, two) in enumerate(zip(path, other, strict=False)):
        if one != two:
            return index % 2 == 0 and one > two
    return False


def _array(path: Path) -> str:
    return "{" + ",".join(map(str, path)) + "}"


__all__ = ["Holdfast", "PayloadError", "Run", "Status"]
