"""What the worker that holds a run writes to it.

Every write here names the fence the worker got when it took the run, and only goes through while the run still has
that fence. The check and the write are one transaction, and the check locks the row of the run against being taken
(`FOR SHARE`; the weaker `FOR KEY SHARE` would not stop the update that raises the fence). So a worker that was
declared dead and wakes up again can change nothing.

Each write is safe to repeat. If the connection breaks, nobody knows whether the commit went through, and the write
is sent again until there is an answer.
"""

import json
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Literal, TypeVar
from uuid import UUID

import asyncpg

from .database import CHANNEL, Connection, Database
from .errors import LeaseLost

T = TypeVar("T")
Path = tuple[int, ...]
Outcome = Literal["completed", "failed", "cancelled"]

OWNER = """owner AS (
    SELECT id, inbox FROM holdfast.runs WHERE id = $1 AND fence = $2 AND status = 'running' FOR SHARE
)"""

LOSSES = """(
    SELECT count(*) FROM holdfast.tenures t
    WHERE t.run_id = r.id AND (t.ended = 'lost' OR t.ended IS NULL) AND t.started_at > coalesce(
        greatest(
            (SELECT max(s.finished_at) FROM holdfast.steps s WHERE s.run_id = r.id AND s.status = 'completed'),
            (SELECT max(a.created_at) FROM holdfast.actions a WHERE a.run_id = r.id AND a.kind = 'retry')
        ), '-infinity')
)"""
"""How many workers in a row lost the run `r` without finishing a step, including the one that has it.

A person who retries the run starts the count again."""

STEP_COLUMNS = """path, kind, name, status, input, output, error, attempt, failures, child_id,
    extract(epoch FROM wake_at - clock_timestamp())::float8 AS wake_in,
    (SELECT count(*) FROM jsonb_array_elements(past) p WHERE p ->> 'outcome' = 'interrupted')
        + (status IN ('running', 'interrupted') AND kind IN ('step', 'transaction'))::int AS interruptions"""


class CancelRequested(Exception):
    """Somebody wants the run to stop, so it does not start anything new."""


@dataclass(frozen=True)
class Owner:
    """Proof of having taken a run."""

    run_id: UUID
    fence: int
    worker: UUID


@dataclass
class StepRecord:
    path: Path
    kind: str
    name: str
    status: str
    input: str | None
    output: str | None
    error: str | None
    attempt: int
    failures: int
    interruptions: int
    """How many attempts ended without a word. Includes the latest if it is still marked as running."""
    child_id: UUID | None
    deadline: float | None
    """When to go on, on the monotonic clock of this process."""


@dataclass(frozen=True)
class Start:
    """An attempt at a step that is about to begin."""

    path: Path
    kind: str
    name: str
    input: str
    attempt: int


def read_step(row: asyncpg.Record) -> StepRecord:
    return StepRecord(
        path=tuple(row["path"]),
        kind=row["kind"],
        name=row["name"],
        status=row["status"],
        input=row["input"],
        output=row["output"],
        error=row["error"],
        attempt=row["attempt"],
        failures=row["failures"],
        interruptions=row["interruptions"],
        child_id=row["child_id"],
        deadline=None if row["wake_in"] is None else time.monotonic() + row["wake_in"],
    )


class Store:
    def __init__(self, database: Database) -> None:
        self.database = database

    async def _run(self, owner: Owner, work: Callable[[Connection], Awaitable[T]]) -> T:
        async def attempt(connection: Connection) -> T:
            try:
                return await work(connection)
            except LeaseLost:
                await self.note_refusal(connection, owner)
                raise

        # There is no point in giving up: the worker cancels the task when its lease has run out.
        return await self.database.run(attempt, patience=None)

    async def note_refusal(self, connection: Connection, owner: Owner) -> None:
        """Leaves a trace of a write by a worker that had lost the run, for whoever looks at it later."""
        await connection.execute(
            "UPDATE holdfast.tenures SET refused = refused + 1 WHERE run_id = $1 AND fence = $2 AND ended = 'lost'",
            owner.run_id,
            owner.fence,
        )

    async def history(self, run_id: UUID) -> list[StepRecord]:
        async def work(connection: Connection) -> list[StepRecord]:
            rows = await connection.fetch(f"SELECT {STEP_COLUMNS} FROM holdfast.steps WHERE run_id = $1", run_id)
            return [read_step(row) for row in rows]

        return await self.database.run(work, patience=None)

    # Steps

    async def begin(self, owner: Owner, start: Start) -> StepRecord:
        """Records that an attempt begins. Returns the row, which may turn out to be completed already."""

        async def work(connection: Connection) -> StepRecord:
            # Nothing depends on this row surviving a crash of the server, so its commit does not wait for the disk.
            # `complete` puts it back if it got lost.
            row = await connection.fetchrow(
                f"""
                WITH relaxed AS MATERIALIZED (SELECT set_config('synchronous_commit', 'off', true)),
                owner AS (
                    SELECT r.id FROM holdfast.runs r, relaxed
                    WHERE r.id = $1 AND r.fence = $2 AND r.status = 'running' FOR SHARE OF r
                )
                {_BEGIN}
                """,
                *_begin_values(owner, start),
            )
            step = read_step(row) if row is not None else await self._look(connection, owner, start.path)
            if step.status == "running":
                step.interruptions -= 1  # Not this one, so far.
            return step

        return await self._run(owner, work)

    async def complete(self, owner: Owner, start: Start, output: str) -> None:
        async def work(connection: Connection) -> None:
            await self.complete_with(connection, owner, start, output)

        await self._run(owner, work)

    async def complete_with(self, connection: Connection, owner: Owner, start: Start, output: str) -> None:
        """Records the result on a given connection, which may be in the middle of a transaction."""
        sql = f"""
            WITH {OWNER}
            UPDATE holdfast.steps s
            SET status = 'completed', output = $5, error = NULL, finished_at = clock_timestamp()
            FROM owner WHERE s.run_id = owner.id AND s.path = $3 AND s.attempt = $4 AND s.status = 'running'
            RETURNING 1
        """
        values = (owner.run_id, owner.fence, list(start.path), start.attempt, output)
        if await connection.fetchval(sql, *values) is not None:
            return
        found = await self._find(connection, owner, start.path)
        if found is not None and found.status == "completed" and found.attempt == start.attempt:
            return  # An earlier try did go through.
        # The server crashed and lost the row that `begin` wrote.
        async with connection.transaction():
            await connection.execute(f"WITH {OWNER} {_BEGIN}", *_begin_values(owner, start))
            if await connection.fetchval(sql, *values) is None:
                raise LeaseLost

    async def fail(self, owner: Owner, start: Start, error: str, retry_in: float | None) -> None:
        """Records a failed attempt, and when to try again. Without a time the step has failed for good."""

        async def work(connection: Connection) -> None:
            for restored in (False, True):
                done = await connection.fetchval(
                    f"""
                    WITH {OWNER}
                    UPDATE holdfast.steps s
                    SET status = CASE WHEN $6::float8 IS NULL THEN 'failed' ELSE 'backoff' END,
                        error = $5, failures = failures + 1, finished_at = clock_timestamp(),
                        wake_at = clock_timestamp() + $6::float8 * interval '1 second'
                    FROM owner WHERE s.run_id = owner.id AND s.path = $3 AND s.attempt = $4 AND s.status = 'running'
                    RETURNING 1
                    """,
                    owner.run_id,
                    owner.fence,
                    list(start.path),
                    start.attempt,
                    error,
                    retry_in,
                )
                if done is not None or restored:
                    return
                found = await self._find(connection, owner, start.path)
                if found is not None and found.attempt == start.attempt:
                    return
                await connection.execute(f"WITH {OWNER} {_BEGIN}", *_begin_values(owner, start))

        await self._run(owner, work)

    # Everything that is not a step of the user

    async def mark(self, owner: Owner, path: Path, kind: Literal["now", "patch"], name: str) -> StepRecord:
        """Records something that is known at once."""
        return await self._insert(owner, path, kind, name, "completed", None, None)

    async def open_wait(
        self, owner: Owner, path: Path, kind: Literal["sleep", "signal", "approval"], name: str, input: str,
        seconds: float | None,
    ) -> StepRecord:  # fmt: skip
        return await self._insert(owner, path, kind, name, "waiting", input, seconds)

    async def _insert(
        self, owner: Owner, path: Path, kind: str, name: str, status: str, input: str | None, seconds: float | None
    ) -> StepRecord:
        async def work(connection: Connection) -> StepRecord:
            row = await connection.fetchrow(
                f"""
                WITH {OWNER}
                INSERT INTO holdfast.steps
                    (run_id, path, kind, name, status, input, output, worker, fence, wake_at, finished_at)
                SELECT $1, $3, $4, $5, $6, $7, CASE WHEN $4 = 'now' THEN to_json(clock_timestamp()) END, $8, $2,
                    clock_timestamp() + $9::float8 * interval '1 second',
                    CASE WHEN $6 = 'completed' THEN clock_timestamp() END
                FROM owner ON CONFLICT (run_id, path) DO NOTHING RETURNING {STEP_COLUMNS}
                """,
                owner.run_id,
                owner.fence,
                list(path),
                kind,
                name,
                status,
                input,
                owner.worker,
                seconds,
            )
            return read_step(row) if row is not None else await self._look(connection, owner, path)

        return await self._run(owner, work)

    async def end_wait(self, owner: Owner, path: Path, output: str) -> None:
        async def work(connection: Connection) -> None:
            done = await connection.fetchval(
                f"""
                WITH {OWNER}
                UPDATE holdfast.steps s
                SET status = 'completed', output = $4, worker = $5, fence = $2, finished_at = clock_timestamp()
                FROM owner WHERE s.run_id = owner.id AND s.path = $3 AND s.status = 'waiting' RETURNING 1
                """,
                owner.run_id,
                owner.fence,
                list(path),
                output,
                owner.worker,
            )
            if done is None:
                await self._look(connection, owner, path)

        await self._run(owner, work)

    async def take_signal(self, owner: Owner, path: Path, name: str) -> tuple[str | None, int]:
        """Completes a wait with the oldest signal of that name, if there is one.

        Also returns the count of events the run had received before the search. See `park`.
        """

        async def work(connection: Connection) -> tuple[str | None, int]:
            async with connection.transaction():
                inbox = await self._hold(connection, owner)
                # This has to be a statement of its own. In one statement, the lock could wait for a sender and then
                # return the new count, while the search still looks at the state before that sender.
                step = await connection.fetchrow(
                    "SELECT status, output FROM holdfast.steps WHERE run_id = $1 AND path = $2",
                    owner.run_id,
                    list(path),
                )
                if step is not None and step["status"] == "completed":
                    return step["output"], inbox
                output = await connection.fetchval(
                    """
                    WITH next AS (
                        SELECT id, payload FROM holdfast.signals WHERE run_id = $1 AND name = $3 AND taken_by IS NULL
                        ORDER BY seq LIMIT 1 FOR UPDATE
                    ), taken AS (
                        UPDATE holdfast.signals s SET taken_by = $2 FROM next WHERE s.id = next.id
                    )
                    UPDATE holdfast.steps s
                    SET status = 'completed', output = json_build_object('value', next.payload),
                        worker = $4, fence = $5, finished_at = clock_timestamp()
                    FROM next WHERE s.run_id = $1 AND s.path = $2 RETURNING s.output
                    """,
                    owner.run_id,
                    list(path),
                    name,
                    owner.worker,
                    owner.fence,
                )
                return output, inbox

        return await self._run(owner, work)

    async def start_child(
        self, owner: Owner, path: Path, child: UUID, name: str, version: int, queue: str, input: str, priority: int
    ) -> StepRecord:
        async def work(connection: Connection) -> StepRecord:
            async with connection.transaction():
                await self._hold(connection, owner)
                # Cancelling marks the parent first and then looks for children. So it either finds this child, or
                # its mark is found here.
                if await connection.fetchval("SELECT cancel_requested FROM holdfast.runs WHERE id = $1", owner.run_id):
                    raise CancelRequested
                await connection.execute(
                    """
                    INSERT INTO holdfast.runs
                        (id, workflow, version, queue, priority, status, input, available_at, parent_id, parent_path)
                    VALUES ($1, $2, $3, $4, $5, 'queued', $6, now(), $7, $8) ON CONFLICT DO NOTHING
                    """,
                    child,
                    name,
                    version,
                    queue,
                    priority,
                    input,
                    owner.run_id,
                    list(path),
                )
                await connection.execute(
                    """
                    INSERT INTO holdfast.steps (run_id, path, kind, name, status, input, worker, fence, child_id)
                    VALUES ($1, $2, 'child', $3, 'waiting', $4, $5, $6, $7) ON CONFLICT DO NOTHING
                    """,
                    owner.run_id,
                    list(path),
                    name,
                    input,
                    owner.worker,
                    owner.fence,
                    child,
                )
                await connection.execute("SELECT pg_notify($1, $2)", CHANNEL, f"queue:{queue}")
                return await self._look(connection, owner, path)

        return await self._run(owner, work)

    async def take_child(self, owner: Owner, path: Path, child: UUID) -> tuple[StepRecord | None, int]:
        """Completes a wait for a child run if that has ended. Returns the count of events like `take_signal`."""

        async def work(connection: Connection) -> tuple[StepRecord | None, int]:
            async with connection.transaction():
                inbox = await self._hold(connection, owner)
                run = await connection.fetchrow(
                    "SELECT status, output, error, finished_at FROM holdfast.runs WHERE id = $1", child
                )
                if run is not None and run["finished_at"] is None:
                    return None, inbox
                if run is None:
                    status, output, error = "failed", None, _error("NotFound", "the child run was deleted")
                elif run["status"] == "cancelled":
                    status, output, error = "failed", None, _error("RunCancelled", "the child run was cancelled")
                else:
                    status, output, error = run["status"], run["output"], run["error"]
                await connection.execute(
                    """
                    UPDATE holdfast.steps
                    SET status = $3, output = $4, error = $5, worker = $6, fence = $7, finished_at = clock_timestamp()
                    WHERE run_id = $1 AND path = $2 AND status = 'waiting'
                    """,
                    owner.run_id,
                    list(path),
                    status,
                    output,
                    error,
                    owner.worker,
                    owner.fence,
                )
                return await self._look(connection, owner, path), inbox

        return await self._run(owner, work)

    # The end of a tenure

    async def park(self, owner: Owner, wake_in: float | None, inbox: int | None) -> Literal["parked", "news", "cancel"]:
        """Lets go of a run that has nothing to do until a time or an event.

        `inbox` is the count of events that all checks of the workflow's waits have taken into account. Whoever
        sends an event raises the count in the row of the run. So either the event came first, and this finds
        another count and does nothing, or this comes first, and the sender finds a waiting run and queues it.
        """

        async def work(connection: Connection) -> Literal["parked", "news", "cancel"]:
            parked = await connection.fetchval(
                """
                WITH parked AS (
                    UPDATE holdfast.runs
                    SET status = 'waiting', worker = NULL,
                        available_at = clock_timestamp() + $3::float8 * interval '1 second'
                    WHERE id = $1 AND fence = $2 AND status = 'running' AND NOT cancel_requested
                        AND ($4::bigint IS NULL OR inbox = $4)
                    RETURNING id
                )
                UPDATE holdfast.tenures t SET ended = 'parked', ended_at = clock_timestamp()
                FROM parked WHERE t.run_id = parked.id AND t.fence = $2 RETURNING 1
                """,
                owner.run_id,
                owner.fence,
                wake_in,
                inbox,
            )
            if parked is not None:
                return "parked"
            run = await connection.fetchrow(
                "SELECT fence, status, cancel_requested FROM holdfast.runs WHERE id = $1", owner.run_id
            )
            if run is not None and run["fence"] == owner.fence:
                if run["status"] == "running":
                    return "cancel" if run["cancel_requested"] else "news"
                if run["status"] in ("waiting", "queued"):
                    return "parked"  # An earlier try did go through.
            raise LeaseLost

        return await self._run(owner, work)

    async def finish(self, owner: Owner, status: Outcome, output: str | None, error: str | None) -> None:
        async def work(connection: Connection) -> None:
            done = await connection.fetchval(
                """
                WITH done AS (
                    UPDATE holdfast.runs
                    SET status = $3, output = $4, error = $5, worker = NULL, finished_at = clock_timestamp()
                    WHERE id = $1 AND fence = $2 AND status = 'running' RETURNING id, parent_id
                ), tenure AS (
                    UPDATE holdfast.tenures t SET ended = $3, ended_at = clock_timestamp()
                    FROM done WHERE t.run_id = done.id AND t.fence = $2
                ), open_steps AS (
                    UPDATE holdfast.steps s SET status = 'interrupted'
                    FROM done WHERE s.run_id = done.id AND s.status IN ('running', 'waiting') AND $3 <> 'completed'
                ), parent AS (
                    UPDATE holdfast.runs r
                    SET inbox = r.inbox + 1, status = CASE r.status WHEN 'waiting' THEN 'queued' ELSE r.status END,
                        available_at = CASE r.status WHEN 'waiting' THEN clock_timestamp() ELSE r.available_at END
                    FROM done WHERE r.id = done.parent_id AND r.finished_at IS NULL RETURNING r.id, r.queue
                )
                SELECT 1, pg_notify($6, 'run:' || done.id),
                    (SELECT pg_notify($6, 'run:' || parent.id) FROM parent),
                    (SELECT pg_notify($6, 'queue:' || parent.queue) FROM parent)
                FROM done
                """,
                owner.run_id,
                owner.fence,
                status,
                output,
                error,
                CHANNEL,
            )
            if done is None:
                await self._confirm(connection, owner, (status,))

        await self._run(owner, work)

    async def abandon(self, owner: Owner, error: str, max_losses: int) -> None:
        """Gives a run back after an unexpected error, or fails it if that keeps happening."""

        async def count(connection: Connection) -> int:
            return int(
                await connection.fetchval(f"SELECT {LOSSES} FROM holdfast.runs r WHERE r.id = $1", owner.run_id) or 0
            )

        if await self._run(owner, count) >= max_losses:
            await self.finish(owner, "failed", None, error)
        else:
            await self.release(owner, "lost")

    async def release(self, owner: Owner, ended: Literal["released", "lost"] = "released") -> None:
        """Gives a run back unfinished, so that another worker can go on at once."""

        async def work(connection: Connection) -> None:
            done = await connection.fetchval(
                """
                WITH released AS (
                    UPDATE holdfast.runs SET status = 'queued', worker = NULL, available_at = clock_timestamp()
                    WHERE id = $1 AND fence = $2 AND status = 'running' RETURNING id, queue
                ), tenure AS (
                    UPDATE holdfast.tenures t SET ended = $4, ended_at = clock_timestamp()
                    FROM released WHERE t.run_id = released.id AND t.fence = $2
                )
                SELECT 1, pg_notify($3, 'queue:' || queue) FROM released
                """,
                owner.run_id,
                owner.fence,
                CHANNEL,
                ended,
            )
            if done is None:
                await self._confirm(connection, owner, ("queued",))

        await self._run(owner, work)

    # When a write matched nothing

    async def _hold(self, connection: Connection, owner: Owner) -> int:
        """Locks the run against being taken until the end of the transaction, and returns its count of events."""
        inbox = await connection.fetchval(f"WITH {OWNER} SELECT inbox FROM owner", owner.run_id, owner.fence)
        if inbox is None:
            raise LeaseLost
        return int(inbox)

    async def _find(self, connection: Connection, owner: Owner, path: Path) -> StepRecord | None:
        await self._hold(connection, owner)
        row = await connection.fetchrow(
            f"SELECT {STEP_COLUMNS} FROM holdfast.steps WHERE run_id = $1 AND path = $2", owner.run_id, list(path)
        )
        return None if row is None else read_step(row)

    async def _look(self, connection: Connection, owner: Owner, path: Path) -> StepRecord:
        found = await self._find(connection, owner, path)
        if found is None:
            raise RuntimeError(f"step {path} of run {owner.run_id} has disappeared")
        return found

    async def _confirm(self, connection: Connection, owner: Owner, statuses: tuple[str, ...]) -> None:
        """Accepts that nothing changed if an earlier try of the same write is the reason."""
        run = await connection.fetchrow("SELECT fence, status FROM holdfast.runs WHERE id = $1", owner.run_id)
        if run is None or run["fence"] != owner.fence or run["status"] not in statuses:
            raise LeaseLost


_BEGIN = f"""
    INSERT INTO holdfast.steps AS s (run_id, path, kind, name, status, input, attempt, worker, fence)
    SELECT $1, $3, $4, $5, 'running', $6, $7, $8, $2 FROM owner
    ON CONFLICT (run_id, path) DO UPDATE
    SET status = 'running', input = excluded.input, attempt = excluded.attempt, worker = excluded.worker,
        fence = excluded.fence, wake_at = NULL, error = NULL, started_at = clock_timestamp(), finished_at = NULL,
        past = s.past || jsonb_build_object(
            'attempt', s.attempt, 'worker', s.worker, 'started_at', s.started_at, 'finished_at', s.finished_at,
            'outcome', CASE s.status WHEN 'backoff' THEN 'failed' ELSE 'interrupted' END, 'error', s.error)
    WHERE s.status NOT IN ('completed', 'failed') AND s.attempt < excluded.attempt
    RETURNING {STEP_COLUMNS}
"""


def _begin_values(owner: Owner, start: Start) -> tuple[object, ...]:
    return (
        owner.run_id,
        owner.fence,
        list(start.path),
        start.kind,
        start.name,
        start.input,
        start.attempt,
        owner.worker,
    )


def _error(type_name: str, message: str) -> str:
    return json.dumps({"type": type_name, "message": message})
