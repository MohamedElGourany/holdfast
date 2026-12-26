"""How workers register, stay alive and share out the runs."""

import json
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from datetime import datetime
from typing import TypeVar
from uuid import UUID

import asyncpg

from .app import Queue, Schedule, Workflow
from .cron import Cron
from .database import CHANNEL, Connection, Database
from .store import Owner

T = TypeVar("T")


@dataclass(frozen=True)
class Claimed:
    owner: Owner
    workflow: str
    version: int
    input: str
    cancel_requested: bool
    retries: int


class WorkerQueue:
    """The view one worker has of the shared tables.

    `run` retries a statement whose answer got lost. Where that matters for a method, its comment says why it is safe.
    """

    def __init__(self, database: Database, worker: UUID) -> None:
        self.worker = worker
        self._database = database

    async def _run(self, work: Callable[[Connection], Awaitable[T]]) -> T:
        return await self._database.run(work, patience=None)

    # The lease

    async def register(self, name: str, queues: Iterable[str], slots: int, lease: float) -> None:
        async def work(connection: Connection) -> None:
            await connection.execute(
                """
                INSERT INTO holdfast.workers (id, name, queues, slots, expires_at)
                VALUES ($1, $2, $3, $4, now() + $5::float8 * interval '1 second') ON CONFLICT DO NOTHING
                """,
                self.worker,
                name,
                list(queues),
                slots,
                lease,
            )

        await self._run(work)

    async def extend_lease(self, connection: Connection, lease: float) -> bool:
        """Says no if the lease has run out, even if nobody has noticed so far.

        The clock is the one of the database, so clocks of machines do not have to agree.
        """
        extended = await connection.fetchval(
            """
            UPDATE holdfast.workers SET seen_at = now(), expires_at = now() + $2::float8 * interval '1 second'
            WHERE id = $1 AND ended_at IS NULL AND expires_at > now() RETURNING 1
            """,
            self.worker,
            lease,
        )
        return extended is not None

    async def leave(self) -> None:
        async def work(connection: Connection) -> None:
            await connection.execute(
                "UPDATE holdfast.workers SET ended = 'stopped', ended_at = now() WHERE id = $1 AND ended_at IS NULL",
                self.worker,
            )

        await self._database.run(work, patience=5)

    # Taking runs

    async def claim(self, queue: str, workflows: Iterable[tuple[str, int]], slots: int, limited: bool) -> list[Claimed]:
        """Takes up to `slots` runs, the most urgent first.

        If the answer to this gets lost, runs may be marked as held by this worker without the worker knowing.
        That is what `drop_strays` is for, and why this is not repeated here.
        """
        names, versions = zip(*workflows, strict=True)
        async with self._database.connection() as connection:
            if not limited:
                return await self._take(connection, queue, names, versions, slots)
            async with connection.transaction():
                return await self._take_within_limits(connection, queue, names, versions, slots)

    async def _take_within_limits(
        self, connection: Connection, queue: str, names: tuple[str, ...], versions: tuple[int, ...], slots: int
    ) -> list[Claimed]:
        # Whoever holds this lock is the only one who can start runs of the queue, so what is counted below cannot
        # grow in the meantime. It may shrink, which only means that a slot is used a moment later. The counting has
        # to happen in later statements, because each statement sees the state of the moment it began.
        limits = await connection.fetchrow("SELECT * FROM holdfast.queues WHERE name = $1 FOR UPDATE", queue)
        if limits is None:
            return await self._take(connection, queue, names, versions, slots)
        if limits["max_running"] is not None:
            running = await connection.fetchval(
                "SELECT count(*) FROM holdfast.runs WHERE queue = $1 AND status = 'running'", queue
            )
            slots = min(slots, limits["max_running"] - running)
        fresh = None
        if limits["rate_count"] is not None:
            started = await connection.fetchval(
                """
                SELECT count(*) FROM holdfast.runs
                WHERE queue = $1 AND started_at > clock_timestamp() - $2::float8 * interval '1 second'
                """,
                queue,
                limits["rate_seconds"],
            )
            fresh = max(0, limits["rate_count"] - started)
        per_key = limits["max_running_per_key"]
        taken: list[Claimed] = []
        while len(taken) < slots:
            # One at a time, because each one taken can fill up its key or use up the rate.
            one = await self._take(connection, queue, names, versions, 1, per_key, only_started=fresh == 0)
            if not one:
                break
            taken += one
            if fresh and one[0].owner.fence == 1:
                fresh -= 1
        return taken

    async def _take(
        self,
        connection: Connection,
        queue: str,
        names: tuple[str, ...],
        versions: tuple[int, ...],
        slots: int,
        per_key: int | None = None,
        only_started: bool = False,
    ) -> list[Claimed]:
        if slots < 1:
            return []
        limits = ""
        if per_key is not None:
            limits += f"""AND (r.concurrency_key IS NULL OR r.concurrency_key NOT IN (
                SELECT concurrency_key FROM holdfast.runs
                WHERE queue = $2 AND status = 'running' AND concurrency_key IS NOT NULL
                GROUP BY 1 HAVING count(*) >= {int(per_key)}))"""
        if only_started:
            limits += "AND r.started_at IS NOT NULL"
        # `me` keeps the row of this worker from being marked as lost until the commit. Without it, a worker that was
        # just declared dead could still take a run, and nobody would look for it there.
        rows = await connection.fetch(
            f"""
            WITH me AS (
                SELECT id FROM holdfast.workers WHERE id = $1 AND ended_at IS NULL AND expires_at > now() FOR SHARE
            ), picked AS (
                SELECT r.id FROM holdfast.runs r, me
                WHERE r.status = 'queued' AND r.queue = $2
                    AND (r.workflow, r.version) IN (SELECT * FROM unnest($3::text[], $4::int[])) {limits}
                ORDER BY r.priority DESC, r.available_at, r.id LIMIT $5 FOR UPDATE OF r SKIP LOCKED
            ), taken AS (
                UPDATE holdfast.runs r
                SET status = 'running', worker = $1, fence = r.fence + 1,
                    started_at = coalesce(r.started_at, clock_timestamp())
                FROM picked WHERE r.id = picked.id
                RETURNING r.id, r.fence, r.workflow, r.version, r.input, r.cancel_requested, r.retries
            ), tenure AS (
                INSERT INTO holdfast.tenures (run_id, fence, worker) SELECT id, fence, $1 FROM taken
            )
            SELECT * FROM taken
            """,
            self.worker,
            queue,
            list(names),
            list(versions),
            slots,
        )
        return [
            Claimed(
                Owner(row["id"], row["fence"], self.worker),
                row["workflow"],
                row["version"],
                row["input"],
                row["cancel_requested"],
                row["retries"],
            )
            for row in rows
        ]

    async def drop_strays(self, known: Iterable[UUID]) -> int:
        """Gives back runs that this worker holds according to the table but does not know about."""

        async def work(connection: Connection) -> int:
            return await _requeue(
                connection,
                "r.worker = $1 AND r.id <> ALL($2::uuid[])",
                [self.worker, list(known)],
                "released",
            )

        return await self._run(work)

    # Looking after all workers. Every worker does this, and it does no harm if several do it at once.

    async def reap(self, max_losses: int) -> tuple[int, int]:
        """Queues the runs of workers whose lease has run out, or fails those that keep killing their worker."""

        async def work(connection: Connection) -> tuple[int, int]:
            await connection.execute(
                """
                UPDATE holdfast.workers SET ended = 'lost', ended_at = now() WHERE id IN (
                    SELECT id FROM holdfast.workers WHERE ended_at IS NULL AND expires_at <= now()
                    FOR UPDATE SKIP LOCKED
                )
                """
            )
            # Found through the worker and not through what was just marked, so that nothing is forgotten if this
            # stops halfway or a run is locked right now.
            orphaned = "r.worker IN (SELECT id FROM holdfast.workers WHERE ended_at IS NOT NULL)"
            hopeless = f"{orphaned} AND {_LOSSES} >= $1"
            failed = await connection.fetch(
                f"""
                WITH dead AS (
                    SELECT r.id FROM holdfast.runs r WHERE r.status = 'running' AND {hopeless}
                    LIMIT 100 FOR UPDATE OF r SKIP LOCKED
                ), done AS (
                    UPDATE holdfast.runs r
                    SET status = 'failed', worker = NULL, finished_at = clock_timestamp(), error = $2
                    FROM dead WHERE r.id = dead.id RETURNING r.id, r.fence, r.parent_id
                ), tenure AS (
                    UPDATE holdfast.tenures t SET ended = 'lost', ended_at = clock_timestamp()
                    FROM done WHERE t.run_id = done.id AND t.fence = done.fence
                ), open_steps AS (
                    UPDATE holdfast.steps s SET status = 'interrupted'
                    FROM done WHERE s.run_id = done.id AND s.status IN ('running', 'waiting')
                ), parent AS (
                    UPDATE holdfast.runs r
                    SET inbox = r.inbox + 1, status = CASE r.status WHEN 'waiting' THEN 'queued' ELSE r.status END
                    FROM done WHERE r.id = done.parent_id AND r.finished_at IS NULL RETURNING r.id
                )
                SELECT pg_notify($3, 'run:' || id) FROM (SELECT id FROM done UNION ALL SELECT id FROM parent) told
                """,
                max_losses,
                json.dumps(
                    {
                        "type": "WorkerLost",
                        "message": f"{max_losses} workers in a row died while they held this run, without finishing "
                        "a step. It probably takes them down.",
                    }
                ),
                CHANNEL,
            )
            return await _requeue(connection, orphaned, [], "lost"), len(failed)

        return await self._run(work)

    async def fire_timers(self) -> float | None:
        """Queues runs whose time has come. Returns the seconds until the next one."""

        async def work(connection: Connection) -> float | None:
            await connection.execute(
                """
                WITH due AS (
                    SELECT id FROM holdfast.runs WHERE status = 'waiting' AND available_at <= now()
                    ORDER BY available_at LIMIT 1000 FOR UPDATE SKIP LOCKED
                ), woken AS (
                    UPDATE holdfast.runs r SET status = 'queued' FROM due WHERE r.id = due.id RETURNING r.queue
                )
                SELECT pg_notify($1, 'queue:' || queue) FROM (SELECT DISTINCT queue FROM woken) queues
                """,
                CHANNEL,
            )
            seconds = await connection.fetchval(
                """
                SELECT extract(epoch FROM min(available_at) - clock_timestamp())::float8 FROM holdfast.runs
                WHERE status = 'waiting' AND available_at IS NOT NULL
                """
            )
            return None if seconds is None else max(0.0, float(seconds))

        return await self._run(work)

    async def cancelled(self) -> list[UUID]:
        """Runs held by this worker that somebody wants to stop."""

        async def work(connection: Connection) -> list[UUID]:
            rows = await connection.fetch(
                "SELECT id FROM holdfast.runs WHERE worker = $1 AND status = 'running' AND cancel_requested",
                self.worker,
            )
            return [row["id"] for row in rows]

        return await self._run(work)

    # Queues and schedules

    async def publish(self, queues: Iterable[Queue], schedules: Iterable[Schedule]) -> None:
        """Writes down the limits and schedules that the program declares."""

        async def work(connection: Connection) -> None:
            async with connection.transaction():
                for queue in sorted(queues, key=lambda q: q.name):
                    await connection.execute(
                        """
                        INSERT INTO holdfast.queues VALUES ($1, $2, $3, $4, $5) ON CONFLICT (name) DO UPDATE
                        SET max_running = excluded.max_running, max_running_per_key = excluded.max_running_per_key,
                            rate_count = excluded.rate_count, rate_seconds = excluded.rate_seconds
                        """,
                        queue.name,
                        queue.max_running,
                        queue.max_running_per_key,
                        queue.rate.count if queue.rate else None,
                        queue.rate.seconds if queue.rate else None,
                    )
                now = await connection.fetchval("SELECT now()")
                for schedule in sorted(schedules, key=lambda s: s.name):
                    workflow: Workflow[..., object] = schedule.call.workflow
                    # The next time stays as it is unless the expression changed. Otherwise a restart at the wrong
                    # moment would skip a run.
                    await connection.execute(
                        """
                        INSERT INTO holdfast.schedules AS s
                            (name, workflow, version, queue, input, cron, timezone, next_at)
                        VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (name) DO UPDATE
                        SET workflow = excluded.workflow, version = excluded.version, queue = excluded.queue,
                            input = excluded.input, cron = excluded.cron, timezone = excluded.timezone,
                            next_at = CASE WHEN (s.cron, s.timezone) = (excluded.cron, excluded.timezone)
                                THEN s.next_at ELSE excluded.next_at END
                        """,
                        schedule.name,
                        workflow.name,
                        workflow.version,
                        workflow.queue,
                        schedule.call.input,
                        schedule.cron.expression,
                        schedule.cron.timezone,
                        schedule.cron.next(now),
                    )

        await self._run(work)

    async def run_schedules(self) -> list[str]:
        """Starts what is due. After a pause, a schedule runs once and not once for each time it missed."""

        async def work(connection: Connection) -> list[str]:
            async with connection.transaction():
                due = await connection.fetch(
                    "SELECT *, clock_timestamp() AS now FROM holdfast.schedules WHERE next_at <= now() "
                    "ORDER BY name FOR UPDATE SKIP LOCKED"
                )
                for row in due:
                    await self._start_scheduled(connection, row)
                return [row["name"] for row in due]

        return await self._run(work)

    async def _start_scheduled(self, connection: Connection, row: asyncpg.Record) -> None:
        at: datetime = row["next_at"]
        # The row lock already makes sure of one run for each time. The key says so once more, and shows which time
        # a run belongs to.
        run = await connection.fetchval(
            """
            INSERT INTO holdfast.runs (id, workflow, version, queue, key, status, input, available_at)
            VALUES (gen_random_uuid(), $1, $2, $3, $4, 'queued', $5, now()) ON CONFLICT DO NOTHING RETURNING id
            """,
            row["workflow"],
            row["version"],
            row["queue"],
            f"schedule:{row['name']}:{at.isoformat()}",
            row["input"],
        )
        await connection.execute(
            "UPDATE holdfast.schedules SET next_at = $2, last_at = $3, last_run = coalesce($4, last_run) "
            "WHERE name = $1",
            row["name"],
            Cron(row["cron"], row["timezone"]).next(row["now"]),
            at,
            run,
        )
        await connection.execute("SELECT pg_notify($1, $2)", CHANNEL, f"queue:{row['queue']}")

    async def limited_queues(self) -> set[str]:
        async def work(connection: Connection) -> set[str]:
            rows = await connection.fetch(
                "SELECT name FROM holdfast.queues "
                "WHERE coalesce(max_running, max_running_per_key, rate_count) IS NOT NULL"
            )
            return {row["name"] for row in rows}

        return await self._run(work)


_LOSSES = """(
    SELECT count(*) FROM holdfast.tenures t
    WHERE t.run_id = r.id AND (t.ended = 'lost' OR t.ended IS NULL) AND t.started_at > coalesce(
        (SELECT max(s.finished_at) FROM holdfast.steps s WHERE s.run_id = r.id AND s.status = 'completed'),
        '-infinity'
    )
)"""


async def _requeue(connection: Connection, condition: str, values: list[object], ended: str) -> int:
    count = len(values)
    queues = await connection.fetch(
        f"""
        WITH held AS (
            SELECT r.id FROM holdfast.runs r WHERE r.status = 'running' AND {condition}
            LIMIT 1000 FOR UPDATE OF r SKIP LOCKED
        ), freed AS (
            UPDATE holdfast.runs r SET status = 'queued', worker = NULL, available_at = clock_timestamp()
            FROM held WHERE r.id = held.id RETURNING r.id, r.fence, r.queue
        ), tenure AS (
            UPDATE holdfast.tenures t SET ended = ${count + 1}, ended_at = clock_timestamp()
            FROM freed WHERE t.run_id = freed.id AND t.fence = freed.fence
        )
        SELECT queue, pg_notify(${count + 2}, 'queue:' || queue) FROM freed
        """,
        *values,
        ended,
        CHANNEL,
    )
    return len(queues)
