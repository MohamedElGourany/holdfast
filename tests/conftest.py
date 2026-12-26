"""Every test gets an empty set of tables in a database that is made for the test session."""

import asyncio
import os
import uuid
from collections.abc import AsyncIterator, Iterator
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest

from holdfast import App, Holdfast, Run, Worker, points

SERVER = os.environ.get("HOLDFAST_TEST_DSN", "")


def dsn_of(database: str) -> str:
    return urlunsplit(urlsplit(SERVER)._replace(path=f"/{database}"))


async def _execute(sql: str) -> None:
    connection = await asyncpg.connect(SERVER)
    try:
        await connection.execute(sql)
    finally:
        await connection.close()


@pytest.fixture(scope="session")
def server() -> str:
    if not SERVER:
        pytest.fail("Set HOLDFAST_TEST_DSN to a PostgreSQL server on which the tests may create databases.")
    return SERVER


@pytest.fixture(scope="session")
def dsn(server: str) -> Iterator[str]:
    name = f"holdfast_test_{uuid.uuid4().hex[:12]}"

    async def prepare() -> None:
        await _execute(f"CREATE DATABASE {name}")
        async with Holdfast(dsn_of(name)) as holdfast:
            await holdfast.migrate()

    asyncio.run(prepare())
    yield dsn_of(name)
    asyncio.run(_execute(f"DROP DATABASE {name} WITH (FORCE)"))


class Rig:
    """A client, the workers a test starts, and direct access to the tables."""

    def __init__(self, holdfast: Holdfast) -> None:
        self.holdfast = holdfast
        self.app = App()
        self.log: list[Any] = []
        """For steps to leave a trace."""
        self._workers: list[tuple[Worker, asyncio.Task[None]]] = []

    def work(self, app: App | None = None, **options: Any) -> Worker:
        options = {"lease": 5.0, "poll": 0.1, **options}
        worker = Worker(self.holdfast, app or self.app, **options)
        self._workers.append((worker, asyncio.create_task(worker.run())))
        return worker

    async def rest(self) -> None:
        """Stops all workers in an orderly way."""
        for worker, _ in self._workers:
            worker.stop()
        for _, task in self._workers:
            await asyncio.wait_for(task, 30)
        self._workers.clear()

    async def sql(self, query: str, *values: Any) -> list[asyncpg.Record]:
        async with self.holdfast.database.connection() as connection:
            rows: list[asyncpg.Record] = await connection.fetch(query, *values)
            return rows

    async def value(self, query: str, *values: Any) -> Any:
        rows = await self.sql(query, *values)
        return rows[0][0] if rows else None

    async def expire_leases(self) -> None:
        """What happens when a worker is not heard of for too long."""
        await self.sql("UPDATE holdfast.workers SET expires_at = now() - interval '1 second' WHERE ended_at IS NULL")

    async def until(self, run: Run[Any], status: str) -> None:
        async with asyncio.timeout(10):
            while await run.status() != status:
                await asyncio.sleep(0.01)

    async def steps(self, run: Run[Any]) -> list[asyncpg.Record]:
        return await self.sql("SELECT * FROM holdfast.steps WHERE run_id = $1 ORDER BY path", run.id)

    async def endings(self, run: Run[Any]) -> list[str]:
        rows = await self.sql("SELECT ended FROM holdfast.tenures WHERE run_id = $1 ORDER BY fence", run.id)
        return [row["ended"] for row in rows]


@pytest.fixture
async def rig(dsn: str) -> AsyncIterator[Rig]:
    async with Holdfast(dsn) as holdfast:
        rig = Rig(holdfast)
        await rig.sql("TRUNCATE holdfast.runs, holdfast.workers, holdfast.queues, holdfast.schedules CASCADE")
        try:
            yield rig
        finally:
            points.hook = None
            await rig.rest()
