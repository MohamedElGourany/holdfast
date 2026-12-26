"""A worker process is killed at one exact moment, and another one finishes the run.

The table below is the one in DESIGN.md: what has happened at that moment, and what happens twice because of it.
"""

import asyncio
import os
import sys
import uuid
from collections.abc import Iterator

import asyncpg
import pytest

from crash.flows import BOOKINGS, LEDGER, WORLD, expected, order
from holdfast import Holdfast

from .conftest import _execute, dsn_of


@pytest.fixture(scope="module")
def databases(server: str) -> Iterator[tuple[str, str]]:
    names = [f"holdfast_test_{uuid.uuid4().hex[:12]}" for _ in range(2)]
    inside, outside = map(dsn_of, names)

    async def prepare() -> None:
        for name in names:
            await _execute(f"CREATE DATABASE {name}")
        async with Holdfast(inside) as holdfast:
            await holdfast.migrate()
        for dsn, tables in ((inside, LEDGER), (outside, WORLD)):
            connection = await asyncpg.connect(dsn)
            await connection.execute(tables)
            await connection.close()

    async def remove() -> None:
        for name in names:
            await _execute(f"DROP DATABASE {name} WITH (FORCE)")

    asyncio.run(prepare())
    yield inside, outside
    asyncio.run(remove())


async def start_worker(databases: tuple[str, str], *arguments: str) -> asyncio.subprocess.Process:
    inside, outside = databases
    return await asyncio.create_subprocess_exec(
        sys.executable, "-m", "crash.worker", inside, "--lease", "1", *arguments,
        env={**os.environ, "CRASH_WORLD": outside},
    )  # fmt: skip


@pytest.mark.parametrize(
    ("moment", "repeated"),
    [
        ("claimed:order", {}),
        ("begun:pay", {}),  # Before the effect: it is recorded that the step began, but it did nothing.
        ("effect:pay", {"4": 2}),  # After the effect: it happened, and nobody wrote that down.
        ("recorded:pay", {}),
        ("begun:book", {}),
        ("commit:book", {"2": 2}),  # Runs twice, but the first time is rolled back.
        ("committed:book", {}),
        ("waiting:never", {}),
        ("park:order", {}),
        ("parked:order", {}),
        ("signalled:go", {}),
        ("child:ship", {}),
        ("finish:ship", {}),
        ("finished:ship", {}),
        ("finish:order", {}),
        ("finished:order", {}),
    ],
)
async def test_what_a_crash_at_this_moment_repeats(
    databases: tuple[str, str], moment: str, repeated: dict[str, int]
) -> None:
    inside, outside = await asyncpg.connect(databases[0]), await asyncpg.connect(databases[1])
    second = None
    try:
        await inside.execute("TRUNCATE holdfast.runs, holdfast.workers, ledger, completions CASCADE")
        await outside.execute("TRUNCATE executions, payments, payment_calls")
        async with Holdfast(databases[0]) as holdfast:
            run = await holdfast.start(order(3))
            await holdfast.signal(run.id, "go", 3)
            first = await start_worker(databases, "--die-at", moment)
            assert await asyncio.wait_for(first.wait(), 30) == -9
            second = await start_worker(databases)
            assert await run.result(30) == expected(3)

        executions = await outside.fetch("SELECT step, count(*) FROM executions WHERE run_id = $1 GROUP BY 1", run.id)
        steps = await inside.fetch("SELECT path, failures FROM holdfast.steps WHERE run_id = $1", run.id)
        # `pay` also fails at random, which is a repetition for another reason.
        failures = {".".join(map(str, row["path"])): row["failures"] for row in steps}
        counts = {row["step"]: row["count"] - failures[row["step"]] for row in executions}
        assert {step: count for step, count in counts.items() if count != 1} == repeated
        assert await inside.fetchval("SELECT array_agg(entry ORDER BY entry) FROM ledger") == BOOKINGS
        assert await inside.fetch("SELECT path FROM completions GROUP BY run_id, path HAVING count(*) > 1") == []
        assert await outside.fetchval("SELECT count(*) FROM payments") == 1
        assert await outside.fetchval("SELECT count(*) FROM payment_calls") == (2 if moment == "effect:pay" else 1)
    finally:
        if second is not None:
            second.terminate()
            await second.wait()
        await inside.close()
        await outside.close()
