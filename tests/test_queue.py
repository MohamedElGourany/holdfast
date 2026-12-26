import asyncio
import time
from datetime import UTC, datetime, timedelta

import asyncpg
import pytest

from holdfast import App, Context, Holdfast, KeyConflict, NotFound, Rate, RunCancelled, Worker, WrongState

from .conftest import Rig


async def test_the_same_key_starts_one_run(rig: Rig) -> None:
    @rig.app.workflow
    async def flow(ctx: Context, n: int, extra: str = "x") -> int:
        rig.log.append(n)
        return n

    runs = await asyncio.gather(*(rig.holdfast.start(flow(5), key="k") for _ in range(20)))
    assert len({run.id for run in runs}) == 1
    rig.work()
    assert await runs[0].result(10) == 5
    assert (await rig.holdfast.start(flow(5, extra="x"), key="k")).id == runs[0].id
    assert rig.log == [5]
    with pytest.raises(KeyConflict):
        await rig.holdfast.start(flow(6), key="k")


async def test_a_run_can_be_part_of_the_callers_transaction(rig: Rig) -> None:
    @rig.app.workflow
    async def flow(ctx: Context) -> int:
        return 1

    rig.work()
    connection = await asyncpg.connect(rig.holdfast.database.dsn)
    try:
        transaction = connection.transaction()
        await transaction.start()
        undone = await rig.holdfast.start(flow(), connection=connection)
        await transaction.rollback()
        async with connection.transaction():
            kept = await rig.holdfast.start(flow(), connection=connection)
            await asyncio.sleep(0.2)
            with pytest.raises(NotFound):
                await kept.status()
    finally:
        await connection.close()
    assert await kept.result(10) == 1
    with pytest.raises(NotFound):
        await undone.status()


async def test_wrong_arguments_are_noticed_when_starting(rig: Rig) -> None:
    @rig.app.workflow
    async def flow(ctx: Context, n: int) -> None: ...

    with pytest.raises(TypeError):
        flow()  # type: ignore[call-arg]


async def test_urgent_runs_come_first(rig: Rig) -> None:
    @rig.app.workflow
    async def flow(ctx: Context, name: str) -> None:
        rig.log.append(name)

    runs = [
        await rig.holdfast.start(flow(name), priority=priority)
        for name, priority in (("a", 0), ("b", 0), ("low", -1), ("high", 5))
    ]
    rig.work(slots=1)
    for run in runs:
        await run.result(10)
    assert rig.log == ["high", "a", "b", "low"]


async def test_a_delayed_run_starts_later(rig: Rig) -> None:
    @rig.app.workflow
    async def flow(ctx: Context) -> None: ...

    rig.work()
    started = time.monotonic()
    run = await rig.holdfast.start(flow(), delay=timedelta(seconds=0.5))
    await run.result(10)
    assert 0.5 <= time.monotonic() - started < 2


async def test_limits_hold_for_all_workers_together(rig: Rig) -> None:
    running: dict[str, int] = {"all": 0, "a": 0, "b": 0}
    peak = dict(running)

    async def use(key: str) -> None:
        for name in ("all", key):
            running[name] += 1
            peak[name] = max(peak[name], running[name])
        await asyncio.sleep(0.02)
        for name in ("all", key):
            running[name] -= 1

    @rig.app.workflow(queue="narrow")
    async def flow(ctx: Context, key: str) -> None:
        await ctx.step(use, key)

    rig.app.queue("narrow", max_running=3, max_running_per_key=2)
    runs = [await rig.holdfast.start(flow(key), concurrency_key=key) for key in "aaaaaaaabbbb"]
    for _ in range(3):
        rig.work()
    for run in runs:
        await run.result(20)
    assert (peak["all"], peak["a"]) == (3, 2)
    assert peak["b"] <= 2


async def test_a_waiting_run_gives_its_place_back(rig: Rig) -> None:
    @rig.app.workflow(queue="narrow")
    async def flow(ctx: Context) -> None:
        await ctx.wait_for("go")

    rig.app.queue("narrow", max_running=1)
    rig.work()
    runs = [await rig.holdfast.start(flow()) for _ in range(3)]
    for run in runs:
        await rig.until(run, "waiting")
    for run in runs:
        await rig.holdfast.signal(run.id, "go")
        await run.result(10)


async def test_a_rate_limits_starts_and_not_runs_that_go_on(rig: Rig) -> None:
    @rig.app.workflow(queue="slow")
    async def flow(ctx: Context) -> None:
        rig.log.append(time.monotonic())
        await ctx.wait_for("go")

    rig.app.queue("slow", rate=Rate(2, 1.0))
    for _ in range(2):
        rig.work()
    runs = [await rig.holdfast.start(flow()) for _ in range(5)]
    for run in runs[:2]:
        await rig.until(run, "waiting")
    await rig.holdfast.signal(runs[0].id, "go")
    await runs[0].result(0.5)
    async with asyncio.timeout(10):
        while await rig.value("SELECT count(*) FROM holdfast.runs WHERE started_at IS NOT NULL") < 5:
            await asyncio.sleep(0.02)
    starts = [r[0].timestamp() for r in await rig.sql("SELECT started_at FROM holdfast.runs ORDER BY started_at")]
    assert all(later - earlier >= 1.0 for earlier, later in zip(starts, starts[2:], strict=False))


async def test_a_schedule_fires_once_with_several_workers(rig: Rig) -> None:
    @rig.app.workflow
    async def report(ctx: Context, name: str) -> str:
        return name

    rig.app.schedule("nightly", "0 3 * * *", report("all"), timezone="Europe/Zurich")
    for _ in range(4):
        rig.work()
    async with asyncio.timeout(10):
        while not await rig.value("SELECT count(*) FROM holdfast.schedules"):
            await asyncio.sleep(0.01)
    due = await rig.value("SELECT next_at FROM holdfast.schedules")
    assert due > datetime.now(UTC)
    await rig.sql("UPDATE holdfast.schedules SET next_at = now() - interval '3 days'")
    async with asyncio.timeout(10):
        while not await rig.value("SELECT count(*) FROM holdfast.runs WHERE status = 'completed'"):
            await asyncio.sleep(0.01)
    await asyncio.sleep(0.3)
    assert await rig.value("SELECT count(*) FROM holdfast.runs") == 1  # And not three.
    assert await rig.value("SELECT next_at FROM holdfast.schedules") == due


async def test_restarting_does_not_move_a_schedule(rig: Rig) -> None:
    @rig.app.workflow
    async def report(ctx: Context) -> None: ...

    rig.app.schedule("often", "* * * * *", report())
    rig.work()
    async with asyncio.timeout(10):
        while not await rig.value("SELECT count(*) FROM holdfast.schedules"):
            await asyncio.sleep(0.01)
    await rig.rest()
    past = datetime(2026, 1, 1, tzinfo=UTC)
    await rig.sql("UPDATE holdfast.schedules SET next_at = $1", past)
    rig.work()
    async with asyncio.timeout(10):  # What was due while no worker ran still happens.
        while await rig.value("SELECT last_at FROM holdfast.schedules") != past:
            await asyncio.sleep(0.01)


async def test_a_stopped_worker_lets_steps_finish_and_hands_the_run_over(rig: Rig) -> None:
    async def half_a_second(name: str) -> str:
        rig.log.append(name)
        await asyncio.sleep(0.5)
        return name

    @rig.app.workflow
    async def flow(ctx: Context) -> list[str]:
        return [await ctx.step(half_a_second, "a"), await ctx.step(half_a_second, "b")]

    rig.work()
    run = await rig.holdfast.start(flow())
    while not rig.log:
        await asyncio.sleep(0.01)
    await rig.rest()
    assert await run.status() == "queued"
    rig.work()
    assert await run.result(10) == ["a", "b"]
    assert rig.log == ["a", "b"]  # Neither of them was interrupted and repeated.
    assert await rig.endings(run) == ["released", "completed"]


async def test_works_without_notifications(rig: Rig, monkeypatch: pytest.MonkeyPatch) -> None:
    from holdfast import database

    monkeypatch.setattr(database, "CHANNEL", "some_other_channel")  # The listener hears nothing.

    @rig.app.workflow
    async def flow(ctx: Context) -> int:
        return await ctx.wait_for("go", int)

    rig.work()
    run = await rig.holdfast.start(flow())
    await rig.until(run, "waiting")
    await rig.holdfast.signal(run.id, "go", 3)
    assert await run.result(10) == 3


async def test_pruning_deletes_only_what_ended_long_ago(rig: Rig) -> None:
    @rig.app.workflow
    async def flow(ctx: Context) -> None: ...

    @rig.app.workflow
    async def waits(ctx: Context) -> None:
        await ctx.wait_for("never")

    rig.work()
    old, new, open_run = [await rig.holdfast.start(call) for call in (flow(), flow(), waits())]
    for run in (old, new):
        await run.result(10)
    await rig.sql("UPDATE holdfast.runs SET finished_at = now() - interval '9 days' WHERE id = $1", old.id)
    assert await rig.holdfast.prune(timedelta(days=7)) == 1
    with pytest.raises(NotFound):
        await old.status()
    assert await new.status() == "completed"
    await rig.holdfast.cancel(open_run.id)
    with pytest.raises(RunCancelled):
        await open_run.result(10)
    with pytest.raises(WrongState):
        await rig.holdfast.cancel(new.id)


def test_a_worker_needs_something_to_do() -> None:
    with pytest.raises(ValueError, match="no workflows"):
        Worker(Holdfast("postgresql://nowhere"), App())
