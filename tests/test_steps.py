import asyncio
import json
import threading
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import pytest

from holdfast import (
    NEVER,
    Connection,
    Context,
    Permanent,
    Retry,
    RetryAfter,
    RunFailed,
    StepError,
    current_step,
    step,
)
from holdfast.store import Store

from .conftest import Rig

QUICK = Retry(attempts=3, first=0.01)


@dataclass
class Order:
    id: str
    placed: datetime


async def test_steps_return_the_same_type_on_the_first_run_and_after_a_replay(rig: Rig) -> None:
    def load(order_id: str) -> Order:
        rig.log.append("load")
        return Order(order_id, datetime(2026, 1, 1))

    @rig.app.workflow
    async def flow(ctx: Context, order_id: str) -> Order:
        order = await ctx.step(load, order_id)
        rig.log.append(type(order).__name__)
        await ctx.sleep(1.1)  # Long enough to be parked and replayed.
        return order

    rig.work()
    run = await rig.holdfast.start(flow("A-1"))
    assert await run.result(10) == Order("A-1", datetime(2026, 1, 1))
    assert rig.log == ["load", "Order", "Order"]
    assert await rig.endings(run) == ["parked", "completed"]
    recorded = (await rig.steps(run))[0]
    assert (recorded["name"], json.loads(recorded["input"])) == ("load", {"order_id": "A-1"})


async def test_ordinary_functions_run_in_threads_and_know_their_step(rig: Rig) -> None:
    def where() -> list[Any]:
        info = current_step()
        return [threading.current_thread().name.split("_")[0], info.name, info.attempt, info.key]

    @rig.app.workflow
    async def flow(ctx: Context) -> list[Any]:
        return await ctx.step(where)

    rig.work()
    run = await rig.holdfast.start(flow())
    assert await run.result(10) == ["holdfast-step", "where", 1, f"{run.id}:1"]
    with pytest.raises(RuntimeError, match="not run as a step"):
        current_step()


async def test_a_failing_step_is_tried_again_and_keeps_its_key(rig: Rig) -> None:
    @step(retry=QUICK)
    async def shaky() -> str:
        rig.log.append((current_step().attempt, current_step().key))
        if len(rig.log) < 3:
            raise ValueError("not yet")
        return "done"

    @rig.app.workflow
    async def flow(ctx: Context) -> str:
        return await ctx.step(shaky)

    rig.work()
    run = await rig.holdfast.start(flow())
    assert await run.result(10) == "done"
    assert [attempt for attempt, _ in rig.log] == [1, 2, 3]
    assert len({key for _, key in rig.log}) == 1
    past = json.loads((await rig.steps(run))[0]["past"])
    assert [(entry["outcome"], entry["error"]["message"]) for entry in past] == [("failed", "not yet")] * 2


@pytest.mark.parametrize(
    ("error", "attempts"), [(ValueError("no"), 3), (Permanent("no"), 1), (KeyError("no"), 1), (RetryAfter(0.01), 3)]
)
async def test_gives_up_when_the_policy_says_so(rig: Rig, error: Exception, attempts: int) -> None:
    @step(retry=Retry(attempts=3, first=0.01, unless=(KeyError,)))
    async def broken() -> None:
        rig.log.append(1)
        raise error

    @rig.app.workflow
    async def flow(ctx: Context) -> str:
        try:
            await ctx.step(broken)
        except StepError as failure:
            return failure.type_name
        return "?"

    rig.work()
    assert await (await rig.holdfast.start(flow())).result(10) == type(error).__name__
    assert len(rig.log) == attempts


async def test_a_long_pause_between_attempts_does_not_occupy_the_worker(rig: Rig) -> None:
    @step(retry=Retry(attempts=2, first=1.2, jitter=0))
    async def shaky() -> int:
        if current_step().attempt == 1:
            raise ValueError
        return current_step().attempt

    @rig.app.workflow
    async def flow(ctx: Context) -> int:
        return await ctx.step(shaky)

    rig.work()
    run = await rig.holdfast.start(flow())
    assert await run.result(10) == 2
    assert await rig.endings(run) == ["parked", "completed"]


async def test_a_step_that_takes_too_long_fails(rig: Rig) -> None:
    @step(retry=NEVER, timeout=0.05)
    async def slow() -> None:
        await asyncio.sleep(10)

    @step(retry=NEVER, timeout=0.05)
    def slow_thread() -> None:
        time.sleep(0.3)

    @rig.app.workflow
    async def flow(ctx: Context) -> list[str]:
        messages = []
        for function in (slow, slow_thread):
            with pytest.raises(StepError) as caught:
                await ctx.step(function)
            messages.append(caught.value.message)
        return messages

    rig.work()
    assert await (await rig.holdfast.start(flow())).result(10) == ["took longer than 0.05 seconds"] * 2


async def test_steps_cannot_take_the_worker_down(rig: Rig) -> None:
    @step(retry=NEVER)
    def leave() -> None:
        raise SystemExit(3)

    @step(retry=NEVER)
    def stop_iteration() -> None:
        next(iter([]))

    @step(retry=NEVER)
    async def cancel() -> None:
        raise asyncio.CancelledError

    @step(retry=NEVER)
    async def bad_text() -> None:
        raise ValueError("a\0b\ud800")

    @step(retry=NEVER)
    async def not_json() -> Any:
        return object()

    @rig.app.workflow
    async def flow(ctx: Context) -> list[str]:
        names = []
        for function in (leave, stop_iteration, cancel, bad_text, not_json):
            with pytest.raises(StepError) as caught:
                await ctx.step(function)
            names.append(caught.value.type_name)
        return names

    rig.work()
    assert await (await rig.holdfast.start(flow())).result(10) == [
        "SystemExit",
        "RuntimeError",
        "RuntimeError",
        "ValueError",
        "PayloadError",
    ]


@pytest.mark.parametrize("error", [SystemExit(3), asyncio.CancelledError()])
async def test_workflows_cannot_take_the_worker_down_either(rig: Rig, error: BaseException) -> None:
    @rig.app.workflow
    async def flow(ctx: Context) -> None:
        raise error

    @rig.app.workflow
    async def side_by_side(ctx: Context) -> None:
        await ctx.gather(branch(ctx), ctx.sleep(0))

    async def branch(ctx: Context) -> None:
        raise error

    rig.work()
    for call in (flow(), side_by_side()):
        with pytest.raises(RunFailed):
            await (await rig.holdfast.start(call)).result(10)


async def test_a_transaction_commits_its_changes_with_the_step_or_not_at_all(rig: Rig) -> None:
    await rig.sql("CREATE TABLE IF NOT EXISTS ledger (entry text)")
    await rig.sql("TRUNCATE ledger")

    @step(retry=QUICK)
    async def book(connection: Connection, entry: str) -> int:
        await connection.execute("INSERT INTO ledger VALUES ($1)", entry)
        if current_step().attempt < 3:
            raise ValueError("after the insert")
        return 7

    @rig.app.workflow
    async def flow(ctx: Context) -> int:
        return await ctx.transaction(book, "rent")

    rig.work()
    run = await rig.holdfast.start(flow())
    assert await run.result(10) == 7
    assert await rig.value("SELECT count(*) FROM ledger") == 1
    assert (await rig.steps(run))[0]["attempt"] == 3


async def test_a_transaction_that_ends_itself_is_an_error(rig: Rig) -> None:
    @step(retry=NEVER)
    async def sneaky(connection: Connection) -> None:
        await connection.execute("COMMIT")

    @rig.app.workflow
    async def flow(ctx: Context) -> None:
        await ctx.transaction(sneaky)

    rig.work()
    with pytest.raises(RunFailed, match="ended the transaction"):
        await (await rig.holdfast.start(flow())).result(10)


async def test_a_transaction_goes_on_when_its_connection_is_cut(rig: Rig) -> None:
    await rig.sql("CREATE TABLE IF NOT EXISTS ledger (entry text)")
    await rig.sql("TRUNCATE ledger")

    @step(retry=NEVER)  # Losing the connection is not a failure of the step.
    async def book(connection: Connection) -> int:
        await connection.execute("INSERT INTO ledger VALUES ('x')")
        rig.log.append(await connection.fetchval("SELECT pg_backend_pid()"))
        if len(rig.log) == 1:
            await rig.sql("SELECT pg_terminate_backend($1)", rig.log[0])
            await connection.execute("SELECT 1")
        return len(rig.log)

    @rig.app.workflow
    async def flow(ctx: Context) -> int:
        return await ctx.transaction(book)

    rig.work()
    assert await (await rig.holdfast.start(flow())).result(10) == 2
    assert await rig.value("SELECT count(*) FROM ledger") == 1


async def test_the_error_of_a_run_shows_the_code_of_the_user(rig: Rig) -> None:
    async def explode() -> None:
        raise LookupError("nobody home")

    @rig.app.workflow
    async def flow(ctx: Context) -> None:
        await ctx.step(step(retry=NEVER)(explode))

    rig.work()
    run = await rig.holdfast.start(flow())
    with pytest.raises(RunFailed, match="nobody home"):
        await run.result(10)
    error = json.loads((await rig.steps(run))[0]["error"])
    assert "in explode" in error["trace"]
    assert "holdfast/execution.py" not in error["trace"].replace("\\", "/")


async def test_trouble_with_the_database_is_not_blamed_on_the_step(rig: Rig, monkeypatch: pytest.MonkeyPatch) -> None:
    async def act() -> str:
        rig.log.append("act")
        return "done"

    @rig.app.workflow
    async def flow(ctx: Context) -> str:
        try:
            return await ctx.step(act)
        except Exception:
            return "the workflow saw it"

    complete, broken = Store.complete, [True] * 2

    async def sometimes(self: Store, *values: Any) -> None:
        if broken:
            broken.pop()
            raise KeyError("something nobody expected")
        await complete(self, *values)

    monkeypatch.setattr(Store, "complete", sometimes)
    rig.work()
    run = await rig.holdfast.start(flow())
    assert await run.result(10) == "done"
    assert await rig.endings(run) == ["lost", "lost", "completed"]
    assert (await rig.steps(run))[0]["failures"] == 0

    broken += [True] * 3
    rig.work(max_losses=3)
    await rig.rest()
    rig.work(max_losses=3)
    with pytest.raises(RunFailed, match="something nobody expected"):
        await (await rig.holdfast.start(flow())).result(10)
