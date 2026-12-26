import asyncio
import json
import threading
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

import pytest

from holdfast import (
    NEVER,
    ChildError,
    Context,
    Decision,
    Holdfast,
    NotFound,
    RunCancelled,
    RunFailed,
    StepError,
    WaitTimeout,
    WrongState,
    points,
    step,
)

from .conftest import Rig


@dataclass
class Paid:
    cents: int


async def test_a_signal_wakes_a_parked_run(rig: Rig) -> None:
    @rig.app.workflow
    async def flow(ctx: Context) -> int:
        return (await ctx.wait_for("paid", Paid)).cents

    rig.work()
    run = await rig.holdfast.start(flow())
    await rig.until(run, "waiting")
    assert await rig.value("SELECT worker FROM holdfast.runs WHERE id = $1", run.id) is None
    await rig.holdfast.signal(run.id, "paid", Paid(5))
    assert await run.result(10) == 5


async def test_signals_sent_early_are_kept_in_order(rig: Rig) -> None:
    @rig.app.workflow
    async def flow(ctx: Context) -> list[int]:
        numbers = [await ctx.wait_for("number", int) for _ in range(3)]
        return [*numbers, await ctx.wait_for("other", int)]

    run = await rig.holdfast.start(flow())  # There is no worker yet.
    await rig.holdfast.signal(run.id, "other", 9)
    for number in (1, 2, 3):
        await rig.holdfast.signal(run.id, "number", number)
    rig.work()
    assert await run.result(10) == [1, 2, 3, 9]


def tell(rig: Rig, run: Any, name: str) -> None:
    """Sends a signal and returns when it is committed, from code that cannot wait."""

    async def send() -> None:
        async with Holdfast(rig.holdfast.database.dsn) as other:
            await other.signal(run.id, name, 1)

    thread = threading.Thread(target=lambda: asyncio.run(send()))
    thread.start()
    thread.join()


@pytest.fixture
def deaf(monkeypatch: pytest.MonkeyPatch) -> None:
    """Nobody hears notifications, so that a run which parks at the wrong moment stays there."""
    monkeypatch.setattr("holdfast.worker.Worker._hear", lambda *_: None)


async def test_a_signal_between_the_last_look_and_parking_is_not_lost(rig: Rig, deaf: None) -> None:
    @rig.app.workflow
    async def flow(ctx: Context) -> int:
        return await ctx.wait_for("go", int)

    def interfere(point: str, _name: str) -> None:
        if point == "park":
            points.hook = None
            tell(rig, run, "go")

    points.hook = interfere
    run = await rig.holdfast.start(flow())
    rig.work(poll=60)
    assert await run.result(5) == 1
    assert await rig.endings(run) == ["completed"]


async def test_a_wait_that_looked_too_early_is_not_forgotten_when_another_one_looks_later(rig: Rig, deaf: None) -> None:
    async def pause() -> None:
        await asyncio.sleep(0.2)  # The other branch has looked by now.
        tell(rig, run, "a")

    async def late(ctx: Context) -> int:
        await ctx.step(pause)
        return await ctx.wait_for("b", int, timeout=3600)

    @rig.app.workflow
    async def flow(ctx: Context) -> int:
        one, two = await ctx.gather(ctx.wait_for("a", int), late(ctx))
        return one + two

    run = await rig.holdfast.start(flow())
    rig.work(poll=60)
    await rig.until(run, "waiting")
    assert [step["name"] for step in await rig.steps(run) if step["status"] == "completed"] == ["a", "pause"]


async def test_many_signals_and_many_runs(rig: Rig) -> None:
    @rig.app.workflow
    async def flow(ctx: Context, count: int) -> int:
        total = 0
        for _ in range(count):
            one, two = await ctx.gather(ctx.wait_for("a", int), ctx.wait_for("b", int))
            total += one + two
        return total

    rig.work(poll=60, lease=60)
    runs = [await rig.holdfast.start(flow(6)) for _ in range(8)]

    async def send(run: Any, name: str) -> None:
        for number in range(6):
            await rig.holdfast.signal(run.id, name, 1)
            await asyncio.sleep(0.003 * number)

    await asyncio.gather(*(send(run, name) for run in runs for name in "ab"))
    assert [await run.result(20) for run in runs] == [12] * 8


async def test_a_wait_can_time_out(rig: Rig) -> None:
    @rig.app.workflow
    async def flow(ctx: Context, seconds: float) -> str:
        try:
            await ctx.wait_for("never", timeout=seconds)
        except WaitTimeout:
            return "nobody came"
        return "?"

    rig.work()
    short, long = await rig.holdfast.start(flow(0.05)), await rig.holdfast.start(flow(1.2))
    assert await short.result(10) == await long.result(10) == "nobody came"
    assert await rig.endings(short) == ["completed"]
    assert await rig.endings(long) == ["parked", "completed"]


async def test_a_signal_of_the_wrong_shape_can_be_handled(rig: Rig) -> None:
    @rig.app.workflow
    async def flow(ctx: Context) -> int:
        while True:
            try:
                return (await ctx.wait_for("paid", Paid)).cents
            except Exception as error:
                rig.log.append(str(error))

    rig.work()
    run = await rig.holdfast.start(flow())
    await rig.holdfast.signal(run.id, "paid", {"cents": "many"})
    await rig.holdfast.signal(run.id, "paid", {"cents": 3})
    assert await run.result(10) == 3
    assert "cents" in rig.log[0]


async def test_signals_need_a_run_that_can_take_them(rig: Rig) -> None:
    @rig.app.workflow
    async def flow(ctx: Context) -> None: ...

    rig.work()
    run = await rig.holdfast.start(flow())
    await run.result(10)
    with pytest.raises(WrongState, match="is completed"):
        await rig.holdfast.signal(run.id, "x")
    with pytest.raises(NotFound):
        await rig.holdfast.signal(uuid4(), "x")
    with pytest.raises(ValueError, match="reserved"):
        await rig.holdfast.signal(run.id, "approval:1", {"approved": True})


async def test_an_approval_is_decided_once(rig: Rig) -> None:
    @rig.app.workflow
    async def flow(ctx: Context) -> list[Decision]:
        return [await ctx.approval("refund", {"cents": 5}), await ctx.approval("refund", {"cents": 7})]

    run = await rig.holdfast.start(flow())
    with pytest.raises(NotFound):
        await rig.holdfast.decide(run.id, True)
    rig.work()
    await rig.until(run, "waiting")
    await rig.rest()
    answers = await asyncio.gather(
        *(rig.holdfast.decide(run.id, yes, by="Ada") for yes in (True, False, True)), return_exceptions=True
    )
    assert sorted(type(answer).__name__ for answer in answers) == ["NoneType", "WrongState", "WrongState"]
    rig.work()
    async with asyncio.timeout(10):  # A second click on the first question must not answer the next one.
        while len(await rig.steps(run)) < 2:
            await asyncio.sleep(0.01)
    with pytest.raises(NotFound):
        await rig.holdfast.decide(run.id, True, path=(1,))
    await rig.holdfast.decide(run.id, False, path=(2,), by="Bo", note="too much")
    first, second = await run.result(10)
    assert first.by == "Ada"
    assert (bool(second), second.by, second.note) == (False, "Bo", "too much")
    kinds = await rig.sql("SELECT kind FROM holdfast.actions WHERE run_id = $1 ORDER BY created_at", run.id)
    assert len(kinds) == 2


async def test_an_approval_that_nobody_answers_is_a_no(rig: Rig) -> None:
    @rig.app.workflow
    async def flow(ctx: Context) -> Decision:
        return await ctx.approval("refund", timeout=0.05)

    rig.work()
    decision = await (await rig.holdfast.start(flow())).result(10)
    assert not decision
    assert decision.timed_out


async def test_children_return_results_and_raise_their_failures(rig: Rig) -> None:
    @rig.app.workflow
    async def double(ctx: Context, n: int) -> int:
        if n < 0:
            raise ValueError("negative")
        return n * 2

    @rig.app.workflow
    async def parent(ctx: Context) -> list[Any]:
        results: list[Any] = [*await ctx.gather(*(ctx.run(double(n)) for n in range(4)))]
        try:
            await ctx.run(double(-1))
        except ChildError as error:
            results.append(error.message)
        return results

    rig.work(slots=1)  # A parent that waits takes up no slot, so one is enough.
    run = await rig.holdfast.start(parent())
    assert await run.result(20) == [0, 2, 4, 6, "negative"]
    assert await rig.value("SELECT count(*) FROM holdfast.runs WHERE parent_id = $1", run.id) == 5


async def test_cancelling_stops_the_run_and_its_children(rig: Rig) -> None:
    @step(retry=NEVER)
    async def long() -> None:
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            rig.log.append("interrupted")
            raise

    @rig.app.workflow
    async def child(ctx: Context) -> None:
        await ctx.step(long)

    @rig.app.workflow
    async def parent(ctx: Context) -> None:
        await ctx.gather(ctx.run(child()), ctx.wait_for("never"))

    rig.work()
    run = await rig.holdfast.start(parent())
    await rig.until(run, "waiting")
    async with asyncio.timeout(10):
        while not await rig.value("SELECT count(*) FROM holdfast.steps WHERE name = 'long'"):
            await asyncio.sleep(0.01)
    await rig.holdfast.cancel(run.id, by="Ada")
    with pytest.raises(RunCancelled):
        await run.result(10)
    async with asyncio.timeout(10):
        while await rig.value("SELECT count(*) FROM holdfast.runs WHERE status <> 'cancelled'"):
            await asyncio.sleep(0.01)
    assert rig.log == ["interrupted"]
    with pytest.raises(WrongState):
        await rig.holdfast.cancel(run.id)


async def test_a_cancelled_child_is_a_failure_for_its_parent(rig: Rig) -> None:
    @rig.app.workflow
    async def child(ctx: Context) -> None:
        await ctx.wait_for("never")

    @rig.app.workflow
    async def parent(ctx: Context) -> str:
        try:
            await ctx.run(child())
        except ChildError as error:
            return error.type_name
        return "?"

    rig.work()
    run = await rig.holdfast.start(parent())
    await rig.until(run, "waiting")
    await rig.holdfast.cancel(await rig.value("SELECT id FROM holdfast.runs WHERE parent_id = $1", run.id))
    assert await run.result(10) == "RunCancelled"


async def test_retry_continues_from_the_failed_step(rig: Rig) -> None:
    broken = [True]

    @step(retry=NEVER)
    async def act(name: str) -> str:
        rig.log.append(name)
        if name == "charge" and broken[0]:
            raise ValueError("card declined")
        return name

    @rig.app.workflow
    async def flow(ctx: Context) -> list[str]:
        done = [await ctx.step(act, "reserve")]
        await ctx.wait_for("go")
        try:
            done.append(await ctx.step(act, "charge"))
        except StepError:
            await ctx.step(act, "release")
            raise
        return [*done, await ctx.step(act, "ship")]

    rig.work()
    run = await rig.holdfast.start(flow())
    await rig.holdfast.signal(run.id, "go")
    with pytest.raises(RunFailed, match="card declined"):
        await run.result(10)
    broken[0] = False
    assert await rig.holdfast.retry(run.id, by="Ada") == ["act"]  # The clean-up is dropped.
    assert await run.result(10) == ["reserve", "charge", "ship"]
    assert rig.log == ["reserve", "charge", "release", "charge", "ship"]
    charge = (await rig.steps(run))[2]
    assert (charge["attempt"], json.loads(charge["past"])[0]["outcome"]) == (2, "failed")
    with pytest.raises(WrongState):
        await rig.holdfast.retry(run.id)


async def test_retry_reaches_all_failed_branches_and_children(rig: Rig) -> None:
    broken = [True]

    @step(retry=NEVER)
    async def act(name: str) -> str:
        rig.log.append(name)
        if name != "fine" and broken[0]:
            raise ValueError(name)
        return name

    @rig.app.workflow
    async def child(ctx: Context) -> str:
        await ctx.step(act, "fine")
        return await ctx.step(act, "in child")

    @rig.app.workflow
    async def flow(ctx: Context) -> tuple[str, ...]:
        return await ctx.gather(ctx.step(act, "a"), ctx.step(act, "fine"), ctx.step(act, "b"), ctx.run(child()))

    rig.work()
    run = await rig.holdfast.start(flow())
    with pytest.raises(RunFailed):
        await run.result(10)
    broken[0] = False
    await rig.holdfast.retry(run.id)
    assert await run.result(10) == ("a", "fine", "b", "in child")
    assert sorted(rig.log) == ["a", "a", "b", "b", "fine", "fine", "in child", "in child"]


async def test_a_cancelled_run_can_be_continued(rig: Rig) -> None:
    @rig.app.workflow
    async def flow(ctx: Context) -> int:
        await ctx.sleep(0.01)
        return await ctx.wait_for("go", int)

    rig.work()
    run = await rig.holdfast.start(flow())
    await rig.until(run, "waiting")
    await rig.holdfast.cancel(run.id)
    await rig.holdfast.retry(run.id)
    await rig.holdfast.signal(run.id, "go", 4)
    assert await run.result(10) == 4
