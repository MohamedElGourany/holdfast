"""The code of a workflow runs again against its history. What if the code is not the same any more?"""

import json
import uuid
from typing import Any

import pytest

from holdfast import App, Context, RunFailed, step

from .conftest import Rig


def _one(x: int = 0) -> int:
    return x


one = step(name="one")(_one)
two = step(name="two")(_one)
three = step(name="three")(_one)


async def change_code(rig: Rig, before: Any, after: Any, *, version: int = 1) -> Any:
    """Starts a run with one version of a workflow and continues it with another. Both wait for `go` in between."""
    old, new = App(), App()
    old_flow = old.workflow(name="flow")(before)
    new.workflow(name="flow", version=version)(after)
    rig.work(old)
    run = await rig.holdfast.start(old_flow())
    await rig.until(run, "waiting")
    await rig.rest()
    rig.work(new)
    await rig.holdfast.signal(run.id, "go")
    return run


async def before(ctx: Context) -> list[int]:
    return [await ctx.step(one, 1), await ctx.step(two, 2), await ctx.wait_for("go") or 0]


async def swapped(ctx: Context) -> list[int]:
    return [await ctx.step(two, 2), await ctx.step(one, 1), await ctx.wait_for("go") or 0]


async def inserted(ctx: Context) -> list[int]:
    return [await ctx.step(one, 1), await ctx.step(three, 3), await ctx.step(two, 2), await ctx.wait_for("go") or 0]


async def removed(ctx: Context) -> list[int]:
    return [await ctx.step(one, 1), await ctx.wait_for("go") or 0]


async def ends_early(ctx: Context) -> list[int]:
    return [await ctx.step(one, 1)]


async def gathered(ctx: Context) -> list[int]:
    return [*await ctx.gather(ctx.step(one, 1), ctx.step(two, 2)), await ctx.wait_for("go") or 0]


async def other_arguments(ctx: Context) -> list[int]:
    return [await ctx.step(one, 1), await ctx.step(two, 5), await ctx.wait_for("go") or 0]


@pytest.mark.parametrize(
    ("after", "position", "recorded", "asked"),
    [
        (swapped, "1", "step 'one'", "step 'two'"),
        (inserted, "2", "step 'two'", "step 'three'"),
        (removed, "2", "step 'two'", "signal 'go'"),
        (ends_early, "2", "step 'two'", "nothing more"),
        (gathered, "1", "step 'one'", "gather()"),
        (other_arguments, "2", "step 'two' with {\"x\":2}", 'it with {"x":5}'),
    ],
)
async def test_a_change_of_the_code_stops_the_run_and_says_where(
    rig: Rig, after: Any, position: str, recorded: str, asked: str
) -> None:
    run = await change_code(rig, before, after)
    with pytest.raises(RunFailed) as caught:
        await run.result(10)
    assert caught.value.type_name == "NonDeterminismError"
    message = caught.value.message
    assert f"at position {position}.\n" in message
    assert f"recorded: {recorded}" in message
    assert f"the code asks for: {asked}" in message


async def test_the_other_way_round_a_gather_is_noticed_too(rig: Rig) -> None:
    run = await change_code(rig, gathered, before)
    with pytest.raises(RunFailed, match="recorded: parallel work"):
        await run.result(10)


async def test_the_workflow_cannot_catch_it(rig: Rig) -> None:
    async def careless(ctx: Context) -> list[int]:
        try:
            await ctx.step(three)
        except BaseException:
            await ctx.step(two)
        return []

    run = await change_code(rig, before, careless)
    with pytest.raises(RunFailed, match="recorded: step 'one'"):
        await run.result(10)


async def test_after_going_back_to_the_old_code_the_run_can_go_on(rig: Rig) -> None:
    run = await change_code(rig, before, swapped)
    with pytest.raises(RunFailed):
        await run.result(10)
    await rig.rest()
    app = App()
    app.workflow(name="flow")(before)
    rig.work(app)
    assert await rig.holdfast.retry(run.id) == []
    assert await run.result(10) == [1, 2, 0]
    assert [row["attempt"] for row in await rig.steps(run)] == [1, 1, 1]


async def test_reading_the_clock_directly_is_noticed(rig: Rig) -> None:
    @rig.app.workflow
    async def flow(ctx: Context) -> None:
        await ctx.step(one, uuid.uuid4().int % 10**9)
        await ctx.sleep(1.1)

    rig.work()
    with pytest.raises(RunFailed, match=r"without ctx\.now\(\) or ctx\.random\(\)"):
        await (await rig.holdfast.start(flow())).result(10)


async def test_patched_keeps_old_runs_on_the_old_way(rig: Rig) -> None:
    async def patched(ctx: Context) -> list[int]:
        results = [await ctx.step(one, 1)]
        if await ctx.patched("check first"):
            results.append(await ctx.step(three, 3))
        results.append(await ctx.step(two, 2))
        return [*results, await ctx.wait_for("go") or 0]

    async def later(ctx: Context) -> list[int]:
        # Once no old run is left, the condition is taken out.
        return [await ctx.step(one, 1), await ctx.step(three, 3), await ctx.step(two, 2), await ctx.wait_for("go") or 0]

    old = await change_code(rig, before, patched)
    assert await old.result(10) == [1, 2, 0]
    await rig.rest()
    new = await change_code(rig, patched, patched)
    assert await new.result(10) == [1, 3, 2, 0]
    await rig.rest()
    cleaned = await change_code(rig, patched, later)
    assert await cleaned.result(10) == [1, 3, 2, 0]


async def test_patched_is_new_for_a_run_that_did_not_get_there(rig: Rig) -> None:
    async def short(ctx: Context) -> list[int]:
        return [await ctx.step(one, 1), await ctx.wait_for("go") or 0]

    async def longer(ctx: Context) -> list[int]:
        results = [await ctx.step(one, 1), await ctx.wait_for("go") or 0]
        if await ctx.patched("more"):
            results.append(await ctx.step(three, 3))
        return results

    run = await change_code(rig, short, longer)
    assert await run.result(10) == [1, 0, 3]


async def test_a_run_stays_with_its_version(rig: Rig) -> None:
    both, old_only = App(), App()
    first = both.workflow(name="flow")(before)
    second = both.workflow(name="flow", version=2)(swapped)
    old_only.workflow(name="flow")(before)
    rig.work(old_only)
    old, new = await rig.holdfast.start(first()), await rig.holdfast.start(second())
    await rig.until(old, "waiting")
    assert await new.status() == "queued"  # No worker knows it so far.
    rig.work(both)
    for run in (old, new):
        await rig.holdfast.signal(run.id, "go")
    assert await old.result(10) == [1, 2, 0]
    assert await new.result(10) == [2, 1, 0]


async def test_time_and_random_values_stay_the_same(rig: Rig) -> None:
    async def branch(ctx: Context) -> float:
        return ctx.random()

    @rig.app.workflow
    async def flow(ctx: Context) -> None:
        values = [await ctx.now(), ctx.random(), ctx.random(), ctx.uuid(), *await ctx.gather(branch(ctx), branch(ctx))]
        rig.log.append(values)
        await ctx.sleep(1.1)

    rig.work()
    runs = [await rig.holdfast.start(flow()) for _ in range(2)]
    for run in runs:
        await run.result(10)
    assert len(rig.log) == 4
    different = {json.dumps(values, default=str) for values in rig.log}
    assert len(different) == 2
    assert all(len(set(map(str, values))) == 6 for values in rig.log)
    assert all(0 <= values[1] < 1 for values in rig.log)


async def test_a_time_limit_around_a_request_is_refused(rig: Rig) -> None:
    import asyncio

    @rig.app.workflow
    async def flow(ctx: Context) -> str:
        try:
            async with asyncio.timeout(0.05):
                await ctx.sleep(0.5)
        except TimeoutError:
            return "in time"
        return "late"

    rig.work()
    with pytest.raises(RunFailed, match="The workflow cancelled sleep itself"):
        await (await rig.holdfast.start(flow())).result(10)
