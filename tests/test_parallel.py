import asyncio
from typing import Any

import pytest

from holdfast import NEVER, Context, RunFailed, StepError, step

from .conftest import Rig


async def test_branches_run_side_by_side_and_keep_their_positions(rig: Rig) -> None:
    async def wait(name: str, seconds: float) -> str:
        rig.log.append(f"start {name}")
        await asyncio.sleep(seconds)
        rig.log.append(f"end {name}")
        return name

    async def branch(ctx: Context, name: str, seconds: float) -> str:
        first = await ctx.step(wait, f"{name}1", seconds)
        return first + await ctx.step(wait, f"{name}2", 0)

    @rig.app.workflow
    async def flow(ctx: Context) -> list[str]:
        slow, quick, single = await ctx.gather(branch(ctx, "a", 0.2), branch(ctx, "b", 0), ctx.step(wait, "c", 0))
        return [slow, quick, single, await ctx.step(wait, "d", 0)]

    rig.work()
    run = await rig.holdfast.start(flow())
    assert await run.result(10) == ["a1a2", "b1b2", "c", "d"]
    assert rig.log.index("end b2") < rig.log.index("end a1")
    assert [row["path"] for row in await rig.steps(run)] == [[1, 0, 1], [1, 0, 2], [1, 1, 1], [1, 1, 2], [1, 2, 1], [2]]


async def test_a_limit_bounds_how_many_run_at_once(rig: Rig) -> None:
    running = [0, 0]

    async def work(n: int) -> int:
        running[0] += 1
        running[1] = max(running)
        await asyncio.sleep(0.01)
        running[0] -= 1
        return n

    @rig.app.workflow
    async def flow(ctx: Context) -> list[int]:
        return list(await ctx.gather(*(ctx.step(work, n) for n in range(12)), limit=3))

    rig.work()
    assert await (await rig.holdfast.start(flow())).result(10) == list(range(12))
    assert running[1] == 3


async def test_waits_for_all_branches_and_raises_the_first_error_in_order(rig: Rig) -> None:
    @step(retry=NEVER)
    async def fail(name: str, seconds: float) -> None:
        await asyncio.sleep(seconds)
        rig.log.append(name)
        raise ValueError(name)

    async def fine() -> None:
        await asyncio.sleep(0.1)
        rig.log.append("fine")

    @rig.app.workflow
    async def flow(ctx: Context) -> str:
        try:
            await ctx.gather(ctx.step(fail, "slow", 0.05), ctx.step(fail, "quick", 0), ctx.step(fine))
        except StepError as error:
            return error.message
        return ""

    rig.work()
    assert await (await rig.holdfast.start(flow())).result(10) == "slow"
    assert rig.log == ["quick", "slow", "fine"]


async def test_branches_can_wait_while_others_work(rig: Rig) -> None:
    async def busy() -> str:
        await asyncio.sleep(0.4)
        return "worked"

    async def paused(ctx: Context) -> str:
        await ctx.sleep(0.1)
        return "slept"

    @rig.app.workflow
    async def flow(ctx: Context) -> tuple[str, ...]:
        return await ctx.gather(paused(ctx), ctx.step(busy), ctx.wait_for("go", str))

    rig.work()
    run = await rig.holdfast.start(flow())
    await asyncio.sleep(0.15)
    await rig.holdfast.signal(run.id, "go", "went")
    assert await run.result(10) == ("slept", "worked", "went")
    assert await rig.endings(run) == ["completed"]


async def test_nothing_to_gather(rig: Rig) -> None:
    @rig.app.workflow
    async def flow(ctx: Context) -> int:
        return len(await ctx.gather())

    rig.work()
    assert await (await rig.holdfast.start(flow())).result(10) == 0


async def test_requests_from_tasks_of_ones_own_are_refused(rig: Rig) -> None:
    async def one() -> int:
        return 1

    @rig.app.workflow
    async def flow(ctx: Context) -> Any:
        return await asyncio.gather(ctx.step(one), ctx.step(one))

    @rig.app.workflow
    async def nested(ctx: Context) -> int:
        async def outer() -> int:
            return await ctx.step(one)

        return await ctx.step(step(retry=NEVER)(outer))

    rig.work()
    with pytest.raises(RunFailed, match=r"Use ctx\.gather"):
        await (await rig.holdfast.start(flow())).result(10)
    with pytest.raises(RunFailed, match="A step cannot use the context"):
        await (await rig.holdfast.start(nested())).result(10)
