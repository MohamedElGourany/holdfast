"""Random programs, interrupted at random moments, have to end like programs that ran in peace.

Workers do not really die here, they forget their runs. `crash/` does the same with real processes.
"""

import asyncio
import random
from collections import Counter
from dataclasses import dataclass, field
from typing import Any
from uuid import uuid4

from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from holdfast import Context, Holdfast, Retry, StepError, points, step
from holdfast.app import App
from holdfast.execution import Execution
from holdfast.queue import WorkerQueue
from holdfast.store import Store

QUICK = Retry(attempts=2, first=0)

Program = list[Any]
actions = st.deferred(
    lambda: (
        st.tuples(st.just("step"), st.integers(0, 9))
        | st.tuples(st.just("fail"), st.integers(0, 9))
        | st.tuples(st.just("sleep"), st.just(0))
        | st.tuples(st.just("draw"), st.just(0))
        | st.tuples(st.just("signal"), st.just(0))
        | st.tuples(st.just("child"), st.integers(0, 9))
        | st.tuples(st.just("gather"), st.lists(programs, max_size=3))
    )
)
programs: st.SearchStrategy[Program] = st.lists(actions, max_size=4)


@dataclass
class World:
    """What happened outside of the database."""

    begun: Counter[str] = field(default_factory=Counter)
    results: dict[str, Any] = field(default_factory=dict)
    recorded: set[str] = field(default_factory=set)
    repeated: list[str] = field(default_factory=list)


def build(app: App, world: World) -> Any:
    @step(retry=QUICK)
    async def act(label: str, value: int) -> int:
        world.begun[label] += 1
        if label in world.recorded:
            world.repeated.append(label)
        await asyncio.sleep(0)
        return value + 1

    @step(retry=QUICK)
    async def fail(label: str, value: int) -> int:
        await asyncio.sleep(0)
        raise ValueError(value)

    async def interpret(ctx: Context, program: Program, label: str) -> list[Any]:
        results: list[Any] = []
        for number, (kind, value) in enumerate(program):
            place = f"{label}/{number}"
            if kind == "step":
                results.append(await ctx.step(act, place, value))
                world.recorded.add(place)
            elif kind == "fail":
                try:
                    await ctx.step(fail, place, value)
                except StepError as error:
                    results.append(error.message)
            elif kind == "sleep":
                await ctx.sleep(0.001)
            elif kind == "draw":
                drawn = [ctx.random(), str(ctx.uuid()), (await ctx.now()).isoformat()]
                if world.results.setdefault(place, drawn) != drawn:
                    world.repeated.append(f"{place} drew something else")
            elif kind == "signal":
                results.append(await ctx.wait_for("go", int) > 0)
            elif kind == "child":
                results.append(await ctx.run(small(value)))
            else:
                branches = (interpret(ctx, inner, f"{place}.{index}") for index, inner in enumerate(value))
                results.append([list(part) for part in await ctx.gather(*branches)])
        return results

    @app.workflow
    async def small(ctx: Context, value: int) -> int:
        await ctx.sleep(0.001)
        return value * 10

    @app.workflow
    async def flow(ctx: Context, program: Program) -> list[Any]:
        return await interpret(ctx, program, "")

    return flow


def expected(program: Program) -> list[Any]:
    results: list[Any] = []
    for kind, value in program:
        if kind == "step":
            results.append(value + 1)
        elif kind == "fail":
            results.append(str(value))
        elif kind == "signal":
            results.append(True)
        elif kind == "child":
            results.append(value * 10)
        elif kind == "gather":
            results.append([expected(inner) for inner in value])
    return results


def count(program: Program, wanted: str) -> int:
    return sum(
        (kind == wanted) + (sum(count(inner, wanted) for inner in value) if kind == "gather" else 0)
        for kind, value in program
    )


@settings(max_examples=120, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(program=programs, seed=st.integers(0, 10**6))
def test_interruptions_change_nothing(dsn: str, program: Program, seed: int) -> None:
    asyncio.run(_check(dsn, program, random.Random(seed)))


async def _check(dsn: str, program: Program, dice: random.Random) -> None:
    app, world = App(), World()
    flow = build(app, world)
    async with Holdfast(dsn, pool_size=4) as holdfast:
        async with holdfast.database.connection() as connection:
            await connection.execute("TRUNCATE holdfast.runs, holdfast.workers CASCADE")
        run = await holdfast.start(flow(program))
        for _ in range(count(program, "signal")):
            await holdfast.signal(run.id, "go", 1)
        store, running = Store(holdfast.database), list[Execution]()

        def interrupt(point: str, name: str) -> None:
            if dice.random() < 0.08:
                running[-1].stop("lost")

        points.hook = interrupt
        try:
            async with asyncio.timeout(60):
                queue = WorkerQueue(holdfast.database, uuid4())
                await queue.register("test", ["default"], 1, 600)
                while await run.status() not in ("completed", "failed"):
                    await queue.drop_strays([])
                    await queue.fire_timers()
                    for claimed in await queue.claim("default", app.workflows, 1, limited=False):
                        execution = Execution(store, claimed, app.workflows[claimed.workflow, 1])
                        running.append(execution)
                        await execution.run(Context(execution))
        finally:
            points.hook = None
        assert await run.result() == expected(program)
        assert world.repeated == []
