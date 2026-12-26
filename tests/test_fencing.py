"""A worker that lost its run can change nothing, and a write whose answer got lost can be sent again."""

import json
from collections.abc import Awaitable, Callable
from typing import Any
from uuid import UUID, uuid4

import pytest

from holdfast import Connection, Context
from holdfast.errors import LeaseLost
from holdfast.queue import Claimed, WorkerQueue
from holdfast.store import Owner, Start, Store

from .conftest import Rig

FLOW = [("flow", 1)]


async def take(rig: Rig, *, lease: float = 30) -> tuple[WorkerQueue, list[Claimed]]:
    queue = WorkerQueue(rig.holdfast.database, uuid4())
    await queue.register("test", ["default"], 1, lease)
    return queue, await queue.claim("default", FLOW, 10, limited=False)


async def started(rig: Rig) -> UUID:
    @rig.app.workflow
    async def flow(ctx: Context) -> None: ...

    return (await rig.holdfast.start(flow())).id


STEP = Start((1,), "step", "pay", "{}", 1)
Write = Callable[[Store, Owner], Awaitable[Any]]
WRITES: dict[str, Write] = {
    "begin": lambda store, owner: store.begin(owner, Start((2,), "step", "ship", "{}", 1)),
    "begin again": lambda store, owner: store.begin(owner, Start((1,), "step", "pay", "{}", 5)),
    "complete": lambda store, owner: store.complete(owner, STEP, "1"),
    "fail": lambda store, owner: store.fail(owner, STEP, "{}", None),
    "mark": lambda store, owner: store.mark(owner, (2,), "now", "now"),
    "open a wait": lambda store, owner: store.open_wait(owner, (2,), "signal", "go", "{}", None),
    "end a wait": lambda store, owner: store.end_wait(owner, (1,), "null"),
    "take a signal": lambda store, owner: store.take_signal(owner, (1,), "go"),
    "start a child": lambda store, owner: store.start_child(owner, (2,), uuid4(), "flow", 1, "default", "{}", 0),
    "take a child": lambda store, owner: store.take_child(owner, (1,), uuid4()),
    "park": lambda store, owner: store.park(owner, None, None),
    "finish": lambda store, owner: store.finish(owner, "completed", "1", None),
    "release": lambda store, owner: store.release(owner),
}


@pytest.mark.parametrize("name", WRITES)
@pytest.mark.parametrize("taken_over", [True, False])
async def test_every_write_of_a_lost_worker_is_refused(rig: Rig, name: str, taken_over: bool) -> None:
    await started(rig)
    store = Store(rig.holdfast.database)
    zombie_queue, [zombie] = await take(rig)
    await store.begin(zombie.owner, STEP)
    await rig.holdfast.signal(zombie.owner.run_id, "go", 1)
    await rig.expire_leases()
    healthy = WorkerQueue(rig.holdfast.database, uuid4())
    assert await healthy.reap(10) == (1, 0)
    if taken_over:
        _, [successor] = await take(rig)
        assert successor.owner.fence == zombie.owner.fence + 1

    async def everything() -> list[Any]:
        tables = [await rig.sql(f"SELECT * FROM holdfast.{table}") for table in ("runs", "steps", "signals")]
        return [[tuple(row) for row in rows] for rows in tables]

    state = await everything()
    if name in ("park", "release") and not taken_over:
        # Letting go of a run that has just been given back to the queue looks like a repeated write, and changes
        # nothing.
        await WRITES[name](store, zombie.owner)
        assert await everything() == state
        return
    with pytest.raises(LeaseLost):
        await WRITES[name](store, zombie.owner)
    assert await everything() == state
    refused = "SELECT refused FROM holdfast.tenures WHERE fence = $1"
    assert await rig.value(refused, zombie.owner.fence) == 1
    async with rig.holdfast.database.connection() as connection:
        assert not await zombie_queue.extend_lease(connection, 30)
    assert await zombie_queue.claim("default", FLOW, 10, limited=False) == []


async def test_a_lease_that_ran_out_cannot_be_extended_even_if_nobody_noticed(rig: Rig) -> None:
    await started(rig)
    queue, _ = await take(rig)
    async with rig.holdfast.database.connection() as connection:
        assert await queue.extend_lease(connection, 30)
        await rig.expire_leases()
        assert not await queue.extend_lease(connection, 30)


@pytest.mark.parametrize("name", WRITES)
async def test_every_write_can_be_repeated(rig: Rig, name: str) -> None:
    """This is what happens when a commit goes through and the connection breaks before the answer arrives."""
    child = uuid4()
    await started(rig)
    store = Store(rig.holdfast.database)
    _, [claimed] = await take(rig)
    owner = claimed.owner
    if name in ("end a wait", "take a signal"):
        await store.open_wait(owner, (1,), "signal", "go", "{}", None)
        for number in (1, 2):
            await rig.holdfast.signal(owner.run_id, "go", number)
    elif name == "take a child":
        await store.start_child(owner, (1,), child, "flow", 1, "default", "{}", 0)
        done = "UPDATE holdfast.runs SET status = 'completed', output = '1', finished_at = now() WHERE id = $1"
        await rig.sql(done, child)
    else:
        await store.begin(owner, STEP)
    write = WRITES[name]
    if name in ("start a child", "take a child"):
        write = {
            "start a child": lambda s, o: s.start_child(o, (2,), child, "flow", 1, "default", "{}", 0),
            "take a child": lambda s, o: s.take_child(o, (1,), child),
        }[name]

    async def state() -> list[Any]:
        steps = await rig.sql("SELECT path, status, output, attempt, failures, past FROM holdfast.steps ORDER BY path")
        runs = await rig.sql("SELECT id, status, fence, output FROM holdfast.runs ORDER BY id")
        taken = await rig.sql("SELECT payload, taken_by FROM holdfast.signals ORDER BY seq")
        return [[tuple(row) for row in rows] for rows in (steps, runs, taken)]

    first = await write(store, owner)
    after_first = await state()
    second = await write(store, owner)
    assert await state() == after_first
    if name in ("take a signal", "park"):
        assert first == second


async def test_a_result_is_not_lost_when_the_server_forgot_that_the_step_began(rig: Rig) -> None:
    """The commit of `begin` does not wait for the disk, so a crash of the server can undo it."""
    await started(rig)
    store = Store(rig.holdfast.database)
    _, [claimed] = await take(rig)
    for path, finish in (((1,), "complete"), ((2,), "fail")):
        start = Start(path, "step", "pay", '{"x":1}', 1)
        await store.begin(claimed.owner, start)
        await rig.sql("DELETE FROM holdfast.steps WHERE path = $1", list(path))
        if finish == "complete":
            await store.complete(claimed.owner, start, "5")
        else:
            await store.fail(claimed.owner, start, "{}", None)
    rows = await rig.sql("SELECT status, input, output FROM holdfast.steps ORDER BY path")
    assert [tuple(row) for row in rows] == [("completed", '{"x":1}', "5"), ("failed", '{"x":1}', None)]


async def test_a_claim_whose_answer_got_lost_is_given_back(rig: Rig) -> None:
    run_id = await started(rig)
    queue, [_] = await take(rig)
    assert await queue.drop_strays([run_id]) == 0
    assert await queue.drop_strays([]) == 1
    assert len(await queue.claim("default", FLOW, 1, limited=False)) == 1


async def test_a_run_that_kills_its_workers_is_given_up(rig: Rig) -> None:
    run_id = await started(rig)
    store = Store(rig.holdfast.database)
    healthy = WorkerQueue(rig.holdfast.database, uuid4())

    async def lose(number: int, *, progress: bool = False) -> tuple[int, int]:
        _, [claimed] = await take(rig)
        if progress:
            start = Start((number,), "step", "pay", "{}", 1)
            await store.begin(claimed.owner, start)
            await store.complete(claimed.owner, start, "1")
        await rig.expire_leases()
        return await healthy.reap(3)

    assert [await lose(1), await lose(2)] == [(1, 0), (1, 0)]
    assert await lose(3, progress=True) == (1, 0)  # Finishing a step starts the count again.
    assert [await lose(4), await lose(5), await lose(6)] == [(1, 0), (1, 0), (0, 1)]
    row = (await rig.sql("SELECT status, error FROM holdfast.runs WHERE id = $1", run_id))[0]
    assert row["status"] == "failed"
    assert json.loads(row["error"])["type"] == "WorkerLost"
    await rig.holdfast.retry(run_id)
    assert [await lose(7), await lose(8), await lose(9)] == [(1, 0), (1, 0), (0, 1)]


async def test_a_zombie_cannot_commit_a_transaction(rig: Rig) -> None:
    """The worker loses its lease in the middle of a transaction and does not notice."""
    await rig.sql("CREATE TABLE IF NOT EXISTS effects (attempt int)")
    await rig.sql("TRUNCATE effects")

    async def write(connection: Connection) -> int:
        rig.log.append("write")
        await connection.execute("INSERT INTO effects VALUES ($1)", len(rig.log))
        if len(rig.log) == 1:
            await rig.expire_leases()
            assert await WorkerQueue(rig.holdfast.database, uuid4()).reap(10) == (1, 0)
        return len(rig.log)

    @rig.app.workflow
    async def flow(ctx: Context) -> int:
        return await ctx.transaction(write)

    rig.work(lease=30)  # It would look after its lease in ten seconds. Being refused makes it look at once.
    run = await rig.holdfast.start(flow())
    assert await run.result(5) == 2
    assert [row["attempt"] for row in await rig.sql("SELECT attempt FROM effects")] == [2]
    assert await rig.endings(run) == ["lost", "completed"]
    assert await rig.value("SELECT refused FROM holdfast.tenures WHERE fence = 1") == 1
