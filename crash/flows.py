"""The workflow under test. It uses every kind of request, and everything it does leaves a trace.

Traces go to a second database, over a connection of their own. That stands for the world outside: it does not roll
back when a step is interrupted, and it knows how often something really ran.
"""

import asyncio
import os
import random
import time
from uuid import UUID

import asyncpg

from holdfast import App, Connection, Context, Retry, WaitTimeout, current_step, step

WORLD = """
CREATE TABLE executions (run_id uuid, step text, attempt int, worker int, at timestamptz DEFAULT clock_timestamp());
CREATE TABLE payment_calls (key text);
CREATE TABLE payments (key text PRIMARY KEY);
"""

# In the database of Holdfast. Nothing here is unique, so that every double booking would show.
LEDGER = """
CREATE TABLE ledger (run_id uuid, entry text);
CREATE TABLE completions (run_id uuid, path int[], attempt int, fence bigint, run_fence bigint, output text);
CREATE FUNCTION note_completion() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
    INSERT INTO completions SELECT NEW.run_id, NEW.path, NEW.attempt, NEW.fence, r.fence, NEW.output
    FROM holdfast.runs r WHERE r.id = NEW.run_id;
    RETURN NEW;
END $$;
CREATE TRIGGER completed AFTER INSERT OR UPDATE ON holdfast.steps
    FOR EACH ROW WHEN (NEW.status = 'completed') EXECUTE FUNCTION note_completion();
"""

EAGER = Retry(attempts=100, first=0.02, longest=0.5)

app = App()


class World:
    connection: "asyncpg.Connection[asyncpg.Record] | None" = None
    lock = asyncio.Lock()

    @classmethod
    async def tell(cls, sql: str, *values: object) -> None:
        async with cls.lock:
            if cls.connection is None or cls.connection.is_closed():
                cls.connection = await asyncpg.connect(os.environ["CRASH_WORLD"], timeout=5)
            await cls.connection.execute(sql, *values)


async def note() -> None:
    info = current_step()
    await World.tell(
        "INSERT INTO executions (run_id, step, attempt, worker) VALUES ($1, $2, $3, $4)",
        info.run_id,
        ".".join(map(str, info.path)),
        info.attempt,
        os.getpid(),
    )


@step(retry=EAGER)
async def work(name: str) -> str:
    await note()
    await asyncio.sleep(random.uniform(0, 0.03))
    return name


@step(retry=EAGER)
def work_in_thread(name: str) -> str:
    time.sleep(random.uniform(0, 0.03))
    return name


@step(retry=EAGER)
async def pay(cents: int) -> int:
    """A payment service that recognises the idempotency key, as most of them do."""
    await note()
    if random.random() < 0.1:
        raise ConnectionError("the payment service is busy")
    key = current_step().key
    await World.tell("INSERT INTO payment_calls VALUES ($1)", key)
    await World.tell("INSERT INTO payments VALUES ($1) ON CONFLICT DO NOTHING", key)
    return cents


@step(retry=EAGER)
async def book(connection: Connection, entry: str) -> str:
    await note()
    await connection.execute("INSERT INTO ledger VALUES ($1, $2)", current_step().run_id, entry)
    await asyncio.sleep(random.uniform(0, 0.02))
    return entry


@app.workflow
async def ship(ctx: Context, number: int) -> str:
    await ctx.step(work, "pack")
    await ctx.transaction(book, "shipped")
    return f"parcel {number}"


@app.workflow
async def order(ctx: Context, number: int) -> list[str | int]:
    done: list[str | int] = [await ctx.step(work, "load"), await ctx.transaction(book, "reserved")]
    done += await ctx.gather(
        ctx.step(work, "left"), ctx.step(work_in_thread, "right"), ctx.transaction(book, "both"), pause_and_work(ctx)
    )
    done.append(await ctx.step(pay, number))
    try:
        await ctx.wait_for("never", timeout=ctx.random() / 5)
    except WaitTimeout:
        done.append("timed out")
    done.append(await ctx.wait_for("go", int))
    done.append(await ctx.run(ship(number)))
    done.append(await ctx.transaction(book, "done"))
    return done


async def pause_and_work(ctx: Context) -> str:
    await ctx.sleep(ctx.random() * 1.5)
    return await ctx.step(work, "rested")


def expected(number: int) -> list[str | int]:
    parts: list[str | int] = [
        "load",
        "reserved",
        "left",
        "right",
        "both",
        "rested",
        number,
        "timed out",
        number,
        f"parcel {number}",
    ]
    return [*parts, "done"]


BOOKINGS = ["both", "done", "reserved", "shipped"]
STEPS_PER_ORDER = 14
"""Rows in the history of an order and its child together."""

RunId = UUID
