"""The refund workflow from the README, complete enough to run: `python examples/shop.py`.

To see it in the dashboard, run `holdfast dev shop:app` in this folder.
"""

import asyncio
import os
from dataclasses import dataclass
from datetime import timedelta

from holdfast import App, Connection, Context, Holdfast, Retry, Worker, current_step, step

app = App()


@dataclass
class Order:
    id: str
    cents: int


async def load_order(order_id: str) -> Order:
    return Order(order_id, 7_900)


@step(retry=Retry(attempts=8), timeout=30)
async def send_refund(order: Order, key: str) -> str:
    """Would call a payment service here and pass the key on, so that a second call moves no money."""
    return f"refund of {order.cents / 100:.2f} with key {key}"


async def book_refund(connection: Connection, order: Order) -> None:
    """Committed together with the record of this step: exactly once."""
    await connection.execute(
        "INSERT INTO holdfast_example_refunds (run_id, order_id, cents) VALUES ($1, $2, $3)",
        current_step().run_id,
        order.id,
        order.cents,
    )


@app.workflow
async def refund(ctx: Context, order_id: str) -> str:
    order = await ctx.step(load_order, order_id)
    if order.cents > 5_000 and not await ctx.approval("refund", order, timeout=timedelta(days=3)):
        return "declined"
    await ctx.step(send_refund, order, key=ctx.key("refund"))
    await ctx.transaction(book_refund, order)
    return "refunded"


async def main() -> None:
    async with Holdfast(os.environ["DATABASE_URL"]) as holdfast:
        await holdfast.migrate()
        async with holdfast.database.connection() as connection:
            await connection.execute(
                "CREATE TABLE IF NOT EXISTS holdfast_example_refunds (run_id uuid, order_id text, cents int)"
            )
        worker = Worker(holdfast, app)
        working = asyncio.create_task(worker.run())
        run = await holdfast.start(refund("A-1"), key="refund-A-1")
        while await run.status() not in ("waiting", "completed"):
            await asyncio.sleep(0.05)
        if await run.status() == "waiting":
            await holdfast.decide(run.id, True, by="the example")
        print(await run.result())
        worker.stop()
        await working


if __name__ == "__main__":
    asyncio.run(main())
