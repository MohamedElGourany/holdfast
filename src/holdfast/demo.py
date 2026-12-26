"""Example workflows, and `holdfast demo`: kills a worker in the middle of a payment and lets another one finish it.

The invoices, the bank and the customer are invented. The bank is a table in the schema `holdfast_demo`.
"""

import asyncio
import contextlib
import json
import os
import signal
import sys
from dataclasses import dataclass
from typing import Any
from uuid import UUID

import asyncpg

from . import App, Connection, Context, Holdfast, Retry, current_step, step
from .agent import Agent, Budget, Price, ScriptedModel, say, tool, use
from .client import Run

app = App()

TABLES = """
CREATE SCHEMA IF NOT EXISTS holdfast_demo;
CREATE TABLE IF NOT EXISTS holdfast_demo.bank_requests (key text NOT NULL, worker int NOT NULL);
CREATE TABLE IF NOT EXISTS holdfast_demo.bank_transfers (key text PRIMARY KEY, supplier text, cents int NOT NULL);
CREATE TABLE IF NOT EXISTS holdfast_demo.ledger (run_id uuid NOT NULL, entry text NOT NULL, cents int NOT NULL);
"""


# Paying an invoice


@dataclass
class Invoice:
    number: str
    supplier: str
    cents: int


@step
async def load_invoice(number: str) -> Invoice:
    await asyncio.sleep(0.4)
    return Invoice(number, "Alpine Paper AG", 184_000)


async def reserve_budget(connection: Connection, invoice: Invoice) -> int:
    return await _book(connection, "reserved", -invoice.cents)


async def book_payment(connection: Connection, invoice: Invoice) -> int:
    return await _book(connection, "paid", 0)


async def _book(connection: Connection, entry: str, cents: int) -> int:
    await connection.execute(
        "INSERT INTO holdfast_demo.ledger VALUES ($1, $2, $3)", current_step().run_id, entry, cents
    )
    return cents


@step(retry=Retry(attempts=8, first=1))
async def send_transfer(invoice: Invoice, key: str) -> str:
    """Asks the bank to move money. The bank does so at once and takes two seconds to answer."""
    bank = await asyncpg.connect(os.environ["HOLDFAST_DEMO_BANK"])
    try:
        # A real bank does this part on its side: a request with a key it has seen moves no money.
        await bank.execute("INSERT INTO holdfast_demo.bank_requests VALUES ($1, $2)", key, os.getpid())
        await bank.execute(
            "INSERT INTO holdfast_demo.bank_transfers VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
            key,
            invoice.supplier,
            invoice.cents,
        )
    finally:
        await bank.close()
    await asyncio.sleep(2)
    return f"transfer-{key[:8]}"


@step
async def mail_receipt(supplier: str, reference: str) -> str:
    await asyncio.sleep(0.5)
    return f"mailed {reference} to {supplier}"


@step
def archive(invoice: Invoice) -> str:
    return f"archive/2026/{invoice.number}.pdf"


@app.workflow
async def pay_invoice(ctx: Context, number: str) -> str:
    invoice = await ctx.step(load_invoice, number)
    if invoice.cents > 100_000:
        decision = await ctx.approval("pay invoice", invoice, timeout=3 * 86400)
        if not decision:
            return "not paid"
    await ctx.transaction(reserve_budget, invoice)
    reference = await ctx.step(send_transfer, invoice, key=ctx.key("transfer"))
    await ctx.transaction(book_payment, invoice)
    await ctx.gather(ctx.step(mail_receipt, invoice.supplier, reference), ctx.step(archive, invoice))
    return reference


# An agent that needs a person for anything that costs money


@tool
async def find_order(order: str) -> dict[str, Any]:
    """Looks up an order by its number."""
    await asyncio.sleep(0.3)
    return {"order": order, "item": "Desk lamp", "cents": 4_900, "delivered": True, "damaged": True}


@tool(approval=lambda order, cents: cents > 2_000, transaction=True)
async def refund(connection: Connection, order: str, cents: int) -> str:
    """Pays money back to the customer of an order."""
    await _book(connection, f"refund of {order}", -cents)
    return f"Refunded {cents / 100:.2f} CHF."


SCRIPT = ScriptedModel(
    [
        [say("I will look at the order first."), use("find_order", order="B-2071")],
        [say("The lamp arrived damaged, so a refund is due."), use("refund", order="B-2071", cents=4_900)],
        [say("I am sorry about the lamp. We have paid the full price of 49.00 CHF back to you.")],
    ]
)


@app.workflow
async def answer_customer(ctx: Context, message: str) -> str:
    """The model is a script here. With a key, use `holdfast.claude.ClaudeModel()` in its place."""
    agent = Agent(
        SCRIPT,
        "You answer customers of a shop for lamps. Look at the order before you decide.",
        [find_order, refund],
        budget=Budget(turns=10, dollars=0.50, price=Price(input=3, output=15)),
    )
    answer = await agent.run(ctx, message)
    return answer.text if answer else "A colleague will take over."


# Something that goes wrong until a person has a look


@step(retry=Retry(attempts=2, first=0.5))
async def import_prices(supplier: str) -> int:
    if current_step().attempt <= 2:
        raise ConnectionError("prices.example answered with status 503")
    return 1_204


@app.workflow
async def update_catalog(ctx: Context, supplier: str) -> int:
    await ctx.sleep(1.5)
    return await ctx.step(import_prices, supplier)


async def prepare(holdfast: Holdfast) -> None:
    os.environ.setdefault("HOLDFAST_DEMO_BANK", holdfast.database.dsn)
    async with holdfast.database.connection() as connection, connection.transaction():
        await connection.execute("SELECT pg_advisory_xact_lock(4711)")
        await connection.execute(TABLES)


async def start_examples(holdfast: Holdfast) -> None:
    """Something to look at, for a dashboard that would be empty."""
    await prepare(holdfast)
    await holdfast.start(pay_invoice("2026-118"), key="2026-118")
    await holdfast.start(answer_customer("My lamp from order B-2071 is broken."), key="B-2071")
    await holdfast.start(update_catalog("Lumen SA"), key="Lumen SA")


# holdfast demo


async def run(dsn: str, lease: float = 3.0) -> int:
    async with Holdfast(dsn) as holdfast:
        await holdfast.migrate()
        await prepare(holdfast)
        workers: list[asyncio.subprocess.Process] = []
        try:
            return await _play(holdfast, workers, lease)
        finally:
            for worker in workers:
                with contextlib.suppress(ProcessLookupError):
                    worker.terminate()
                await worker.wait()


async def _play(holdfast: Holdfast, workers: list[asyncio.subprocess.Process], lease: float) -> int:
    async def start_worker(name: str) -> asyncio.subprocess.Process:
        worker = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "holdfast", "worker", "holdfast.demo:app", "--name", name, "--lease", str(lease),
            "--queue", "demo", "--quiet", env={**os.environ, "DATABASE_URL": holdfast.database.dsn},
        )  # fmt: skip
        workers.append(worker)
        return worker

    # A queue of its own, so that no other worker takes the run.
    run = await holdfast.start(pay_invoice("2026-118"), queue="demo")
    print(f"Started pay_invoice as run {run.id}\n")
    first = await start_worker("worker-a")
    print(f"worker-a (process {first.pid}) takes it.")
    await _wait_for(holdfast, "SELECT 1 FROM holdfast.steps WHERE run_id = $1 AND kind = 'approval'", run.id)
    print("  The invoice is large, so the run waits for a person. We say yes.")
    await holdfast.decide(run.id, True, by="holdfast demo")
    key = f"{run.id}:transfer"
    await _wait_for(holdfast, "SELECT 1 FROM holdfast_demo.bank_transfers WHERE key = $1", key)
    first.send_signal(signal.SIGKILL)
    await first.wait()
    print("  The bank has moved the money, and its answer is on the way.\n")
    print("Killed worker-a with SIGKILL, right there. Nothing of that answer was written down.\n")
    second = await start_worker("worker-b")
    print(f"worker-b (process {second.pid}) starts. It gets the run when the lease of worker-a ends, in {lease:g} s.")
    result = await run.result(60)
    print(f"  Finished with {result!r}.\n")
    await _report(holdfast, run, key)
    return 0


async def _wait_for(holdfast: Holdfast, query: str, value: object) -> None:
    async with asyncio.timeout(60):
        while True:
            async with holdfast.database.connection() as connection:
                if await connection.fetchval(query, value):
                    return
            await asyncio.sleep(0.02)


async def _report(holdfast: Holdfast, run: Run[str], key: str) -> None:
    async with holdfast.database.connection() as connection:
        names = {row["id"]: row["name"] for row in await connection.fetch("SELECT id, name FROM holdfast.workers")}
        steps = await connection.fetch(
            "SELECT name, kind, attempt, worker, past FROM holdfast.steps WHERE run_id = $1 ORDER BY path", run.id
        )
        requests = await connection.fetchval("SELECT count(*) FROM holdfast_demo.bank_requests WHERE key = $1", key)
        moved = await connection.fetchval("SELECT count(*) FROM holdfast_demo.bank_transfers WHERE key = $1", key)
        entries = await connection.fetch("SELECT entry FROM holdfast_demo.ledger WHERE run_id = $1", run.id)
    print("What ran how often:")
    for row in steps:
        if row["kind"] in ("step", "transaction"):
            who = [names[UUID(entry["worker"])] for entry in json.loads(row["past"])] + [names[row["worker"]]]
            times = "once " if row["attempt"] == 1 else "TWICE" if row["attempt"] == 2 else f"{row['attempt']} times"
            print(f"  {row['name']:16} {times}  on {' and then on '.join(who)}")
    print(
        f"\nThe bank was asked {requests} times and moved the money {'once' if moved == 1 else f'{moved} times'}: both "
        "requests had the same key.\n"
        f"The ledger has {len(entries)} entries ({', '.join(row['entry'] for row in entries)}), each written in one "
        "transaction with its step.\n\n"
        "Look at the run with `holdfast dashboard`."
    )
