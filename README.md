# Holdfast

Durable execution for Python, on nothing but PostgreSQL. You write a normal `async def` function made of steps. If the
process dies in the middle, another worker continues after the last finished step instead of starting over.

```python
@app.workflow
async def refund(ctx: Context, order_id: str) -> str:
    order = await ctx.step(load_order, order_id)
    if order.cents > 5000 and not await ctx.approval("refund", order, timeout=timedelta(days=3)):
        return "declined"
    await ctx.step(send_refund, order, key=ctx.key("refund"))
    await ctx.transaction(book_refund, order)
    return "refunded"
```

It is made for work that takes minutes to weeks and must not be done twice: AI agents, payments, onboarding, data jobs. The
state lives in the database you already have, next to your own tables. There is no server to run besides your workers.

![A run that moved from worker-a to worker-b after a crash, with the step that ran twice](docs/screen.png)

## Try it

You need Python 3.11 or newer and a PostgreSQL server. I have tested version 16, and nothing here needs more than 14. If you
have no server, this starts one (I could not try this line on my machine):

```sh
docker run -d --name holdfast-db -p 5432:5432 -e POSTGRES_PASSWORD=holdfast postgres:16
```

Then:

```sh
git clone https://github.com/MohamedElGourany/holdfast
cd holdfast
python3 -m venv .venv && . .venv/bin/activate
pip install .
export DATABASE_URL=postgresql://postgres:holdfast@127.0.0.1:5432/postgres
holdfast demo
```

The demo pays an invoice, kills the worker with `SIGKILL` while the bank is answering, and lets another worker finish:

```
What ran how often:
  load_invoice     once   on worker-a
  reserve_budget   once   on worker-a
  send_transfer    TWICE  on worker-a and then on worker-b
  book_payment     once   on worker-b
  mail_receipt     once   on worker-b
  archive          once   on worker-b

The bank was asked 2 times and moved the money once: both requests had the same key.
```

`holdfast dev` creates the tables and starts a worker and the dashboard with example workflows: an invoice and an agent
that wait for your approval, and an import that fails until you retry it. It needs no API key. All of it lives in a schema
called `holdfast`, and the examples in `holdfast_demo`.

## Use it

```python
# shop.py
import asyncio
from holdfast import App, Connection, Context, Holdfast, Retry, step

app = App()


@step(retry=Retry(attempts=8), timeout=30)
async def send_refund(order: Order, key: str) -> str:
    """An ordinary function. What it returns is recorded."""


async def book_refund(connection: Connection, order: Order) -> None:
    await connection.execute("INSERT INTO refunds ...")


@app.workflow
async def refund(ctx: Context, order_id: str) -> str: ...


async def main() -> None:
    async with Holdfast("postgresql://...") as holdfast:
        run = await holdfast.start(refund("A-1"), key="refund-A-1")  # the same key starts one run
        print(await run.result())
```

[`examples/shop.py`](examples/shop.py) is this example in full. Run workers with `holdfast worker shop:app`, as many as you
like, on as many machines as you like. While you develop, use `holdfast dev shop:app`.

| In a workflow | |
| --- | --- |
| `ctx.step(function, ...)` | runs a function once and records the result. Ordinary functions run in a thread |
| `ctx.transaction(function, ...)` | the same, with a connection whose changes are committed together with the record |
| `ctx.gather(...)` | several things side by side, with an optional `limit` |
| `ctx.sleep(duration)` | a pause that survives restarts and occupies nothing |
| `ctx.wait_for(name, timeout=...)` | waits for `holdfast.signal(run_id, name, payload)`. Early signals are kept |
| `ctx.approval(question, details, timeout=...)` | waits for a person, who answers in the dashboard |
| `ctx.run(other(...))` | runs another workflow and waits for its result |
| `ctx.now()`, `ctx.random()`, `ctx.uuid()` | the same in every replay |
| `ctx.key(label)` | an idempotency key for one effect of this run |
| `ctx.patched(name)` | changes code while runs are in flight |

`app.queue(name, max_running=, max_running_per_key=, rate=)` sets limits that hold for all workers together.
`app.schedule(name, cron, call, timezone=)` starts runs by the clock, once for each time. `holdfast.start` also takes a `priority`,
a `delay`, and a `connection` to start a run in your own transaction.

## What it guarantees

- **A completed step is never run again.**
- **A step that a crash interrupts may run again.** Effects on the outside need an idempotency key, which Holdfast hands you.
- **An effect in the same database happens exactly once** with `ctx.transaction`.
- **A worker that was given up and wakes up later can write nothing.** Its writes carry an outdated fencing token.

There is no exactly-once for the rest of the world, and anyone who promises it is leaving something out.

This is tested by breaking it. `python -m crash` runs many workflows on several worker processes with its own PostgreSQL server,
kills workers with `SIGKILL`, freezes them for longer than their lease, cuts connections and restarts the server, also without
a clean shutdown. Then it checks the promises above against logs that were kept outside.

In the last long run, 3,000 workflows with 42,000 steps went through 472 kills, 480 freezes, 909 cut connections and 39 server
restarts in seven minutes (`python -m crash --runs 3000 --seconds 600`):

- Every workflow finished, with the result of an undisturbed one.
- No step completed twice, and none was started again after it had completed.
- Every transactional effect happened exactly once.
- 2,218 writes of workers that had lost their run were refused.
- 2,578 of 29,578 step executions were repeats. 66 payments were requested twice and recognised by their key.

A second test kills a worker at each of 16 named moments, such as after an effect and before its record, and checks
what is repeated. [DESIGN.md](DESIGN.md) has the table, and explains replay, leases, fencing and the transactions.

**The rule for you:** code between the steps may run many times, so it must take the same path each time. Take the time and
random values from `ctx`, and do everything else that reaches outside in a step. If the code of a run in flight does not match
its history any more, the run stops and says what was recorded and what the code asked for:

```
The code of workflow 'refund' does not match what this run has recorded at position 2.
  recorded: step 'send_refund'
  the code asks for: step 'check_fraud'
```

## Agents

```python
@tool
async def find_order(order: str) -> dict[str, str]:
    """Looks up an order by its number."""


@tool(approval=lambda order, cents: cents > 2000, transaction=True)
async def refund(connection: Connection, order: str, cents: int) -> str:
    """Pays money back to the customer of an order."""


agent = Agent(
    ClaudeModel(),
    "You answer customers of a shop.",
    [find_order, refund],
    budget=Budget(turns=20, dollars=0.50, price=Price(input=..., output=...)),
)


@app.workflow
async def answer(ctx: Context, message: str) -> str:
    return (await agent.run(ctx, message)).text
```

Each call of the model and of a tool is a step, so what is finished is never paid for again. A call that a crash cuts off is
made again and may be billed twice, which the budget takes into account. Budgets are counted from the recorded calls and hold
across crashes. The size of the next request is an estimate, so a budget can be exceeded by a little. A tool can need
approval, always or depending on its arguments.

`ClaudeModel` uses the official Anthropic SDK (`pip install '.[agents]'`), the key in `ANTHROPIC_API_KEY` and the model in
`HOLDFAST_MODEL`, by default `claude-sonnet-5-6`. **I have not tried it with real calls.** It is tested with the real SDK and a
stubbed network. `ScriptedModel` plays back fixed replies, for tests and for the demo. Prices are yours to fill in, since they
change. The rest of Holdfast does not need any of this.

## Dashboard

`holdfast dashboard` shows every run step by step: input, output, attempts, errors, waiting times, and which worker held it
when. You can approve, cancel, and retry from the failed step.

It listens on 127.0.0.1 and asks for a token, which it makes up and prints unless you set `HOLDFAST_TOKEN`. There is one token and
no accounts, so names on decisions are what people typed. To reach it from elsewhere, put it behind a proxy with HTTPS and
name the host with `--hostname`. Fields such as `password`, `token` and `card_number` are hidden, and `--redact email,phone` hides
more. That goes by the names of fields. It does not find secrets inside of texts.

## Numbers

`python -m bench`, on 2 virtual cores (Intel Xeon, 2.1 GHz) that the client, the workers and PostgreSQL 16 share. The
server has its default settings, so commits wait for the disk. All steps do nothing.

| | three runs |
| --- | ---: |
| for comparison: one `INSERT` with its commit | 0.12 to 0.20 ms |
| a step, one after the other | 1.1 to 2.0 ms |
| a transactional step | 1.1 to 3.0 ms |
| a step, ten side by side in one run | 0.4 to 0.6 ms |
| start an empty run and get its result | 2.6 to 4.2 ms |
| signal a waiting run and get its result | 3.2 to 5.9 ms |
| continue a run with 1,000 finished steps | 35 to 55 ms |
| continue a run with 5,000 finished steps | 165 to 243 ms |
| runs of 3 steps, 1 worker process | 250 to 449 runs/s |
| runs of 3 steps, 2 worker processes | 319 to 589 runs/s |
| runs of 3 steps, 4 worker processes | 310 to 556 runs/s |

The machine is shared with other work, hence the spread. More than two workers do not help on two cores.

What this does not show: a network between worker and database, which adds two round trips to each step. A slower disk: a
commit takes well under a millisecond here, and each step waits for one. Large payloads, or a server with more cores. The
whole history is read each time a run is continued, which is what the rows with finished steps measure. I have not
measured other systems.

## When to use something else

- [Temporal](https://temporal.io): several languages, long histories, proven at very large scale. You run a cluster or buy it as
  a service. Choose it if durable workflows are the core of a platform.
- [DBOS](https://github.com/dbos-inc/dbos-transact-py): the closest relative, a mature library on PostgreSQL with the same idea of
  committing state and data together. Choose it if you want something established today.
- [Restate](https://restate.dev): a single binary with its own log, low latency, and handlers in many languages.
- [Inngest](https://www.inngest.com) and [Hatchet](https://hatchet.run): event-driven functions and task queues with a hosted
  service and a polished interface.
- [Celery](https://docs.celeryq.dev) or [Procrastinate](https://procrastinate.readthedocs.io): if each job is one step, you
  need a task queue and not this.

Holdfast is small enough to read in an afternoon, needs no server of its own, and treats approvals and agents as first-class.
It is also new, and nobody uses it in production.

## Limits

- PostgreSQL only. Workers need direct connections, or a pooler in session mode, for notifications. Without them, everything still
  works with a delay of up to a second. In transaction mode, pass `statement_cache_size=0`.
- An `async` step must not block the event loop, or the worker cannot extend its lease. Use an ordinary function for blocking
  work, which runs in a thread.
- Python cannot stop a thread. If one exceeds its time limit, the next attempt starts while it is still running.
- A run is best kept below a few thousand steps. Payloads are limited to 4 MB each.
- Cancelling stops a run where it is. It does not run any clean-up code.
- After a retry, steps that ran after the failure are dropped from the history, but what they did is not undone.
- Tested on Linux with PostgreSQL 16. Payloads are stored as they are, so protect the database accordingly.

## Development

```sh
uv sync --all-extras
export HOLDFAST_TEST_DSN=postgresql://postgres@127.0.0.1:5432/postgres   # the tests create their own databases there
uv run pytest
uv run python -m crash --seconds 60     # needs the programs of a PostgreSQL server, such as initdb
uv run mypy && uv run ruff check .
cd web && npm ci && npm test && npm run build    # the result is committed, so users need no Node
```

`uv run playwright install chromium` once, for the test of the dashboard in a browser.

MIT licensed.
