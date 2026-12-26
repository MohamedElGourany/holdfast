"""python -m crash --runs 300 --seconds 120

Runs many workflows on several worker processes and breaks things at random until the time is up or the work is done.
Then it lets everything finish and checks what must be true no matter what happened. Ends with status 1 if something is
not.
"""

import argparse
import asyncio
import contextlib
import json
import os
import random
import re
import signal
import sys
import time
from collections import Counter
from collections.abc import Awaitable, Callable
from typing import Literal
from uuid import UUID

import asyncpg

from holdfast import Holdfast

from .cluster import Cluster
from .flows import BOOKINGS, LEDGER, STEPS_PER_ORDER, WORLD, expected, order

LEASE = 1.5


def _send(process: asyncio.subprocess.Process, number: signal.Signals) -> None:
    with contextlib.suppress(ProcessLookupError):  # Workers also die by themselves, at any moment.
        process.send_signal(number)


class Chaos:
    def __init__(self, cluster: Cluster, workers: int, dice: random.Random) -> None:
        self.cluster = cluster
        self.count: Counter[str] = Counter()
        self._size = workers
        self._dice = dice
        self._workers: dict[int, asyncio.subprocess.Process] = {}
        self._frozen: set[int] = set()
        self._tasks: set[asyncio.Task[None]] = set()
        self.calm = False

    async def keep_workers(self) -> None:
        """Starts a new worker for each one that died."""
        while True:
            for pid, process in list(self._workers.items()):
                if process.returncode is not None:
                    del self._workers[pid]
                    if process.returncode == -signal.SIGKILL:
                        self.count["workers killed"] += 1
                    elif not self.calm:
                        self.count[f"workers that ended by themselves ({process.returncode})"] += 1
            while len(self._workers) < self._size:
                chances = [] if self.calm else ["--die", "0.0015", "--freeze", "0.003"]
                process = await asyncio.create_subprocess_exec(
                    sys.executable, "-m", "crash.worker", self.cluster.dsn("holdfast"), "--lease", str(LEASE), *chances,
                    stdout=asyncio.subprocess.PIPE, env={**os.environ, "CRASH_WORLD": self.cluster.dsn("world")},
                )  # fmt: skip
                self._workers[process.pid] = process
                self._spawn(self._watch_output(process))
            await asyncio.sleep(0.1)

    def _spawn(self, work: object) -> None:
        task: asyncio.Task[None] = asyncio.create_task(work)  # type: ignore[arg-type]
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _watch_output(self, process: asyncio.subprocess.Process) -> None:
        """Wakes up a worker that froze itself, long after its lease has run out."""
        assert process.stdout is not None
        async for line in process.stdout:
            if line.startswith(b"frozen"):
                self.count["workers frozen past their lease"] += 1
                self._frozen.add(process.pid)
                self._spawn(self._wake(process))

    async def _wake(self, process: asyncio.subprocess.Process) -> None:
        await asyncio.sleep(LEASE * self._dice.uniform(1.1, 2.5))
        self._frozen.discard(process.pid)
        _send(process, signal.SIGCONT)

    async def break_things(self, seconds: float, idle: Callable[[], Awaitable[bool]]) -> None:
        end = time.monotonic() + seconds
        acts = [self._kill, self._freeze, self._cut_connections, self._restart_server]
        while (
            time.monotonic() < end and not await idle()
        ):  # Killing idle workers would only make the numbers look good.
            await asyncio.sleep(self._dice.expovariate(1 / 0.4))
            [act] = self._dice.choices(acts, weights=[12, 4, 8, 1])
            await act()

    def _victim(self) -> asyncio.subprocess.Process | None:
        awake = [p for pid, p in self._workers.items() if pid not in self._frozen and p.returncode is None]
        return self._dice.choice(awake) if awake else None

    async def _kill(self) -> None:
        if victim := self._victim():
            _send(victim, signal.SIGKILL)

    async def _freeze(self) -> None:
        if victim := self._victim():
            _send(victim, signal.SIGSTOP)
            self.count["workers frozen past their lease"] += 1
            self._frozen.add(victim.pid)
            self._spawn(self._wake(victim))

    async def _cut_connections(self) -> None:
        try:
            connection = await asyncpg.connect(self.cluster.dsn("holdfast"), timeout=5)
            cut = await connection.fetchval(
                """
                SELECT count(pg_terminate_backend(pid)) FROM (
                    SELECT pid FROM pg_stat_activity WHERE application_name = 'holdfast' ORDER BY random() LIMIT 3
                ) chosen
                """
            )
            await connection.close()
            self.count["connections cut"] += cut
        except (OSError, asyncpg.PostgresConnectionError, asyncpg.CannotConnectNowError):
            pass  # The server is just restarting.

    async def _restart_server(self) -> None:
        mode: Literal["fast", "immediate"] = "fast" if self._dice.random() < 0.5 else "immediate"
        await asyncio.to_thread(self.cluster.restart, mode)
        self.count[f"server restarts ({mode})"] += 1

    async def stop(self) -> None:
        for process in self._workers.values():
            _send(process, signal.SIGTERM)
        for process in self._workers.values():
            await process.wait()


async def send_signals(holdfast: Holdfast, runs: dict[UUID, int], dice: random.Random) -> None:
    """Some arrive before the workflow asks, some while it waits."""
    for run_id in dice.sample(list(runs), len(runs)):
        await holdfast.signal(run_id, "go", runs[run_id])
        await asyncio.sleep(dice.uniform(0, 0.1))


async def open_runs(holdfast: Holdfast) -> int:
    sql = "SELECT count(*) FROM holdfast.runs WHERE finished_at IS NULL AND parent_id IS NULL"
    return int(await holdfast.database.run(lambda connection: connection.fetchval(sql)))


async def check(cluster: Cluster, runs: dict[UUID, int]) -> list[str]:
    """Returns what is wrong."""
    problems = []
    inside, outside = [await asyncpg.connect(cluster.dsn(name)) for name in ("holdfast", "world")]

    async def nothing(what: str, connection: "asyncpg.Connection[asyncpg.Record]", sql: str) -> None:
        rows = await connection.fetch(sql)
        print(f"  {'ok ' if not rows else 'BAD'} {what}")
        if rows:
            problems.append(f"{what}: {len(rows)}, for example {dict(rows[0])}")

    await nothing(
        "every run completed", inside, "SELECT id, status, error FROM holdfast.runs WHERE status <> 'completed'"
    )
    rows = await inside.fetch("SELECT id, output FROM holdfast.runs WHERE workflow = 'order'")
    wrong = [row for row in rows if json.loads(row["output"] or "null") != expected(runs[row["id"]])]
    print(f"  {'ok ' if not wrong and len(rows) == len(runs) else 'BAD'} every result is the one of an undisturbed run")
    problems += [f"wrong result: {dict(row)}" for row in wrong[:3]]
    await nothing(
        "every step was completed exactly once", inside,
        "SELECT run_id, path, count(*) FROM completions GROUP BY 1, 2 HAVING count(*) <> 1",
    )  # fmt: skip
    await nothing(
        "and never by a worker that had lost the run", inside, "SELECT * FROM completions WHERE fence <> run_fence"
    )
    count = await inside.fetchval("SELECT count(*) FROM holdfast.steps")
    if count != len(runs) * STEPS_PER_ORDER:
        problems.append(f"{count} steps in the history instead of {len(runs) * STEPS_PER_ORDER}")
    await nothing(
        "every transactional effect happened exactly once", inside,
        f"""
        SELECT coalesce(r.parent_id, r.id), array_agg(l.entry ORDER BY l.entry) FROM ledger l
        JOIN holdfast.runs r ON r.id = l.run_id GROUP BY 1 HAVING array_agg(l.entry ORDER BY l.entry) <> ARRAY{BOOKINGS}
        """,
    )  # fmt: skip
    finished = {
        (row["run_id"], ".".join(map(str, row["path"]))): row["attempt"]
        for row in await inside.fetch("SELECT run_id, path, attempt FROM holdfast.steps")
    }
    executions = await outside.fetch("SELECT run_id, step, attempt FROM executions")
    late = [row for row in executions if row["attempt"] > finished[row["run_id"], row["step"]]]
    print(f"  {'ok ' if not late else 'BAD'} no step was started again after it had completed")
    problems += [f"started after it had completed: {dict(row)}" for row in late[:3]]
    payments = await outside.fetchval("SELECT count(*) FROM payments")
    print(f"  {'ok ' if payments == len(runs) else 'BAD'} one payment for each order")
    if payments != len(runs):
        problems.append(f"{payments} payments for {len(runs)} orders")

    calls = await outside.fetchval("SELECT count(*) FROM payment_calls")
    lost, refused = await inside.fetchrow(
        "SELECT count(*) FILTER (WHERE ended = 'lost'), sum(refused) FROM holdfast.tenures"
    )  # type: ignore[misc]
    distinct = len({(row["run_id"], row["step"]) for row in executions})
    print(f"\n{len(runs)} orders with {count:,} steps")
    print(f"  {lost:,} times a run was taken over from a lost worker")
    print(f"  {refused:,} writes of woken workers were refused")
    print(f"  {len(executions) - distinct:,} of {len(executions):,} step executions were repeats")
    print(f"  {calls - payments} payments were requested twice and recognised by their key")
    if refused == 0:
        problems.append("no write was ever refused, so this run says nothing about woken workers")
    for connection in (inside, outside):
        await connection.close()
    return problems


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--runs", type=int, default=300)
    parser.add_argument("--seconds", type=float, default=60, help="how long to break things")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--port", type=int, default=9491, help="for a PostgreSQL server that is made for this")
    parser.add_argument("--seed", type=int, default=None)
    options = parser.parse_args()
    seed = options.seed if options.seed is not None else random.randrange(10**6)
    dice = random.Random(seed)
    print(f"seed {seed} (decides what is broken, though not at which moment of the program)")

    cluster = Cluster(options.port)
    try:
        return await run(cluster, options.runs, options.seconds, options.workers, dice)
    finally:
        cluster.remove()


async def run(cluster: Cluster, count: int, seconds: float, workers: int, dice: random.Random) -> int:
    server = await asyncpg.connect(cluster.dsn("postgres"))
    for name in ("holdfast", "world"):
        await server.execute(f"CREATE DATABASE {name}")
    await server.close()
    world = await asyncpg.connect(cluster.dsn("world"))
    await world.execute(WORLD)
    await world.close()
    async with Holdfast(cluster.dsn("holdfast")) as holdfast:
        await holdfast.migrate()
        async with holdfast.database.connection() as connection:
            await connection.execute(LEDGER)
        runs = {(await holdfast.start(order(number), key=str(number))).id: number for number in range(count)}
        chaos = Chaos(cluster, workers, dice)
        started = time.monotonic()

        async def idle() -> bool:
            return await open_runs(holdfast) == 0

        keeper = asyncio.create_task(chaos.keep_workers())
        sender = asyncio.create_task(send_signals(holdfast, runs, dice))
        try:
            await chaos.break_things(seconds, idle)
            chaos.calm = True
            left = await open_runs(holdfast)
            print(f"\nbroken in {time.monotonic() - started:.0f} seconds, with {left} orders still open at the end:")
            await asyncio.wait_for(sender, 120)
            deadline = time.monotonic() + 120
            while await open_runs(holdfast) and time.monotonic() < deadline:
                await asyncio.sleep(0.5)
        finally:
            keeper.cancel()
            await asyncio.wait([keeper])
            await chaos.stop()
    for what, number in sorted(chaos.count.items()):
        print(f"  {number:4} {re.sub('^workers killed$', 'workers killed with SIGKILL', what)}")
    print("\nafterwards:")
    problems = await check(cluster, runs)
    for problem in problems:
        print(f"\nPROBLEM: {problem}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
