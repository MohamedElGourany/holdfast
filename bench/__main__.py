"""python -m bench

Measures what Holdfast itself costs, on a PostgreSQL server that is made for this and has its default settings, so
every commit waits for the disk. All steps do nothing. Client, workers and server share this machine.
"""

import argparse
import asyncio
import os
import statistics
import sys
import time

import asyncpg

from crash.cluster import Cluster
from holdfast import Call, Holdfast, Worker

from . import flows


def line(what: str, value: str) -> None:
    print(f"| {what} | {value} |", flush=True)


async def commit_time(dsn: str) -> float:
    """What this machine needs for the smallest durable write, in milliseconds."""
    connection = await asyncpg.connect(dsn)
    await connection.execute("CREATE TABLE IF NOT EXISTS probe (n int)")
    times = []
    for n in range(500):
        started = time.perf_counter()
        await connection.execute("INSERT INTO probe VALUES ($1)", n)
        times.append(time.perf_counter() - started)
    await connection.close()
    return statistics.median(times) * 1000


async def latencies(holdfast: Holdfast) -> None:
    worker = Worker(holdfast, flows.app, slots=20)
    working = asyncio.create_task(worker.run())
    await (await holdfast.start(flows.steps(50))).result()  # Warms up connections and caches.

    async def per_step(call: Call[int], count: int) -> float:
        times = []
        for _ in range(3):
            started = time.perf_counter()
            await (await holdfast.start(call)).result()
            times.append((time.perf_counter() - started) / count * 1000)
        return statistics.median(times)

    line("a step, one after the other", f"{await per_step(flows.steps(500), 500):.2f} ms")
    line("a transactional step", f"{await per_step(flows.transactions(500), 500):.2f} ms")
    line("a step, ten side by side in one run", f"{await per_step(flows.side_by_side(500), 500):.2f} ms")

    starts, wakes = [], []
    for _ in range(100):
        started = time.perf_counter()
        await (await holdfast.start(flows.steps(0))).result()
        starts.append(time.perf_counter() - started)
        run = await holdfast.start(flows.ping())
        while await run.status() != "waiting":
            await asyncio.sleep(0.002)
        started = time.perf_counter()
        await holdfast.signal(run.id, "ping")
        await run.result()
        wakes.append(time.perf_counter() - started)
    line("start an empty run and get its result", f"{statistics.median(starts) * 1000:.1f} ms")
    line("signal a waiting run and get its result", f"{statistics.median(wakes) * 1000:.1f} ms")

    for count in (1000, 5000):
        long = await holdfast.start(flows.replay(count))
        while await long.status() != "waiting":
            await asyncio.sleep(0.05)
        started = time.perf_counter()
        await holdfast.signal(long.id, "go")
        await long.result()
        line(f"continue a run with {count:,} finished steps", f"{(time.perf_counter() - started) * 1000:.0f} ms")
    worker.stop()
    await working


async def throughput(holdfast: Holdfast, workers: int, runs: int, steps: int) -> None:
    for start in range(0, runs, 200):
        await asyncio.gather(*(holdfast.start(flows.steps(steps)) for _ in range(start, min(runs, start + 200))))
    processes = [
        await asyncio.create_subprocess_exec(
            sys.executable, "-m", "bench.worker", holdfast.database.dsn, env=dict(os.environ)
        )
        for _ in range(workers)
    ]
    async with holdfast.database.connection() as connection:
        while await connection.fetchval("SELECT count(*) FROM holdfast.runs WHERE finished_at IS NULL"):
            await asyncio.sleep(0.05)
        # From the first run that was taken to the last that ended, without the start of the processes.
        seconds = await connection.fetchval(
            "SELECT extract(epoch FROM max(finished_at) - min(started_at))::float8 FROM holdfast.runs"
        )
        await connection.execute("TRUNCATE holdfast.runs CASCADE")
    for process in processes:
        process.terminate()
        await process.wait()
    label = "1 worker process" if workers == 1 else f"{workers} worker processes"
    line(f"runs with {steps} steps, {label}", f"{runs / seconds:.0f} runs/s, {runs * steps / seconds:.0f} steps/s")


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--port", type=int, default=9493)
    parser.add_argument("--runs", type=int, default=2000)
    options = parser.parse_args()
    cluster = Cluster(options.port)
    try:
        async with Holdfast(cluster.dsn("postgres"), pool_size=20) as holdfast:
            await holdfast.migrate()
            print("| | |\n| --- | ---: |")
            line("for comparison: one INSERT with its commit", f"{await commit_time(holdfast.database.dsn):.2f} ms")
            await latencies(holdfast)
            async with holdfast.database.connection() as connection:
                await connection.execute("TRUNCATE holdfast.runs CASCADE")
            for workers in (1, 2, 4):
                await throughput(holdfast, workers, options.runs, 3)
    finally:
        cluster.remove()


asyncio.run(main())
