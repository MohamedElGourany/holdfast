"""A worker process that can be told to die or freeze at a named moment, see `holdfast/points.py`.

python -m crash.worker <dsn> [--die-at effect:pay] [--die 0.001] [--freeze 0.001] [--lease 1.5]
"""

import argparse
import asyncio
import logging
import os
import random
import signal

from holdfast import Holdfast, Worker, points

from .flows import app


def set_trap(die_at: str | None, die: float, freeze: float) -> None:
    def reached(point: str, name: str) -> None:
        if die_at == f"{point}:{name}" or random.random() < die:
            os.kill(os.getpid(), signal.SIGKILL)
        if random.random() < freeze:
            print(f"frozen at {point}", flush=True)
            os.kill(os.getpid(), signal.SIGSTOP)  # Whoever watches this process wakes it up after a while.

    points.hook = reached


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("dsn")
    parser.add_argument("--die-at")
    parser.add_argument("--die", type=float, default=0)
    parser.add_argument("--freeze", type=float, default=0)
    parser.add_argument("--lease", type=float, default=1.5)
    parser.add_argument("--name")
    options = parser.parse_args()
    logging.basicConfig(level=logging.WARNING)
    logging.getLogger("holdfast").setLevel(logging.ERROR)
    set_trap(options.die_at, options.die, options.freeze)
    async with Holdfast(options.dsn, pool_size=6) as holdfast:
        worker = Worker(holdfast, app, slots=8, lease=options.lease, poll=0.2, max_losses=1000, name=options.name)
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, worker.stop)
        await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
