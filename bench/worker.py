"""A worker process for the throughput test."""

import asyncio
import logging
import signal
import sys

from holdfast import Holdfast, Worker

from .flows import app


async def main() -> None:
    logging.basicConfig(level=logging.ERROR)
    async with Holdfast(sys.argv[1], pool_size=10) as holdfast:
        worker = Worker(holdfast, app, slots=20)
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, worker.stop)
        await worker.run()


asyncio.run(main())
