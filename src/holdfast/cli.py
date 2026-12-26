"""The command line."""

import argparse
import asyncio
import contextlib
import importlib
import json
import logging
import os
import secrets
import signal
import sys
from collections.abc import Callable
from datetime import timedelta
from typing import TYPE_CHECKING, Any
from uuid import UUID

import asyncpg

from . import App, Holdfast, Worker, __version__
from .errors import HoldfastError

if TYPE_CHECKING:
    import uvicorn

EXAMPLES = """\
examples:
  holdfast dev                              try it: tables, a worker, the dashboard and example workflows
  holdfast dev shop.flows:app               the same with your own app
  holdfast demo                             kill a worker in the middle of a payment, and watch another one finish it
  holdfast start shop.flows:app refund '{"order_id": "A-1"}' --key A-1
"""


def main() -> None:
    parser = _parser()
    options = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")
    if not options.database:
        parser.error("Say which database to use, with --database or in DATABASE_URL.")
    try:
        sys.exit(asyncio.run(options.run(options)) or 0)
    except KeyboardInterrupt:
        sys.exit(130)
    except (HoldfastError, ValueError, TypeError, TimeoutError) as error:
        sys.exit(f"holdfast: {error}")
    except (OSError, asyncpg.PostgresError) as error:
        sys.exit(f"holdfast: cannot use the database: {error}")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="holdfast",
        description="Durable execution for Python on nothing but PostgreSQL.",
        epilog=EXAMPLES,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--version", action="version", version=__version__)
    commands = parser.add_subparsers(required=True, metavar="command")

    def command(name: str, run: Any, help: str) -> argparse.ArgumentParser:
        added = commands.add_parser(name, help=help, description=help[0].upper() + help[1:] + ".")
        added.set_defaults(run=run)
        added.add_argument("--database", default=os.environ.get("DATABASE_URL"), metavar="URL", help="or DATABASE_URL")
        return added

    dev = command("dev", _dev, "create the tables, and run a worker and the dashboard in one process")
    dev.add_argument("app", nargs="?", help="module:name of an App. Without it, example workflows are used")
    _worker_options(dev)
    _dashboard_options(dev)

    command("demo", _demo, "kill a worker in the middle of a payment, and watch another one finish it")
    command("migrate", _migrate, "create the tables or bring them up to date")

    worker = command("worker", _worker, "carry out runs until stopped")
    worker.add_argument("app", help="module:name of an App")
    worker.add_argument("--quiet", action="store_true", help="log errors only")
    _worker_options(worker)

    _dashboard_options(command("dashboard", _dashboard, "serve the dashboard"))

    start = command("start", _start, "start a run")
    start.add_argument("app", help="module:name of an App")
    start.add_argument("workflow", help="name of the workflow")
    start.add_argument("input", nargs="?", default="{}", help="the arguments by name, as JSON")
    start.add_argument("--key", help="start only one run for this key")
    start.add_argument("--wait", action="store_true", help="wait for the result and print it")

    for name, run, help in (("cancel", _cancel, "stop runs"), ("retry", _retry, "continue failed or cancelled runs")):
        command(name, run, help).add_argument("runs", nargs="+", type=UUID, metavar="run")

    prune = command("prune", _prune, "delete runs that ended long ago, with their history")
    prune.add_argument("--days", type=float, required=True, help="keep what ended within this many days")
    return parser


def _worker_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--queue", action="append", help="serve only this queue. May be repeated")
    parser.add_argument("--slots", type=int, default=10, help="runs at the same time (default 10)")
    parser.add_argument("--lease", type=float, default=30, help="seconds until a silent worker is given up")
    parser.add_argument("--name", help="how the dashboard calls this worker")


def _dashboard_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--host", default="127.0.0.1", help="address to listen on (default 127.0.0.1)")
    parser.add_argument("--port", type=int, default=9450)
    parser.add_argument("--hostname", action="append", default=[], help="further name under which browsers reach it")
    parser.add_argument(
        "--token", default=os.environ.get("HOLDFAST_TOKEN"), help="or HOLDFAST_TOKEN. Made up if missing"
    )
    parser.add_argument("--redact", default="", help="further fields to hide in payloads, separated by commas")


def load(reference: str) -> App:
    module, _, name = reference.partition(":")
    sys.path.insert(0, os.getcwd())
    try:
        found = getattr(importlib.import_module(module), name or "app", None)
    except ModuleNotFoundError as error:
        raise ValueError(f"cannot import {module}: {error}") from None
    if not isinstance(found, App):
        raise ValueError(f"{reference} is not a holdfast.App")
    return found


async def _migrate(options: argparse.Namespace) -> None:
    async with Holdfast(options.database) as holdfast:
        for name in await holdfast.migrate() or ["nothing, the tables are up to date"]:
            print(f"applied: {name}")


async def _demo(options: argparse.Namespace) -> int:
    from . import demo

    logging.getLogger("holdfast").setLevel(logging.ERROR)
    return await demo.run(options.database)


def _make_worker(holdfast: Holdfast, app: App, options: argparse.Namespace) -> Worker:
    worker = Worker(holdfast, app, queues=options.queue, slots=options.slots, lease=options.lease, name=options.name)
    return worker


async def _worker(options: argparse.Namespace) -> None:
    if options.quiet:
        logging.getLogger("holdfast").setLevel(logging.ERROR)
    async with Holdfast(options.database, pool_size=options.slots + 2) as holdfast:
        worker = _make_worker(holdfast, load(options.app), options)
        _on_signal(worker.stop)
        await worker.run()


def _on_signal(stop: Callable[[], None]) -> None:
    for number in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(number, stop)


def _make_server(holdfast: Holdfast, options: argparse.Namespace) -> "uvicorn.Server":
    import uvicorn

    from .dashboard import dashboard
    from .dashboard.redact import DEFAULT_FIELDS

    token = options.token or secrets.token_urlsafe(24)
    fields = [field.strip() for field in options.redact.split(",") if field.strip()]
    app = dashboard(holdfast, token, hosts=options.hostname, redact=(*DEFAULT_FIELDS, *fields))
    shown = "127.0.0.1" if options.host in ("0.0.0.0", "::") else options.host
    # The part after # stays in the browser, so the token does not end up in the log of a proxy.
    address = f"http://{shown}:{options.port}/"
    print(f"\nDashboard: {address}" + (f"#token={token}" if not options.token else "") + "\n", flush=True)

    class Server(uvicorn.Server):
        def capture_signals(self) -> contextlib.AbstractContextManager[None]:  # type: ignore[override]
            """Leaves signals to `_on_signal`. This class would raise them again when it is done."""
            return contextlib.nullcontext()

    return Server(uvicorn.Config(app, host=options.host, port=options.port, log_level="warning", server_header=False))


async def _dashboard(options: argparse.Namespace) -> None:
    async with Holdfast(options.database) as holdfast:
        await holdfast.database.check_schema()
        server = _make_server(holdfast, options)

        def stop() -> None:
            server.should_exit = True

        _on_signal(stop)
        await server.serve()


async def _dev(options: argparse.Namespace) -> None:
    async with Holdfast(options.database, pool_size=options.slots + 5) as holdfast:
        await holdfast.migrate()
        if options.app is None:
            from . import demo

            app = demo.app
            await demo.start_examples(holdfast)
        else:
            app = load(options.app)
        worker = _make_worker(holdfast, app, options)
        server = _make_server(holdfast, options)

        def stop() -> None:
            worker.stop()
            server.should_exit = True

        _on_signal(stop)
        working, serving = asyncio.create_task(worker.run()), asyncio.create_task(server.serve())
        await asyncio.wait([working, serving], return_when=asyncio.FIRST_COMPLETED)
        stop()
        await asyncio.gather(working, serving)


async def _start(options: argparse.Namespace) -> None:
    app = load(options.app)
    found = [workflow for (name, _), workflow in app.workflows.items() if name == options.workflow]
    if not found:
        known = ", ".join(sorted({name for name, _ in app.workflows}))
        raise ValueError(f"there is no workflow {options.workflow}. This app has {known}")
    workflow = max(found, key=lambda each: each.version)
    async with Holdfast(options.database) as holdfast:
        run = await holdfast.start(workflow(**workflow.arguments(options.input)), key=options.key)
        print(run.id, flush=True)  # at once, also when somebody reads it through a pipe
        if options.wait:
            await run.result()
            row = await holdfast._read_run(run.id)
            print(json.dumps(json.loads(row["output"]), indent=2))


async def _cancel(options: argparse.Namespace) -> None:
    async with Holdfast(options.database) as holdfast:
        for run_id in options.runs:
            await holdfast.cancel(run_id, by="command line")


async def _retry(options: argparse.Namespace) -> None:
    async with Holdfast(options.database) as holdfast:
        for run_id in options.runs:
            dropped = await holdfast.retry(run_id, by="command line")
            print(f"{run_id} continues" + (f", dropped from its history: {', '.join(dropped)}" if dropped else ""))


async def _prune(options: argparse.Namespace) -> None:
    async with Holdfast(options.database) as holdfast:
        print(f"deleted {await holdfast.prune(timedelta(days=options.days))} runs")
