"""The command line, run as a user would."""

import asyncio
import os
import re
import signal
import sys
import textwrap
from pathlib import Path

import httpx2

from .conftest import Rig


async def cli(rig: Rig, *arguments: str, cwd: Path | None = None) -> tuple[int, str]:
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "holdfast", *arguments, cwd=cwd,
        env={**os.environ, "DATABASE_URL": rig.holdfast.database.dsn},
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
    )  # fmt: skip
    output, _ = await asyncio.wait_for(process.communicate(), 60)
    return process.returncode or 0, output.decode()


async def test_the_demo_shows_what_ran_once_and_what_ran_twice(rig: Rig) -> None:
    code, output = await cli(rig, "demo")
    assert code == 0, output
    counts = dict(re.findall(r"^  (\w+) +(once|TWICE) +on", output, re.MULTILINE))
    assert counts.pop("send_transfer") == "TWICE"
    assert counts == dict.fromkeys(
        ["load_invoice", "reserve_budget", "book_payment", "mail_receipt", "archive"], "once"
    )
    assert "worker-a and then on worker-b" in output
    assert "asked 2 times and moved the money once" in output


async def test_works_with_an_app_in_the_current_folder(rig: Rig, tmp_path: Path) -> None:
    (tmp_path / "shop.py").write_text(
        textwrap.dedent("""
        from holdfast import App, Context
        app = App()

        @app.workflow
        async def greet(ctx: Context, name: str) -> dict[str, str]:
            await ctx.wait_for("go", timeout=0.01) if name == "nobody" else None
            return {"hello": name}
        """)
    )
    worker = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "holdfast", "worker", "shop", "--quiet", cwd=tmp_path,
        env={**os.environ, "DATABASE_URL": rig.holdfast.database.dsn},
    )  # fmt: skip
    try:
        code, output = await cli(rig, "start", "shop:app", "greet", '{"name": "Ada"}', "--wait", cwd=tmp_path)
        assert (code, output.splitlines()[1:]) == (0, ["{", '  "hello": "Ada"', "}"])
        code, output = await cli(rig, "start", "shop", "greet", '{"name": "nobody"}', "--wait", cwd=tmp_path)
        assert code == 1
        assert "WaitTimeout" in output
        code, output = await cli(rig, "retry", output.split()[0], cwd=tmp_path)
        assert "continues" in output
    finally:
        worker.send_signal(signal.SIGTERM)
        assert await asyncio.wait_for(worker.wait(), 30) == 0


async def test_explains_mistakes_in_one_line(rig: Rig, tmp_path: Path) -> None:
    for arguments, expected in (
        (["start", "nowhere:app", "x"], "holdfast: cannot import nowhere: No module named 'nowhere'\n"),
        (["start", "holdfast.demo:step", "x"], "holdfast: holdfast.demo:step is not a holdfast.App\n"),
        (["start", "holdfast.demo", "x"], "holdfast: there is no workflow x. This app has"),
        (["start", "holdfast.demo", "pay_invoice", "{}"], "holdfast: missing a required argument: 'number'\n"),
        (["start", "holdfast.demo", "pay_invoice", "{"], "holdfast: "),
        (["cancel", "00000000-0000-0000-0000-000000000000"], "holdfast: there is no run"),
        (["migrate", "--database", "postgresql://127.0.0.1:1/x"], "cannot use the database"),
    ):
        code, output = await cli(rig, *arguments, cwd=tmp_path)
        assert code == 1
        assert expected in output
        assert "Traceback" not in output


async def test_dev_runs_everything_in_one_process(rig: Rig) -> None:
    port = 9460
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "holdfast", "dev", "--port", str(port),
        env={**os.environ, "DATABASE_URL": rig.holdfast.database.dsn, "PYTHONUNBUFFERED": "1"},
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
    )  # fmt: skip
    assert process.stdout is not None
    try:
        async with asyncio.timeout(30):
            while b"Dashboard" not in (line := await process.stdout.readline()):
                assert line
        address, token = line.decode().split()[1].split("#token=")
        async with httpx2.AsyncClient(base_url=address, headers={"authorization": f"Bearer {token}"}) as browser:
            async with asyncio.timeout(30):  # The agent asks a person, the import fails, the payment waits.
                while True:
                    try:
                        counts = (await browser.get("/api/overview")).json()["counts"]
                        if (counts["waiting"], counts["failed"]) == (2, 1):
                            break
                    except httpx2.ConnectError:
                        pass
                    await asyncio.sleep(0.1)
    finally:
        process.send_signal(signal.SIGINT)
        assert await asyncio.wait_for(process.wait(), 30) == 0


async def test_the_example_from_the_readme_runs(rig: Rig) -> None:
    example = Path(__file__).parents[1] / "examples" / "shop.py"
    for _ in range(2):  # The second time, the key finds the run of the first.
        process = await asyncio.create_subprocess_exec(
            sys.executable, str(example),
            env={**os.environ, "DATABASE_URL": rig.holdfast.database.dsn}, stdout=asyncio.subprocess.PIPE,
        )  # fmt: skip
        output, _ = await asyncio.wait_for(process.communicate(), 30)
        assert output == b"refunded\n"
    assert await rig.value("SELECT count(*) FROM holdfast_example_refunds") == 1
