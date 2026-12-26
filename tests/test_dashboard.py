import contextlib
import json
from collections.abc import AsyncIterator
from typing import Any
from uuid import uuid4

import httpx2
import pytest

from holdfast import NEVER, Context, RunFailed, StepError, step
from holdfast.dashboard import dashboard
from holdfast.dashboard.redact import HIDDEN, Redactor

from .conftest import Rig

TOKEN = "a-token-for-the-tests"
HOME = "http://127.0.0.1:9450"
Browser = httpx2.AsyncClient


@pytest.fixture
async def stranger(rig: Rig) -> AsyncIterator[Browser]:
    app = dashboard(rig.holdfast, TOKEN, redact=("email", "password"))
    async with httpx2.AsyncClient(transport=httpx2.ASGITransport(app), base_url=HOME) as browser:
        yield browser


@pytest.fixture
async def browser(stranger: Browser) -> Browser:
    """Signed in, on a page of the dashboard."""
    stranger.headers["origin"] = HOME
    answer = await stranger.post("/api/session", json={"token": TOKEN})
    assert answer.status_code == 200
    cookie = answer.headers["set-cookie"].lower()
    assert "httponly" in cookie
    assert "samesite=strict" in cookie
    assert TOKEN not in cookie
    return stranger


async def test_strangers_see_nothing(rig: Rig, stranger: Browser) -> None:
    for path in ("overview", "runs", f"runs/{uuid4()}"):
        assert (await stranger.get(f"/api/{path}")).status_code == 401
        wrong = {"authorization": "Bearer something-else"}
        assert (await stranger.get(f"/api/{path}", headers=wrong)).status_code == 401
    assert (await stranger.post(f"/api/runs/{uuid4()}/cancel", json={})).status_code == 401
    answer = await stranger.post("/api/session", json={"token": "guess"}, headers={"origin": HOME})
    assert answer.status_code == 401
    assert (
        await stranger.get("/api/overview", headers={"authorization": f"Bearer {TOKEN}"})
    ).status_code == 200  # For scripts.
    with pytest.raises(ValueError, match="16 characters"):
        dashboard(rig.holdfast, "short")


@pytest.mark.parametrize("origin", ["http://evil.example", "http://127.0.0.1:8000", "null", None])
async def test_other_sites_cannot_use_the_cookie(rig: Rig, browser: Browser, origin: str | None) -> None:
    @rig.app.workflow
    async def flow(ctx: Context) -> None: ...

    run = await rig.holdfast.start(flow())
    del browser.headers["origin"]
    headers = {} if origin is None else {"origin": origin}
    answer = await browser.post(f"/api/runs/{run.id}/cancel", json={}, headers=headers)
    assert answer.status_code == 403
    form = {"content-type": "application/x-www-form-urlencoded", "origin": HOME}
    assert (await browser.post(f"/api/runs/{run.id}/cancel", content="{}", headers=form)).status_code == 415
    assert await run.status() == "queued"


async def test_other_host_names_are_refused(browser: Browser) -> None:
    assert (await browser.get("/api/overview", headers={"host": "evil.example"})).status_code == 400
    page = await browser.get("/")
    assert "script-src 'self'" in page.headers["content-security-policy"]
    assert page.headers["x-content-type-options"] == "nosniff"


async def test_shows_a_run_step_by_step_without_its_secrets(rig: Rig, browser: Browser) -> None:
    @step(retry=NEVER)
    async def sign_up(user: dict[str, Any]) -> dict[str, Any]:
        return {**user, "profile": {"Email": user["email"], "note": "<script>\0\ud800"}}

    @step(retry=NEVER)
    async def fail() -> None:
        raise ValueError("no")

    @rig.app.workflow
    async def flow(ctx: Context, user: dict[str, Any]) -> str:
        await ctx.step(sign_up, user)
        with contextlib.suppress(StepError):
            await ctx.step(fail)
        return "x" * 30_000

    rig.work(name="worker-a")
    run = await rig.holdfast.start(flow({"email": "ada@example.org", "password": "hunter2"}), key="ada")
    await run.result(10)
    answer = await browser.get(f"/api/runs/{run.id}")
    assert "ada@example.org" not in answer.text
    assert "hunter2" not in answer.text
    shown = answer.json()
    signed, failed = shown["steps"]
    assert json.loads(shown["input"]["text"]) == {"user": {"email": HIDDEN, "password": HIDDEN}}
    assert json.loads(signed["output"]["text"])["profile"]["Email"] == HIDDEN
    assert "<script>" in signed["output"]["text"]
    assert shown["output"]["cut"] == 30_002 - 20_000
    assert (failed["status"], failed["error"]["type"], failed["error"]["message"]) == ("failed", "ValueError", "no")
    assert [(tenure["name"], tenure["ended"]) for tenure in shown["tenures"]] == [("worker-a", "completed")]
    again = await browser.get(f"/api/runs/{run.id}", headers={"if-none-match": answer.headers["etag"]})
    assert again.status_code == 304
    assert (await browser.get(f"/api/runs/{uuid4()}")).status_code == 404


async def test_lists_filters_and_pages(rig: Rig, browser: Browser) -> None:
    @rig.app.workflow
    async def flow(ctx: Context, n: int) -> None:
        if n % 2:
            raise ValueError

    @rig.app.workflow
    async def other(ctx: Context) -> None:
        await ctx.approval("may I")

    rig.work()
    runs = [await rig.holdfast.start(flow(n), key=f"key_{n}") for n in range(60)]
    waiting = await rig.holdfast.start(other())
    for run in runs:
        with contextlib.suppress(RunFailed):
            await run.result(10)
    await rig.until(waiting, "waiting")

    async def listed(query: str) -> list[dict[str, Any]]:
        found, after = [], ""
        while True:
            answer = (await browser.get(f"/api/runs?{query}{after}")).raise_for_status().json()
            found += answer["runs"]
            if not answer["next"]:
                return found
            after = f"&before={httpx2.QueryParams({'x': answer['next']})['x'].replace('+', '%2B')}"

    everything = await listed("")
    assert len({run["id"] for run in everything}) == 61
    assert everything[0]["id"] == str(waiting.id)
    assert everything[0]["now_kind"] == "approval"
    assert len(await listed("status=failed")) == 30
    assert len(await listed("workflow=other")) == 1
    assert [run["key"] for run in await listed("search=key_7")] == ["key_7"]
    assert [run["key"] for run in await listed("search=y_5&status=completed")] == [
        f"key_{n}" for n in range(58, 48, -2)
    ]
    assert [run["id"] for run in await listed(f"search={waiting.id}")] == [str(waiting.id)]
    assert await listed("search=%25") == []
    assert [run["id"] for run in await listed("approvals")] == [str(waiting.id)]
    for wrong in ("status=odd", "before=x", "before=2026-01-01T00:00:00/x"):
        assert (await browser.get(f"/api/runs?{wrong}")).status_code == 400
    overview = (await browser.get("/api/overview")).json()
    assert overview["counts"]["failed"] == 30
    assert overview["approvals"] == 1
    assert len(overview["workers"]) == 1
    assert overview["workflows"] == ["flow", "other"]


async def test_the_overview_does_not_read_the_whole_table(rig: Rig, browser: Browser) -> None:
    await rig.sql(
        """
        INSERT INTO holdfast.runs (id, workflow, version, queue, status, input, finished_at)
        SELECT gen_random_uuid(), 'flow' || n % 3, 1, 'default', 'completed', '{}', now()
        FROM generate_series(1, 10500) n
        """
    )
    overview = (await browser.get("/api/overview")).json()
    assert (overview["counts"]["completed"], overview["counts"]["failed"], overview["most"]) == (10_000, 0, 10_000)
    assert overview["workflows"] == ["flow0", "flow1", "flow2"]


async def test_people_can_step_in(rig: Rig, browser: Browser) -> None:
    broken = [True]

    @step(retry=NEVER)
    async def pay() -> str:
        if broken[0]:
            raise ValueError("closed")
        return "paid"

    @rig.app.workflow
    async def flow(ctx: Context) -> str:
        return await ctx.step(pay) if await ctx.approval("pay") else "refused"

    rig.work()
    run = await rig.holdfast.start(flow())
    await rig.until(run, "waiting")
    url = f"/api/runs/{run.id}"
    assert (await browser.post(f"{url}/decide", json={"approved": "yes", "path": [1]})).status_code == 400
    assert (await browser.post(f"{url}/decide", json={"approved": True})).status_code == 400
    assert (await browser.post(f"{url}/decide", json={"approved": True, "path": [9]})).status_code == 404
    answer = await browser.post(f"{url}/decide", json={"approved": True, "path": [1], "by": "Ada", "note": "ok"})
    assert answer.status_code == 200
    await rig.until(run, "failed")
    assert (await browser.post(f"{url}/decide", json={"approved": True, "path": [1]})).status_code == 409
    broken[0] = False
    assert (await browser.post(f"{url}/retry", json={"by": "Bo"})).json() == {"ok": True, "dropped": []}
    assert await run.result(10) == "paid"
    assert (await browser.post(f"{url}/cancel", json={})).status_code == 409
    assert (await browser.post(f"{url}/explode", json={})).status_code == 404
    actions = (await browser.get(url)).json()["actions"]
    assert [(action["kind"], action["actor"]) for action in actions] == [("approve", "Ada"), ("retry", "Bo")]


@pytest.mark.parametrize("content", ["", "[]", "{", "[" * 10_000, "x" * 30_000])
async def test_malformed_requests_are_refused(browser: Browser, content: str) -> None:
    headers = {"content-type": "application/json"}
    answer = await browser.post(f"/api/runs/{uuid4()}/cancel", content=content, headers=headers)
    assert answer.status_code in (400, 413)


def test_redaction_goes_by_the_name_of_the_field() -> None:
    redactor = Redactor(["api_key"])
    value = {"apiKey": 1, "API-Key": [2], "list": [{"api_key": {"a": 3}}], "api_key_id": 4, "api key": None}
    assert redactor.clean(value) == {
        "apiKey": HIDDEN,
        "API-Key": HIDDEN,
        "list": [{"api_key": HIDDEN}],
        "api_key_id": 4,
        "api key": None,
    }
    deep: Any = {"api_key": "secret"}
    for _ in range(100):
        deep = [deep]
    assert "secret" not in json.dumps(redactor.clean(deep))
