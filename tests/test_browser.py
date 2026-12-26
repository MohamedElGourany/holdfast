"""The built page in a real browser, against a real server."""

import asyncio
import re
from collections.abc import AsyncIterator

import pytest
import uvicorn
from playwright.async_api import Browser, Error, Page, async_playwright, expect

from holdfast import Context, Holdfast, demo
from holdfast.dashboard import dashboard

from .conftest import Rig

PORT = 9461
HOME = f"http://127.0.0.1:{PORT}"
TOKEN = "a-token-for-the-tests"


@pytest.fixture
async def chromium() -> AsyncIterator[Browser]:
    async with async_playwright() as playwright:
        try:
            browser = await playwright.chromium.launch()
        except Error as error:
            if "Executable doesn't exist" not in str(error):
                raise
            pytest.skip("Chromium is missing. Run `playwright install chromium`.")
        yield browser
        await browser.close()


@pytest.fixture
async def site(rig: Rig) -> AsyncIterator[None]:
    async with Holdfast(rig.holdfast.database.dsn) as holdfast:
        config = uvicorn.Config(dashboard(holdfast, TOKEN), host="127.0.0.1", port=PORT, log_level="error")
        server = uvicorn.Server(config)
        serving = asyncio.create_task(server._serve())
        while not server.started:
            await asyncio.sleep(0.01)
        yield
        server.should_exit = True
        await serving


async def open_page(chromium: Browser, width: int = 1200) -> tuple[Page, list[str]]:
    context = await chromium.new_context(viewport={"width": width, "height": 800})
    page, problems = await context.new_page(), list[str]()
    page.on("pageerror", lambda error: problems.append(str(error)))
    page.on("console", lambda m: problems.append(m.text) if m.type == "error" and "401" not in m.text else None)
    return page, problems


@pytest.mark.parametrize("width", [1200, 390])
async def test_a_person_signs_in_approves_and_retries(rig: Rig, site: None, chromium: Browser, width: int) -> None:
    await demo.start_examples(rig.holdfast)
    rig.work(demo.app, name="worker-1")
    page, problems = await open_page(chromium, width)

    await page.goto(HOME)
    await page.get_by_label("Token").fill("wrong")
    await page.get_by_role("button", name="Sign in").click()
    await expect(page.get_by_role("alert")).to_have_text("This token is not valid.")
    await page.goto(f"{HOME}/#token={TOKEN}")
    await page.reload()
    await expect(page.get_by_role("link", name="Needs a decision 2")).to_be_visible(timeout=10_000)
    assert "token" not in page.url

    await page.get_by_role("link", name="answer_customer").click()
    await expect(page.get_by_role("heading", name="Approve “refund”?")).to_be_visible()
    await expect(page.locator(".question pre")).to_contain_text('"cents": 4900')
    await page.get_by_label("Your name").fill("Ada")
    await page.get_by_role("button", name="Approve").focus()
    await page.keyboard.press("Enter")
    await expect(page.locator(".title .status")).to_have_text("Completed", timeout=10_000)
    await expect(page.get_by_text("Ada approved")).to_be_visible()

    await page.get_by_role("link", name="All runs").click()
    await page.get_by_role("link", name=re.compile("^Failed")).click()
    await page.get_by_role("link", name="update_catalog").click()
    await expect(page.locator(".trouble").first).to_contain_text("answered with status 503")
    await page.get_by_role("button", name="Retry from the failed step").click()
    await expect(page.locator(".title .status")).to_have_text("Completed", timeout=10_000)
    await page.get_by_role("button", name=re.compile("import_prices")).click()
    await expect(page.locator(".attempts li")).to_have_count(3)

    assert not await page.evaluate("document.documentElement.scrollWidth > innerWidth")
    assert problems == []


async def test_payloads_are_shown_as_text(rig: Rig, site: None, chromium: Browser) -> None:
    nasty = "<img src=x onerror=\"document.title='broken'\"><script>document.title='broken'</script>"

    @rig.app.workflow(name=nasty)
    async def flow(ctx: Context, value: str) -> str:
        await ctx.approval(value, {value: value})
        return value

    rig.work(name=nasty)
    run = await rig.holdfast.start(flow(nasty), key=nasty)
    await rig.until(run, "waiting")
    page, problems = await open_page(chromium)
    await page.goto(f"{HOME}/runs/{run.id}#token={TOKEN}")
    await page.reload()
    await expect(page.get_by_role("heading", level=1)).to_have_text(nasty)
    await expect(page.locator(".question pre")).to_contain_text("onerror")
    await page.goto(HOME)
    await expect(page.locator(".log .key")).to_have_text(nasty)
    assert await page.title() == "Runs | Holdfast"
    assert await page.locator("img, script:not([src])").count() == 0
    assert problems == []
