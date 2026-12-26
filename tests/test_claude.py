"""The adapter, with the real SDK and a stubbed network. No real call has been made with it."""

import json
import subprocess
import sys
from collections.abc import Callable
from typing import Any

import anthropic
import httpx2
import pytest

from holdfast import Context, Permanent, RetryAfter
from holdfast.agent import Agent, Answer, Reply, Request, tool
from holdfast.claude import DEFAULT_MODEL, ClaudeModel

from .conftest import Rig


def client(answer: Callable[[httpx2.Request], httpx2.Response]) -> anthropic.AsyncAnthropic:
    http = httpx2.AsyncClient(transport=httpx2.MockTransport(answer))
    return anthropic.AsyncAnthropic(api_key="test", max_retries=0, http_client=http)


def message(*content: dict[str, Any], stop_reason: str = "end_turn") -> httpx2.Response:
    usage = {"input_tokens": 10, "output_tokens": 5, "cache_read_input_tokens": 100, "cache_creation_input_tokens": 7}
    return httpx2.Response(
        200,
        json={
            "id": "msg_1", "type": "message", "role": "assistant", "model": "claude-test", "content": list(content),
            "stop_reason": stop_reason, "stop_sequence": None, "usage": usage,
        },
    )  # fmt: skip


async def ask(answer: Callable[[httpx2.Request], httpx2.Response], **options: Any) -> Reply:
    request = Request("Be brief.", options.pop("tools", []), [{"role": "user", "content": "Hi"}], 50)
    return await ClaudeModel(client=client(answer), **options).reply(request)


async def test_sends_what_the_api_expects_and_reads_the_reply(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HOLDFAST_MODEL", raising=False)
    sent: list[dict[str, Any]] = []

    def answer(request: httpx2.Request) -> httpx2.Response:
        assert request.url.path == "/v1/messages"
        sent.append(json.loads(request.content))
        return message(
            {"type": "thinking", "thinking": "Hm.", "signature": "abc"},
            {"type": "text", "text": "Hello."},
            {"type": "tool_use", "id": "t1", "name": "add", "input": {"a": 1}},
            stop_reason="tool_use",
        )

    reply = await ask(answer)
    assert sent == [
        {
            "model": DEFAULT_MODEL,
            "max_tokens": 50,
            "system": "Be brief.",
            "messages": [{"role": "user", "content": "Hi"}],
            "cache_control": {"type": "ephemeral"},
        }
    ]
    assert reply.stop_reason == "tool_use"
    assert reply.content[0] == {"type": "thinking", "thinking": "Hm.", "signature": "abc"}
    assert (reply.usage.context, reply.usage.output_tokens, reply.usage.cache_write_tokens) == (117, 5, 7)
    monkeypatch.setenv("HOLDFAST_MODEL", "another-model")
    await ask(answer)
    assert sent[-1]["model"] == "another-model"


@pytest.mark.parametrize(
    ("status", "headers", "expected"),
    [
        (400, {}, Permanent),
        (401, {}, Permanent),
        (429, {"retry-after": "7"}, RetryAfter),
        (429, {}, ConnectionError),
        (529, {}, ConnectionError),
        (500, {}, ConnectionError),
    ],
)
async def test_knows_which_errors_may_go_away(status: int, headers: dict[str, str], expected: type[Exception]) -> None:
    error = {"type": "error", "error": {"type": "some_error", "message": "no luck"}}
    with pytest.raises(expected, match="no luck") as caught:
        await ask(lambda request: httpx2.Response(status, headers=headers, json=error))
    if isinstance(caught.value, RetryAfter):
        assert caught.value.seconds == 7


async def test_a_whole_conversation(rig: Rig) -> None:
    @tool
    def weather(city: str) -> str:
        """Tells the weather."""
        return f"rain in {city}"

    seen: list[Any] = []

    def answer(request: httpx2.Request) -> httpx2.Response:
        body = json.loads(request.content)
        seen.append(body)
        if len(seen) == 1:
            error = {"type": "overloaded_error", "message": "busy"}
            return httpx2.Response(529, json={"type": "error", "error": error})
        if len(body["messages"]) == 1:
            call = {"type": "tool_use", "id": "t1", "name": "weather", "input": {"city": "Bern"}}
            return message(call, stop_reason="tool_use")
        return message({"type": "text", "text": "Take an umbrella."})

    agent = Agent(ClaudeModel(client=client(answer)), tools=[weather])

    @rig.app.workflow
    async def talk(ctx: Context) -> Answer:
        return await agent.run(ctx, "What about Bern?")

    rig.work()
    result = await (await rig.holdfast.start(talk())).result(20)
    assert (result.text, result.turns, result.usage.total) == ("Take an umbrella.", 2, 244)
    assert seen[-1]["messages"][1]["content"][0]["name"] == "weather"
    assert seen[-1]["messages"][2]["content"] == [
        {"type": "tool_result", "tool_use_id": "t1", "content": "rain in Bern", "is_error": False}
    ]


def test_the_core_does_not_need_the_sdk() -> None:
    code = "import sys, holdfast, holdfast.agent, holdfast.cli, holdfast.demo; sys.exit('anthropic' in sys.modules)"
    assert subprocess.run([sys.executable, "-c", code], check=False).returncode == 0
