import asyncio
import json
from typing import Any

import pytest

from holdfast import Connection, Context, current_step, points
from holdfast.agent import Agent, Answer, Budget, Price, Reply, Request, ScriptedModel, Usage, say, tool, use

from .conftest import Rig


class Spy:
    """Passes requests on and keeps them."""

    def __init__(self, *replies: list[dict[str, Any]]) -> None:
        self.script = ScriptedModel(replies)
        self.requests: list[Request] = []

    async def reply(self, request: Request) -> Reply:
        self.requests.append(request)
        return await self.script.reply(request)

    def results(self) -> list[dict[str, Any]]:
        """What the tools answered, as the model saw it last."""
        messages = [m["content"] for m in self.requests[-1].messages if isinstance(m["content"], list)]
        return [block for content in messages for block in content if block["type"] == "tool_result"]


async def converse(rig: Rig, agent: Agent, prompt: str = "Help.") -> Answer:
    if not rig.app.workflows:

        @rig.app.workflow
        async def talk(ctx: Context, prompt: str) -> Answer:
            return await agent.run(ctx, prompt)

        rig.work()
    [flow] = rig.app.workflows.values()
    answer: Answer = await (await rig.holdfast.start(flow(prompt))).result(20)
    return answer


@tool
async def add(a: int, b: int = 1) -> int:
    """Adds two numbers."""
    return a + b


async def test_runs_tools_and_answers(rig: Rig) -> None:
    model = Spy([say("Let me see."), use("add", a=2, b=3), use("add", a=5)], [say("5 and 6")])
    answer = await converse(rig, Agent(model, "Be brief.", [add]))
    assert (answer.text, answer.ended, answer.turns) == ("5 and 6", "answered", 2)
    assert [(r["tool_use_id"], r["content"], r["is_error"]) for r in model.results()] == [
        ("call_0_1", "5", False),
        ("call_0_2", "6", False),
    ]
    assert model.requests[0].tools == [
        {
            "name": "add",
            "description": "Adds two numbers.",
            "input_schema": {
                "type": "object",
                "properties": {"a": {"type": "integer"}, "b": {"type": "integer", "default": 1}},
                "required": ["a"],
                "additionalProperties": False,
            },
        }
    ]
    names = [row["name"] for row in await rig.sql("SELECT name FROM holdfast.steps ORDER BY path")]
    assert names == ["model", "add", "add", "model"]


async def test_mistakes_of_the_model_go_back_to_the_model(rig: Rig) -> None:
    @tool
    async def broken() -> None:
        """Always fails."""
        raise LookupError("no such thing")

    @tool
    async def long() -> str:
        """Says a lot."""
        return "x" * 30_000

    model = Spy([use("nothing"), use("add", a="many", c=1), use("broken"), use("long")], [say("Sorry.")])
    assert (await converse(rig, Agent(model, tools=[add, broken, long]))).ended == "answered"
    unknown, invalid, failed, cut = model.results()
    assert unknown["content"] == "There is no tool 'nothing'."
    assert "a: " in invalid["content"]
    assert "c: " in invalid["content"]
    assert failed["content"] == "LookupError: no such thing"
    assert [unknown["is_error"], invalid["is_error"], failed["is_error"], cut["is_error"]] == [True, True, True, False]
    assert cut["content"].endswith("[10000 more characters were cut off]")


async def test_a_person_decides_about_dangerous_calls(rig: Rig) -> None:
    @tool(approval=lambda cents: cents > 1000)
    async def refund(cents: int) -> str:
        """Pays money back."""
        rig.log.append(cents)
        return "paid"

    model = Spy([use("refund", cents=5), use("refund", cents=2000), use("refund", cents=9000)], [say("Done.")])

    @rig.app.workflow
    async def talk(ctx: Context) -> Answer:
        return await Agent(model, tools=[refund]).run(ctx, "Refund me.")

    rig.work()
    run = await rig.holdfast.start(talk())
    await rig.until(run, "waiting")
    questions = await rig.sql("SELECT path, input FROM holdfast.steps WHERE kind = 'approval' ORDER BY path")
    assert [json.loads(q["input"]) for q in questions] == [{"details": {"cents": 2000}}, {"details": {"cents": 9000}}]
    await rig.holdfast.decide(run.id, True, path=tuple(questions[0]["path"]))
    await rig.holdfast.decide(run.id, False, path=tuple(questions[1]["path"]), note="Too much.")
    assert (await run.result(10)).ended == "answered"
    assert sorted(rig.log) == [5, 2000]
    assert model.results()[2]["content"] == "A person did not approve this call. Too much."


async def test_a_tool_can_be_part_of_a_transaction(rig: Rig) -> None:
    await rig.sql("CREATE TABLE IF NOT EXISTS ledger (entry text)")
    await rig.sql("TRUNCATE ledger")

    @tool(transaction=True)
    async def book(connection: Connection, entry: str) -> None:
        """Writes to the ledger."""
        await connection.execute("INSERT INTO ledger VALUES ($1)", entry)

    model = Spy([use("book", entry="rent")], [say("Booked.")])
    assert await converse(rig, Agent(model, tools=[book]))
    assert "connection" not in json.dumps(model.requests[0].tools)
    assert await rig.value("SELECT entry FROM ledger") == "rent"


async def test_a_crash_after_a_call_does_not_pay_for_it_again(rig: Rig) -> None:
    model = Spy([use("add", a=1)], [use("add", a=2)], [say("Done.")])
    recorded = 0

    def crash(point: str, name: str) -> None:
        nonlocal recorded
        if point == "recorded":
            recorded += 1
            if recorded in (1, 2, 3):  # After the first model call, the first tool and the second model call.
                [execution] = worker._executions.values()
                execution.stop("lost")

    @rig.app.workflow
    async def talk(ctx: Context) -> Answer:
        return await Agent(model, tools=[add]).run(ctx, "Count.")

    points.hook = crash
    worker = rig.work(lease=0.6)
    run = await rig.holdfast.start(talk())
    for _ in range(3):
        before = recorded
        async with asyncio.timeout(10):
            while recorded == before:
                await asyncio.sleep(0.01)
        await asyncio.sleep(0.05)
        await rig.expire_leases()
    answer = await run.result(20)
    assert answer.ended == "answered"
    assert len(model.requests) == 3
    assert len(await rig.endings(run)) == 4


@pytest.mark.parametrize(
    ("budget", "ended"),
    [
        (Budget(turns=3), "turns"),
        (Budget(tokens=700), "tokens"),
        (Budget(dollars=0.001, price=Price(1, 5)), "dollars"),
    ],
)
async def test_a_budget_ends_an_agent_that_goes_in_circles(rig: Rig, budget: Budget, ended: str) -> None:
    model = Spy(*([use("add", a=1)] for _ in range(100)))
    answer = await converse(rig, Agent(model, tools=[add], budget=budget))
    assert (answer.ended, bool(answer)) == (ended, False)
    assert 2 <= answer.turns < 10
    if budget.tokens:
        assert answer.usage.total <= budget.tokens
    if budget.dollars:
        assert answer.dollars is not None
        assert answer.dollars <= budget.dollars


def test_the_room_for_a_reply_shrinks_with_the_budget() -> None:
    spent = Usage(400, 100)
    assert Budget().room(spent, 100, 4096) == 4096
    assert Budget(tokens=1000).room(spent, 100, 4096) == 400
    price = Price(input=1, output=10)
    assert Budget(dollars=0.0025, price=price).room(spent, 100, 4096) == 100
    with pytest.raises(ValueError, match="needs a price"):
        Budget(dollars=1)


async def test_calls_that_were_cut_off_count_against_the_budget(rig: Rig) -> None:
    class Fatal(Spy):
        async def reply(self, request: Request) -> Reply:
            reply = await super().reply(request)
            if current_step().interruptions < cuts:
                [execution] = worker._executions.values()
                execution.stop("lost")
                await asyncio.sleep(5)
            return reply

    model = Fatal([say("Finally.")])

    @rig.app.workflow
    async def talk(ctx: Context) -> Answer:
        return await Agent(model, budget=Budget(tokens=900), max_tokens=250).run(ctx, "Hi")

    worker = rig.work(lease=0.6)

    async def finish() -> Answer:
        model.requests.clear()
        run = await rig.holdfast.start(talk())
        for number in range(1, 20):
            async with asyncio.timeout(10):
                while len(model.requests) < number and await run.status() != "completed":
                    await asyncio.sleep(0.01)
            if await run.status() == "completed":
                break
            await asyncio.sleep(0.05)
            await rig.expire_leases()
        return await run.result(10)

    cuts = 2
    answer = await finish()
    once = (await model.script.reply(model.requests[0])).usage
    assert answer.usage == Usage().plus(once, times=3)
    cuts = 1000
    answer = await finish()
    assert answer.ended == "tokens"
    assert len(model.requests) == 4  # Three times 250 for the reply, and the input, fill the 900 tokens.


async def test_only_as_much_as_needed_is_recorded(rig: Rig) -> None:
    model = Spy([use("add", a=1)], [use("add", a=2)], [say("Done.")])
    await converse(rig, Agent(model, "Rules. " * 500, [add]), prompt="Count " * 100)
    rows = await rig.sql("SELECT input FROM holdfast.steps WHERE name = 'model' ORDER BY path")
    inputs = [json.loads(row["input"]) for row in rows]
    assert [entry["turn"] for entry in inputs] == [1, 2, 3]
    assert [len(entry["new_messages"]) for entry in inputs] == [1, 1, 1]
    assert "Count" not in json.dumps(inputs[1:])


def test_tools_that_a_model_could_not_use_are_refused() -> None:
    async def silent(a: int) -> None: ...

    async def untyped(a) -> None:  # type: ignore[no-untyped-def]
        """Has no type."""

    with pytest.raises(TypeError, match="docstring"):
        tool(silent)
    with pytest.raises(TypeError, match="needs a type"):
        tool(untyped)
    with pytest.raises(ValueError, match="same name"):
        Agent(ScriptedModel([]), tools=[add, add])


async def test_a_reply_that_was_cut_off_or_refused_runs_no_tools(rig: Rig) -> None:
    class Stopped(Spy):
        async def reply(self, request: Request) -> Reply:
            reply = await super().reply(request)
            return Reply(reply.content, request.messages[0]["content"], reply.usage, reply.model)

    agent = Agent(Stopped([say("Well."), use("add", a=1)]), tools=[add])
    assert (await converse(rig, agent, "refusal")).ended == "refused"
    assert (await converse(rig, agent, "max_tokens")).ended == "cut off"
    assert await rig.value("SELECT count(*) FROM holdfast.steps WHERE name = 'add'") == 0
