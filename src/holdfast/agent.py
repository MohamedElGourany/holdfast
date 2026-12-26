"""An agent whose every move is a durable step.

The loop itself is ordinary workflow code: ask the model, run the tools it asks for, repeat. Each call of the model and
each call of a tool is a step, so after a crash the agent goes on with what it already paid for.

This module knows nothing about a particular provider. `holdfast.claude` has the adapter for the Anthropic API.
"""

import inspect
import json
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal, ParamSpec, Protocol, TypeVar, get_type_hints, overload

from pydantic import BaseModel, ConfigDict, ValidationError, create_model

from . import codec
from .app import step
from .context import Context
from .errors import Permanent, StepError
from .execution import current_step
from .retry import NEVER, Duration, Retry

P = ParamSpec("P")
T = TypeVar("T")
Block = dict[str, Any]
Message = dict[str, Any]

MAX_RESULT = 20_000
"""Characters of a tool result that the model gets to see."""


@dataclass(frozen=True)
class Usage:
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_tokens: int = 0
    cache_write_tokens: int = 0

    @property
    def context(self) -> int:
        return self.input_tokens + self.cache_read_tokens + self.cache_write_tokens

    @property
    def total(self) -> int:
        return self.context + self.output_tokens

    def plus(self, other: "Usage", times: int = 1) -> "Usage":
        return Usage(
            self.input_tokens + other.input_tokens * times,
            self.output_tokens + other.output_tokens * times,
            self.cache_read_tokens + other.cache_read_tokens * times,
            self.cache_write_tokens + other.cache_write_tokens * times,
        )


@dataclass(frozen=True)
class Price:
    """Dollars for a million tokens. Look them up yourself: they change, and this library cannot know them."""

    input: float
    output: float
    cache_read: float | None = None
    cache_write: float | None = None

    def of(self, usage: Usage) -> float:
        read = self.input if self.cache_read is None else self.cache_read
        write = self.input if self.cache_write is None else self.cache_write
        return (
            usage.input_tokens * self.input
            + usage.output_tokens * self.output
            + usage.cache_read_tokens * read
            + usage.cache_write_tokens * write
        ) / 1e6


@dataclass(frozen=True)
class Budget:
    """What one run of an agent may use up. It is counted from the recorded replies, so a crash does not reset it.

    A call that was cut off by a crash may have been billed, and nobody knows for how much. It is counted like the call
    that succeeded in its place.
    """

    turns: int = 20
    tokens: int | None = None
    dollars: float | None = None
    price: Price | None = None

    def __post_init__(self) -> None:
        if self.dollars is not None and self.price is None:
            raise ValueError("A budget in dollars needs a price.")

    def room(self, spent: Usage, expected_input: int, wanted: int) -> int:
        """How many tokens the next reply may have. The size of the input is an estimate."""
        room = wanted
        if self.tokens is not None:
            room = min(room, self.tokens - spent.total - expected_input)
        if self.dollars is not None and self.price is not None:
            dearest = max(self.price.input, self.price.cache_write or 0)
            left = self.dollars - self.price.of(spent) - expected_input * dearest / 1e6
            room = min(room, int(left / self.price.output * 1e6) if self.price.output else room)
            if left <= 0:
                room = 0
        return room


@dataclass(frozen=True)
class Request:
    system: str
    tools: list[dict[str, Any]]
    messages: list[Message]
    max_tokens: int


@dataclass(frozen=True)
class Reply:
    content: list[Block]
    """The blocks of the reply, to be sent back unchanged in the next request."""
    stop_reason: str
    usage: Usage
    model: str


class Model(Protocol):
    """Whatever can answer a request. Raise `Permanent` for errors that will not go away, others are tried again."""

    async def reply(self, request: Request) -> Reply: ...


# Tools


@dataclass(frozen=True)
class Tool:
    name: str
    description: str
    function: Callable[..., Any]
    arguments: type[BaseModel]
    approval: bool | Callable[..., bool]
    transaction: bool

    def definition(self) -> dict[str, Any]:
        schema = self.arguments.model_json_schema()
        schema.pop("title", None)
        for value in schema.get("properties", {}).values():
            value.pop("title", None)
        return {"name": self.name, "description": self.description, "input_schema": schema}

    def needs_approval(self, arguments: dict[str, Any]) -> bool:
        return self.approval if isinstance(self.approval, bool) else self.approval(**arguments)


@overload
def tool(function: Callable[..., Any], /) -> Tool: ...


@overload
def tool(
    *,
    name: str | None = None,
    approval: bool | Callable[..., bool] = False,
    transaction: bool = False,
    retry: Retry = NEVER,
    timeout: Duration | None = None,
) -> Callable[[Callable[..., Any]], Tool]: ...


def tool(
    function: Callable[..., Any] | None = None,
    *,
    name: str | None = None,
    approval: bool | Callable[..., bool] = False,
    transaction: bool = False,
    retry: Retry = NEVER,
    timeout: Duration | None = None,
) -> Any:
    """Makes a tool of a function. The model sees its name, its docstring and its annotated parameters.

    With `approval`, a person has to say yes before it runs. This may be a function of the same arguments, such as
    `lambda order_id, cents: cents > 5000`, which has to be quick and always give the same answer.

    With `transaction`, the function gets a database connection first, and its changes take effect exactly once, see
    `Context.transaction`. Other tools may run twice if a crash hits them. `current_step().key` is the idempotency key
    for whatever they do.
    """

    def make(target: Callable[..., Any]) -> Tool:
        description = inspect.getdoc(target)
        if not description:
            raise TypeError(f"The tool {target.__name__} needs a docstring, which tells the model what it is for.")
        parameters = list(inspect.signature(target).parameters.values())[1 if transaction else 0 :]
        hints = get_type_hints(target, include_extras=True)
        fields: dict[str, Any] = {}
        for parameter in parameters:
            if parameter.kind not in (parameter.POSITIONAL_OR_KEYWORD, parameter.KEYWORD_ONLY):
                raise TypeError(f"The tool {target.__name__} may only have ordinary, named parameters.")
            if parameter.name not in hints:
                raise TypeError(f"The parameter {parameter.name} of the tool {target.__name__} needs a type.")
            default = ... if parameter.default is parameter.empty else parameter.default
            fields[parameter.name] = (hints[parameter.name], default)
        named = name or target.__name__
        arguments = create_model(named, __config__=ConfigDict(extra="forbid"), **fields)
        prepared = step(name=named, retry=retry, timeout=timeout)(target)
        return Tool(named, description, prepared, arguments, approval, transaction)

    return make if function is None else make(function)


# The agent


@dataclass(frozen=True)
class Answer:
    text: str
    ended: Literal["answered", "refused", "cut off", "turns", "tokens", "dollars"]
    """Why the agent stopped. The last three mean that its budget is used up."""
    turns: int
    usage: Usage
    dollars: float | None

    def __bool__(self) -> bool:
        return self.ended == "answered"


@dataclass(frozen=True)
class _Turn:
    """What is recorded for a call of the model."""

    reply: Reply
    interrupted: int
    """Earlier attempts that were cut off and may have been billed too."""


class _BudgetSpent(Permanent):
    """The message is the limit that was reached."""


@dataclass(frozen=True)
class Agent:
    model: Model
    instructions: str = ""
    tools: Sequence[Tool] = ()
    budget: Budget = field(default_factory=Budget)
    max_tokens: int = 4096
    """The longest reply to ask for."""
    retry: Retry = field(default_factory=lambda: Retry(attempts=8, first=2, longest=120))
    """For calls of the model."""
    approval_timeout: Duration | None = None
    """No answer in this time is a no."""

    def __post_init__(self) -> None:
        names = [each.name for each in self.tools]
        if len(set(names)) != len(names):
            raise ValueError("Two tools have the same name.")

    async def run(self, ctx: Context, prompt: str) -> Answer:
        """Works on the prompt until the model has an answer or the budget is used up. Call this in a workflow."""
        added: list[Message] = [{"role": "user", "content": prompt}]
        messages: list[Message] = []
        definitions = [each.definition() for each in self.tools]
        spent, context, turns, text = Usage(), _tokens_of([self.instructions, definitions]), 0, ""

        def answer(ended: Any) -> Answer:
            dollars = self.budget.price.of(spent) if self.budget.price else None
            return Answer(text, ended, turns, spent, dollars)

        while True:
            messages += added
            context += _tokens_of(added)
            room = self.budget.room(spent, context, self.max_tokens)
            if turns >= self.budget.turns:
                return answer("turns")
            if room < 1:
                return answer(self._limit(spent, context))
            request = Request(self.instructions, definitions, list(messages), room)
            ask = step(name="model", retry=self.retry)(self._ask(request, spent, context))
            try:
                # Only the new messages are recorded. The ones before are in the history already.
                turn = await ctx.step(ask, turns + 1, added)
            except StepError as error:
                if error.type_name == _BudgetSpent.__name__:
                    return answer(error.message)
                raise
            reply = turn.reply
            turns += 1
            spent = spent.plus(reply.usage, 1 + turn.interrupted)
            context = reply.usage.total
            text = "\n\n".join(block["text"] for block in reply.content if block["type"] == "text")
            if reply.stop_reason == "refusal":
                return answer("refused")
            if reply.stop_reason not in ("tool_use", "end_turn", "stop_sequence"):
                return answer("cut off")
            calls = [block for block in reply.content if block["type"] == "tool_use"]
            if not calls:
                return answer("answered")
            messages.append({"role": "assistant", "content": reply.content})
            results = await ctx.gather(*(self._use(ctx, call) for call in calls))
            added = [{"role": "user", "content": list(results)}]

    def _ask(self, request: Request, spent: Usage, context: int) -> Callable[..., Awaitable[_Turn]]:
        async def ask(turn: int, new_messages: list[Message]) -> _Turn:
            interrupted = current_step().interruptions
            # If this very call keeps killing the process, each time may have cost as much as it can cost.
            worst = spent.plus(Usage(context, request.max_tokens), interrupted)
            if interrupted and self.budget.room(worst, context, 1) < 1:
                raise _BudgetSpent(self._limit(worst, context))
            return _Turn(await self.model.reply(request), interrupted)

        return ask

    def _limit(self, spent: Usage, context: int) -> Literal["tokens", "dollars"]:
        tokens = self.budget.tokens
        return "tokens" if tokens is not None and tokens - spent.total - context < 1 else "dollars"

    async def _use(self, ctx: Context, call: Block) -> Block:
        """Everything that can go wrong with a tool is something the model should hear about, not the end of the run."""

        def result(content: str, *, is_error: bool = False) -> Block:
            if len(content) > MAX_RESULT:
                content = f"{content[:MAX_RESULT]}\n[{len(content) - MAX_RESULT} more characters were cut off]"
            return {"type": "tool_result", "tool_use_id": call["id"], "content": content, "is_error": is_error}

        found = next((each for each in self.tools if each.name == call["name"]), None)
        if found is None:
            return result(f"There is no tool {call['name']!r}.", is_error=True)
        try:
            parsed = found.arguments.model_validate(call["input"])
        except ValidationError as error:
            problems = "; ".join(f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in error.errors()[:10])
            return result(f"The arguments are not valid. {problems}", is_error=True)
        arguments = {name: getattr(parsed, name) for name in found.arguments.model_fields}
        if found.needs_approval(arguments):
            decision = await ctx.approval(found.name, call["input"], timeout=self.approval_timeout)
            if not decision:
                reason = "Nobody answered in time." if decision.timed_out else decision.note or "No reason was given."
                return result(f"A person did not approve this call. {reason}", is_error=True)
        try:
            run = ctx.transaction if found.transaction else ctx.step
            value = await run(found.function, **arguments)
        except StepError as error:
            return result(f"{error.type_name}: {error.message}", is_error=True)
        if isinstance(value, str):
            return result(value)
        return result(codec.encode(value, codec.return_annotation(found.function)))


def _tokens_of(value: Any) -> int:
    """A rough count that rather errs on the high side. The model reports the real one afterwards."""
    return len(json.dumps(value, ensure_ascii=False)) // 3


# A model for tests and demos


def say(text: str) -> Block:
    return {"type": "text", "text": text}


def use(name: str, **arguments: Any) -> Block:
    return {"type": "tool_use", "id": "", "name": name, "input": arguments}


@dataclass(frozen=True)
class ScriptedModel:
    """Plays back fixed replies, one for each turn. Its token counts are made up from the length of the text."""

    replies: Sequence[Sequence[Block]]

    async def reply(self, request: Request) -> Reply:
        # The place in the script follows from the conversation, so that any worker can go on with it.
        turn = sum(message["role"] == "assistant" for message in request.messages)
        if turn >= len(self.replies):
            raise Permanent(f"The script ends after {len(self.replies)} replies.")
        content = [
            {**block, "id": f"call_{turn}_{index}"} if block["type"] == "tool_use" else dict(block)
            for index, block in enumerate(self.replies[turn])
        ]
        wants_tools = any(block["type"] == "tool_use" for block in content)
        usage = Usage(
            _tokens_of([request.system, request.tools, request.messages]), min(_tokens_of(content), request.max_tokens)
        )
        return Reply(content, "tool_use" if wants_tools else "end_turn", usage, "scripted")
