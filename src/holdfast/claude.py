"""Claude as the model of an agent, through the official Anthropic SDK. Needs `pip install holdfast[agents]`."""

import os
from typing import Any

import anthropic

from .agent import Reply, Request, Usage
from .errors import Permanent, RetryAfter

DEFAULT_MODEL = "claude-sonnet-5-6"


class ClaudeModel:
    """Uses the model named in `HOLDFAST_MODEL`, and the key in `ANTHROPIC_API_KEY`."""

    def __init__(self, name: str | None = None, client: anthropic.AsyncAnthropic | None = None) -> None:
        self.name = name or os.environ.get("HOLDFAST_MODEL") or DEFAULT_MODEL
        self._client = client

    async def reply(self, request: Request) -> Reply:
        if self._client is None:
            # Retries are left to Holdfast. That way they are recorded, and a long wait does not occupy a worker.
            self._client = anthropic.AsyncAnthropic(max_retries=0, timeout=300)
        messages: Any = request.messages  # The SDK has exact types for these, and here they are plain JSON.
        tools: Any = request.tools or anthropic.omit
        try:
            message = await self._client.messages.create(
                model=self.name,
                max_tokens=request.max_tokens,
                system=request.system or anthropic.omit,
                tools=tools,
                messages=messages,
                # Each request repeats the conversation so far, so it pays to cache it.
                cache_control={"type": "ephemeral"},
            )
        except anthropic.APIStatusError as error:
            raise _explain(error) from error
        usage = message.usage
        return Reply(
            content=[block.model_dump(mode="json", exclude_none=True) for block in message.content],
            stop_reason=message.stop_reason or "",
            usage=Usage(
                usage.input_tokens,
                usage.output_tokens,
                usage.cache_read_input_tokens or 0,
                usage.cache_creation_input_tokens or 0,
            ),
            model=message.model,
        )


def _explain(error: anthropic.APIStatusError) -> Exception:
    """Decides whether another try can help. Connection errors are not handled here, for them it always can."""
    message = f"The Anthropic API answered with status {error.status_code}: {error.message}"
    if error.status_code not in (408, 409, 429) and error.status_code < 500:
        return Permanent(message)
    try:
        return RetryAfter(float(error.response.headers["retry-after"]), message)
    except (KeyError, ValueError):
        return ConnectionError(message)
