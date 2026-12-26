"""Payloads as they leave the server: without what is secret, and not longer than a person would read."""

import json
from collections.abc import Iterable
from typing import Any

DEFAULT_FIELDS = (
    "password", "passwd", "secret", "token", "access_token", "refresh_token", "api_key", "apikey", "authorization",
    "cookie", "private_key", "card_number", "cvc", "cvv", "iban",
)  # fmt: skip
HIDDEN = "(hidden)"
MAX_TEXT = 20_000
MAX_DEPTH = 40


class Redactor:
    """Replaces the values of fields with certain names, at any depth.

    This goes by the names of fields only. A secret inside of a text, such as an error message, is not found.
    """

    def __init__(self, fields: Iterable[str] = DEFAULT_FIELDS) -> None:
        self._fields = {_plain(field) for field in fields}

    def payload(self, text: str | None) -> dict[str, Any] | None:
        """A payload for the page: indented JSON text, and whether it was cut off."""
        if text is None:
            return None
        shown = json.dumps(self.clean(json.loads(text)), indent=2, ensure_ascii=False)
        # The page can only show what can be encoded, and JSON may hold half of a surrogate pair.
        shown = shown.encode("utf-8", "replace").decode()
        return {"text": shown[:MAX_TEXT], "cut": max(0, len(shown) - MAX_TEXT)}

    def clean(self, value: Any, depth: int = 0) -> Any:
        if depth > MAX_DEPTH:
            return "(nested too deeply to show)"
        if isinstance(value, dict):
            return {
                key: HIDDEN if _plain(key) in self._fields and item is not None else self.clean(item, depth + 1)
                for key, item in value.items()
            }
        if isinstance(value, list):
            return [self.clean(item, depth + 1) for item in value]
        return value


def _plain(name: str) -> str:
    """`apiKey`, `API-Key` and `api_key` are the same field."""
    return "".join(letter for letter in name.lower() if letter.isalnum())
