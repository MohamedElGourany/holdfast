"""Python values to JSON text and back, guided by type annotations.

Every value makes the round trip, also the first time, when it is still in memory. Otherwise a workflow would see
a dataclass on the first run and a dict after a crash.
"""

import functools
import inspect
import json
import typing
from collections.abc import Callable
from typing import Any

from pydantic import TypeAdapter, ValidationError
from pydantic_core import PydanticSerializationError, to_jsonable_python

from .errors import PayloadError

MAX_BYTES = 4 * 1024 * 1024
"""The largest value that may be stored. A history is read into memory each time a run is continued."""


@functools.lru_cache(maxsize=1024)
def _adapter(annotation: Any) -> TypeAdapter[Any]:
    return TypeAdapter(annotation)


def adapter(annotation: Any) -> TypeAdapter[Any]:
    try:
        return _adapter(annotation)
    except TypeError:  # Not hashable.
        return TypeAdapter(annotation)


def encode(value: Any, annotation: Any = Any) -> str:
    """The value as JSON text. Without an annotation, only what JSON knows itself is allowed."""
    if annotation is Any:
        if not _is_plain(value):
            raise PayloadError(
                f"A {type(value).__name__} cannot be stored without knowing its type. "
                "Annotate what the function returns."
            )
        plain = value
    else:
        try:
            plain = adapter(annotation).dump_python(value, mode="json", warnings="error")
        except (PydanticSerializationError, UnicodeDecodeError) as error:
            raise PayloadError(f"The value does not fit {_describe(annotation)}: {error}") from None
    return _dump(plain)


def encode_arguments(arguments: dict[str, Any]) -> str:
    """Arguments of a step. They are recorded to be compared and looked at, and never read back."""
    try:
        return _dump(_jsonable(arguments))
    except (PydanticSerializationError, UnicodeDecodeError) as error:
        raise PayloadError(
            f"The arguments cannot be stored: {error}. Pass plain data, and let the step find clients and "
            "connections itself."
        ) from None


def decode(text: str, annotation: Any = Any) -> Any:
    value = json.loads(text)
    if annotation is Any:
        return value
    try:
        return adapter(annotation).validate_json(text)
    except ValidationError as error:
        problems = "; ".join(f"{'.'.join(map(str, e['loc'])) or 'value'}: {e['msg']}" for e in error.errors()[:5])
        raise PayloadError(f"The stored value does not fit {_describe(annotation)}: {problems}") from None


def same(one: str, other: str) -> bool:
    """Whether two JSON texts mean the same. The order of keys does not matter."""
    return one == other or bool(json.loads(one) == json.loads(other))


def return_annotation(function: Callable[..., Any]) -> Any:
    """What the function returns, or Any if it does not say."""
    target = inspect.unwrap(function)
    while isinstance(target, functools.partial):
        target = target.func
    if not inspect.isroutine(target) and not inspect.isclass(target):
        target = type(target).__call__
    try:
        hints = typing.get_type_hints(target, include_extras=True)
    except NameError as error:
        raise TypeError(f"Cannot resolve the annotations of {target}: {error}. Import the type at run time.") from None
    return hints.get("return", Any)


def clean(text: str, limit: int = 10_000) -> str:
    """Text that PostgreSQL accepts in every column, cut to a sensible length."""
    text = text.replace("\0", "\N{REPLACEMENT CHARACTER}").encode("utf-8", "replace").decode()
    return text if len(text) <= limit else f"{text[:limit]} [{len(text) - limit} more characters]"


def _dump(plain: Any) -> str:
    try:
        text = json.dumps(plain, allow_nan=False, separators=(",", ":"))
        if "\\ud" in text:
            # Perhaps half of a surrogate pair, which is not a character and which many programs refuse to read.
            characters = json.dumps(plain, ensure_ascii=False).encode("utf-8", "replace").decode()
            text = json.dumps(json.loads(characters), separators=(",", ":"))
    except (ValueError, TypeError, RecursionError) as error:
        raise PayloadError(f"The value cannot be stored as JSON: {error}") from None
    if len(text) > MAX_BYTES:
        raise PayloadError(
            f"The value takes {len(text):,} bytes as JSON, and the limit is {MAX_BYTES:,}. Store it elsewhere and "
            "pass a reference."
        )
    return text


def _is_plain(value: Any) -> bool:
    if value is None or type(value) in (str, int, float, bool):
        return True
    if type(value) is list:
        return all(_is_plain(item) for item in value)
    if type(value) is dict:
        return all(type(key) is str and _is_plain(item) for key, item in value.items())
    return False


def _jsonable(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(to_jsonable_python(key)): _jsonable(item) for key, item in value.items()}
    if type(value) in (list, tuple):
        return [_jsonable(item) for item in value]
    if isinstance(value, set | frozenset):
        # The order of a set differs from one process to the next.
        return sorted((_jsonable(item) for item in value), key=json.dumps)
    return to_jsonable_python(value)


def _describe(annotation: Any) -> str:
    return getattr(annotation, "__name__", None) or str(annotation)
