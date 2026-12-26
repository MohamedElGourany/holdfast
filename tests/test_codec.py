import json
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from enum import Enum
from functools import partial
from typing import Any
from uuid import UUID

import pytest
from hypothesis import given
from hypothesis import strategies as st
from typing_extensions import TypedDict  # Pydantic needs this one before Python 3.12.

from holdfast import PayloadError, codec


class Color(Enum):
    RED = "red"


@dataclass
class Item:
    id: UUID
    price: Decimal
    at: datetime
    color: Color
    tags: list[str]


class Row(TypedDict):
    count: int


ITEM = Item(UUID(int=5), Decimal("1.10"), datetime(2026, 1, 2, tzinfo=UTC), Color.RED, ["a"])

plain = st.recursive(
    st.none() | st.booleans() | st.integers() | st.floats(allow_nan=False, allow_infinity=False) | st.text(),
    lambda inner: st.lists(inner) | st.dictionaries(st.text(), inner),
    max_leaves=20,
)


@given(plain)
def test_plain_values_survive(value: Any) -> None:
    assert codec.decode(codec.encode(value)) == value


@pytest.mark.parametrize(
    ("value", "annotation"),
    [
        (ITEM, Item),
        ([ITEM, ITEM], list[Item]),
        ({"a": ITEM}, dict[str, Item]),
        ((1, "x"), tuple[int, str]),
        (None, Item | None),
        ({"count": 3}, Row),
        ({1, 2}, set[int]),
        (None, None),
    ],
)
def test_annotated_values_come_back_as_what_they_were(value: Any, annotation: Any) -> None:
    assert codec.decode(codec.encode(value, annotation), annotation) == value


def test_values_that_would_change_silently_are_refused() -> None:
    with pytest.raises(PayloadError, match="Annotate"):
        codec.encode(ITEM)
    with pytest.raises(PayloadError, match="Annotate"):
        codec.encode((1, 2))
    with pytest.raises(PayloadError, match="Annotate"):
        codec.encode({1: "number as key"})
    with pytest.raises(PayloadError, match="fit"):
        codec.encode("text", int)
    with pytest.raises(PayloadError, match="JSON"):
        codec.encode(float("nan"))
    with pytest.raises(PayloadError, match="limit"):
        codec.encode("x" * (codec.MAX_BYTES + 1))


def test_arguments_do_not_depend_on_the_order_of_sets_or_keys() -> None:
    one = codec.encode_arguments({"a": {"x", "y", "z"}, "b": ITEM})
    assert json.loads(one)["a"] == ["x", "y", "z"]
    assert codec.same('{"a":1,"b":2}', '{"b":2, "a":1}')
    assert not codec.same('{"a":1}', '{"a":2}')


def test_arguments_without_a_json_form_are_refused() -> None:
    with pytest.raises(PayloadError, match="plain data"):
        codec.encode_arguments({"client": object()})


def test_finds_what_a_function_returns() -> None:
    def plain_function(x: int) -> Item:
        raise NotImplementedError

    class Callable:
        def __call__(self) -> Row:
            raise NotImplementedError

    assert codec.return_annotation(plain_function) is Item
    assert codec.return_annotation(partial(plain_function, 1)) is Item
    assert codec.return_annotation(Callable()) is Row
    assert codec.return_annotation(lambda: 1) is Any


def test_half_of_a_surrogate_pair_does_not_make_a_value_unreadable() -> None:
    text = codec.encode({"a": "\ud800 \\ud800 \N{GRINNING FACE} \0"})
    assert codec.decode(text, dict[str, str]) == {"a": "? \\ud800 \N{GRINNING FACE} \0"}


def test_cleans_text_that_the_database_would_refuse() -> None:
    assert codec.clean("a\0b\ud800") == "a\N{REPLACEMENT CHARACTER}b?"
    assert codec.clean("x" * 20, limit=5) == "xxxxx [15 more characters]"
