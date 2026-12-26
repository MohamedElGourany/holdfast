from datetime import timedelta

import pytest

from holdfast import Permanent, RetryAfter
from holdfast.retry import NEVER, Retry


def test_waits_grow_up_to_the_longest() -> None:
    policy = Retry(attempts=6, first=1, factor=3, longest=timedelta(seconds=20), jitter=0)
    assert [policy.delay(failures, ValueError()) for failures in range(1, 7)] == [1, 3, 9, 20, 20, None]
    assert Retry(attempts=10**6, jitter=0).delay(10**5, ValueError()) == 300


def test_jitter_stays_within_its_bounds() -> None:
    policy = Retry(first=10, jitter=0.25)
    waits = [policy.delay(1, ValueError()) or 0 for _ in range(200)]
    assert 7.5 <= min(waits) < 9 < 11 < max(waits) <= 12.5


def test_errors_can_have_a_say() -> None:
    assert Retry().delay(1, Permanent("no")) is None
    assert Retry().delay(1, RetryAfter(42)) == 42
    assert Retry(unless=(KeyError,)).delay(1, KeyError()) is None
    assert NEVER.delay(1, ValueError()) is None


@pytest.mark.parametrize("wrong", [{"attempts": 0}, {"factor": 0.5}, {"jitter": 2}, {"first": -1}, {"longest": 1e300}])
def test_policies_that_make_no_sense_are_refused(wrong: dict[str, float]) -> None:
    with pytest.raises(ValueError):
        Retry(**wrong)  # type: ignore[arg-type]
