"""When to try a failed step again."""

import random
from dataclasses import dataclass
from datetime import timedelta

from .errors import PayloadError, Permanent, RetryAfter

Duration = float | timedelta
"""Seconds, or a timedelta."""


def in_seconds(duration: Duration) -> float:
    seconds = duration.total_seconds() if isinstance(duration, timedelta) else float(duration)
    if not 0 <= seconds < 100 * 366 * 86400:
        raise ValueError(f"{duration} is not a duration between zero and a hundred years")
    return seconds


@dataclass(frozen=True)
class Retry:
    """Waits `first` seconds after the first failure and `factor` times longer after each further one.

    An attempt that was cut off by a crash is not a failure and does not count.
    """

    attempts: int = 5
    """How often the step may fail before it has failed for good. 1 means no second try."""
    first: Duration = 1.0
    factor: float = 2.0
    longest: Duration = 300.0
    jitter: float = 0.25
    """How far a wait may be off in both directions, so that many runs do not come back at the same moment."""
    unless: tuple[type[Exception], ...] = ()
    """Errors for which another try is pointless."""

    def __post_init__(self) -> None:
        if self.attempts < 1:
            raise ValueError("attempts must be at least 1")
        if self.factor < 1:
            raise ValueError("factor must be at least 1")
        if not 0 <= self.jitter <= 1:
            raise ValueError("jitter must be between 0 and 1")
        in_seconds(self.first)
        in_seconds(self.longest)

    def delay(self, failures: int, error: BaseException) -> float | None:
        """Seconds to wait after this many failures, or None to give up."""
        if failures >= self.attempts or isinstance(error, (Permanent, PayloadError, *self.unless)):
            return None
        if isinstance(error, RetryAfter):
            return max(0.0, error.seconds)
        longest = in_seconds(self.longest)
        try:
            wait = min(longest, in_seconds(self.first) * self.factor ** (failures - 1))
        except OverflowError:
            wait = longest
        return wait * random.uniform(1 - self.jitter, 1 + self.jitter)


NEVER = Retry(attempts=1)
