"""Everything Holdfast raises on purpose."""

from uuid import UUID


class HoldfastError(Exception):
    """The base of all errors in this module."""


class PayloadError(HoldfastError):
    """A value cannot be stored as JSON, or stored JSON does not fit the type that is expected."""


class SchemaError(HoldfastError):
    """The tables are missing or too old for this version of the library."""


class KeyConflict(HoldfastError):
    """A run with this key exists already, and it was started with other arguments."""


class NotFound(HoldfastError):
    """There is no such run, or nothing in it that waits for what was sent."""


class WrongState(HoldfastError):
    """The run cannot do this now, for example retry while it is still running."""


class Permanent(HoldfastError):
    """Raise this in a step when trying again is pointless. The step fails at once."""


class RetryAfter(HoldfastError):
    """Raise this in a step when you know how long to wait, for example from a Retry-After header.

    It counts as a failed attempt like any other error.
    """

    def __init__(self, seconds: float, message: str = "asked to try again later") -> None:
        super().__init__(message)
        self.seconds = seconds


class StepError(HoldfastError):
    """A step failed for good. The workflow may catch this and do something else.

    It looks the same when the workflow is replayed, so it carries the type and message of the original
    exception as text and not the exception itself.
    """

    def __init__(self, step: str, path: tuple[int, ...], type_name: str, message: str) -> None:
        super().__init__(f"{step}: {type_name}: {message}")
        self.step = step
        self.path = path
        self.type_name = type_name
        self.message = message


class ChildError(StepError):
    """A child workflow failed or was cancelled."""


class WaitTimeout(HoldfastError):
    """Nobody sent the signal in time."""


class RunFailed(HoldfastError):
    """Raised by `Run.result()` when the run failed."""

    def __init__(self, run_id: UUID, type_name: str, message: str) -> None:
        super().__init__(f"run {run_id} failed: {type_name}: {message}")
        self.run_id = run_id
        self.type_name = type_name
        self.message = message


class RunCancelled(HoldfastError):
    """Raised by `Run.result()` when the run was cancelled."""


class NonDeterminismError(HoldfastError):
    """The code of a workflow asks for something else than what the run has recorded at the same position."""


class LeaseLost(HoldfastError):
    """Another worker owns the run now. Whatever this worker still wanted to write was refused."""
