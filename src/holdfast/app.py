"""What a program declares: its workflows, steps, queues and schedules."""

import functools
import inspect
import typing
from collections.abc import Callable, Coroutine
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Concatenate, Generic, ParamSpec, TypeVar, overload

from . import codec
from .cron import Cron
from .retry import Duration, Retry, in_seconds

if TYPE_CHECKING:
    from .context import Context

P = ParamSpec("P")
T = TypeVar("T")

DEFAULT_QUEUE = "default"


@dataclass(frozen=True)
class Call(Generic[T]):
    """A workflow together with its arguments. Nothing runs until it is handed to `start`, `run` or `schedule`."""

    workflow: "Workflow[..., T]"
    input: str
    """The arguments by name, as JSON."""


class Workflow(Generic[P, T]):
    """Calling this does not run the workflow. It checks the arguments and returns a `Call`."""

    def __init__(
        self,
        function: Callable[Concatenate["Context", P], Coroutine[Any, Any, T]],
        *,
        name: str | None = None,
        version: int = 1,
        queue: str = DEFAULT_QUEUE,
    ) -> None:
        if not inspect.iscoroutinefunction(function):
            raise TypeError(f"The workflow {function} has to be an `async def` function.")
        self.function = function
        self.name = name or function.__name__
        self.version = version
        self.queue = queue
        parameters = list(inspect.signature(function).parameters.values())
        if not parameters:
            raise TypeError(f"The workflow {self.name} needs a first parameter for its context.")
        for parameter in parameters:
            if parameter.kind not in (parameter.POSITIONAL_OR_KEYWORD, parameter.KEYWORD_ONLY):
                raise TypeError(f"The workflow {self.name} may only have ordinary, named parameters.")
        self._signature = inspect.Signature(parameters[1:])

    @functools.cached_property
    def _hints(self) -> dict[str, Any]:
        try:
            return typing.get_type_hints(self.function, include_extras=True)
        except NameError as error:
            raise TypeError(f"Cannot resolve the annotations of the workflow {self.name}: {error}") from None

    @property
    def returns(self) -> Any:
        return self._hints.get("return", Any)

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> Call[T]:
        bound = self._signature.bind(*args, **kwargs)
        bound.apply_defaults()  # A run keeps the defaults it was started with.
        fields = [
            f"{codec.encode(name)}:{codec.encode(value, self._hints.get(name, Any))}"
            for name, value in bound.arguments.items()
        ]
        return Call(self, "{" + ",".join(fields) + "}")

    def arguments(self, stored: str) -> dict[str, Any]:
        """Turns stored input back into arguments for the function."""
        values = codec.decode(stored)
        if not isinstance(values, dict):
            raise TypeError(f"The input of {self.name} has to be an object with its arguments by name.")
        self._signature.bind(**values)
        return {name: codec.decode(codec.encode(v), self._hints.get(name, Any)) for name, v in values.items()}

    def __repr__(self) -> str:
        return f"<workflow {self.name}, version {self.version}>"


@dataclass(frozen=True)
class StepOptions:
    name: str | None = None
    retry: Retry = field(default_factory=Retry)
    timeout: float | None = None


OPTIONS = "__holdfast_step__"


@overload
def step(function: Callable[P, T], /) -> Callable[P, T]: ...


@overload
def step(
    *, name: str | None = None, retry: Retry | None = None, timeout: Duration | None = None
) -> Callable[[Callable[P, T]], Callable[P, T]]: ...


def step(
    function: Callable[..., Any] | None = None,
    *,
    name: str | None = None,
    retry: Retry | None = None,
    timeout: Duration | None = None,
) -> Any:
    """Gives a function a name, a retry policy or a time limit for when it runs as a step.

    The function stays an ordinary function. Those without this decorator can be steps too, with the defaults.
    To set options in one place only, use `ctx.step(step(retry=NEVER)(charge), order)`.
    """
    options = StepOptions(name, retry or Retry(), None if timeout is None else in_seconds(timeout))

    def decorate(target: Callable[..., Any]) -> Callable[..., Any]:
        # A function of our own holds the options, so that the original stays as it is wherever else it is used.
        @functools.wraps(target, updated=())
        def call(*args: Any, **kwargs: Any) -> Any:
            return target(*args, **kwargs)

        setattr(call, OPTIONS, options)
        return call

    return decorate if function is None else decorate(function)


@dataclass(frozen=True)
class Rate:
    """At most `count` runs may start within any `seconds`."""

    count: int
    seconds: float


@dataclass(frozen=True)
class Queue:
    name: str
    max_running: int | None = None
    max_running_per_key: int | None = None
    rate: Rate | None = None


@dataclass(frozen=True)
class Schedule:
    name: str
    cron: Cron
    call: Call[Any]


class App:
    """The workflows a worker can run, with their queues and schedules."""

    def __init__(self) -> None:
        self.workflows: dict[tuple[str, int], Workflow[..., Any]] = {}
        self.queues: dict[str, Queue] = {DEFAULT_QUEUE: Queue(DEFAULT_QUEUE)}
        self.schedules: dict[str, Schedule] = {}

    @overload
    def workflow(self, function: Callable[Concatenate["Context", P], Coroutine[Any, Any, T]], /) -> Workflow[P, T]: ...

    @overload
    def workflow(
        self, *, name: str | None = None, version: int = 1, queue: str = DEFAULT_QUEUE
    ) -> Callable[[Callable[Concatenate["Context", P], Coroutine[Any, Any, T]]], Workflow[P, T]]: ...

    def workflow(
        self, function: Any = None, *, name: str | None = None, version: int = 1, queue: str = DEFAULT_QUEUE
    ) -> Any:
        """Declares a workflow.

        A run stays with the version it was started with. To change the code while runs are in flight, register
        the new function with the same name and a higher version, and keep the old one until its runs are done.
        """

        def decorate(target: Any) -> Workflow[..., Any]:
            workflow: Workflow[..., Any] = Workflow(target, name=name, version=version, queue=queue)
            self.add(workflow)
            return workflow

        return decorate if function is None else decorate(function)

    def add(self, workflow: Workflow[..., Any]) -> None:
        key = (workflow.name, workflow.version)
        if key in self.workflows:
            raise ValueError(f"There are two workflows with the name {workflow.name} and version {workflow.version}.")
        self.workflows[key] = workflow
        self.queues.setdefault(workflow.queue, Queue(workflow.queue))

    def queue(
        self,
        name: str,
        *,
        max_running: int | None = None,
        max_running_per_key: int | None = None,
        rate: Rate | None = None,
    ) -> Queue:
        """Sets limits for a queue. They hold for all workers together."""
        for limit in (max_running, max_running_per_key):
            if limit is not None and limit < 1:
                raise ValueError("A limit has to be at least 1.")
        if rate is not None and (rate.count < 1 or rate.seconds <= 0):
            raise ValueError("A rate needs a positive count and time.")
        queue = Queue(name, max_running, max_running_per_key, rate)
        self.queues[name] = queue
        return queue

    def schedule(self, name: str, cron: str, call: Call[Any], *, timezone: str = "UTC") -> Schedule:
        """Starts a run at the times of a cron expression, once for each time, however many workers there are."""
        if name in self.schedules:
            raise ValueError(f"There are two schedules with the name {name}.")
        schedule = Schedule(name, Cron(cron, timezone), call)
        self.schedules[name] = schedule
        return schedule
