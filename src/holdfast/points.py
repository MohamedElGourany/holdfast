"""Named moments at which the crash tests stop or kill a worker. In normal use nothing listens."""

from collections.abc import Callable

hook: Callable[[str, str], None] | None = None


def reach(point: str, name: str = "") -> None:
    if hook is not None:
        hook(point, name)
