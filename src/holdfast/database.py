"""The connection to PostgreSQL: a pool, retries when it drops, migrations and notifications."""

import asyncio
import contextlib
import logging
import random
import re
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine
from importlib import resources
from typing import TYPE_CHECKING, Any, TypeAlias, TypeVar

import asyncpg

from .errors import SchemaError

if TYPE_CHECKING:
    from asyncpg.pool import PoolConnectionProxy

    Connection: TypeAlias = asyncpg.Connection[asyncpg.Record] | PoolConnectionProxy[asyncpg.Record]
else:
    Connection: TypeAlias = asyncpg.Connection

T = TypeVar("T")
log = logging.getLogger("holdfast")

CHANNEL = "holdfast"
MIGRATION_LOCK = 0x686F6C6466617374  # "holdfast" in ASCII


def is_transient(error: BaseException) -> bool:
    """Whether the same statement may well work a moment later, on another connection."""
    if isinstance(error, asyncpg.InterfaceError):
        # The same class is used for mistakes of the caller, which stay mistakes.
        return re.search(r"connection (is|was) clos|released back to the pool", str(error)) is not None
    return isinstance(
        error,
        OSError
        # What asyncpg says when the server ended the connection between two messages of one statement.
        | asyncpg.InternalClientError
        | asyncpg.PostgresConnectionError
        | asyncpg.AdminShutdownError
        | asyncpg.CrashShutdownError
        | asyncpg.CannotConnectNowError
        | asyncpg.TooManyConnectionsError
        | asyncpg.DeadlockDetectedError
        | asyncpg.SerializationError,
    )


def is_disconnect(error: BaseException) -> bool:
    """Whether the connection broke, so that nobody can say if a commit still went through."""
    return is_transient(error) and not isinstance(error, asyncpg.DeadlockDetectedError | asyncpg.SerializationError)


def is_open(connection: Connection) -> bool:
    try:
        return not connection.is_closed()
    except asyncpg.InterfaceError:
        return False  # The pool takes a broken connection back by itself.


class Database:
    def __init__(self, dsn: str, *, pool_size: int = 10, statement_cache_size: int = 100) -> None:
        self.dsn = dsn
        self.pool_size = pool_size
        self._statement_cache_size = statement_cache_size
        self._settings: dict[str, str] = {"application_name": "holdfast"}
        self._pool: asyncpg.Pool[asyncpg.Record] | None = None
        self._under_way: set[asyncio.Task[Any]] = set()

    async def open(self) -> None:
        if self._pool is not None:
            return
        # A finished step is only finished if a crash of the server cannot undo it. A server that is set to acknowledge
        # commits early would break that, so ask for more here. Stricter settings stay as they are.
        if await self._ask_patiently("SHOW synchronous_commit") == "off":
            self._settings["synchronous_commit"] = "on"
        self._pool = await asyncpg.create_pool(
            self.dsn,
            min_size=0,
            max_size=self.pool_size,
            statement_cache_size=self._statement_cache_size,
            server_settings=self._settings,
            # Our own statements leave nothing behind in a session, so releasing a connection needs no round trip.
            reset=_keep_session,
        )

    async def close(self) -> None:
        if self._pool is not None:
            pool, self._pool = self._pool, None
            try:
                await asyncio.wait_for(pool.close(), 5)
            except TimeoutError:
                pool.terminate()

    async def connect(self) -> "asyncpg.Connection[asyncpg.Record]":
        """A connection of its own, outside of the pool."""
        return await asyncpg.connect(
            self.dsn, statement_cache_size=self._statement_cache_size, server_settings=self._settings, timeout=10
        )

    async def _ask_patiently(self, question: str) -> Any:
        """Asks on a new connection, and gives a server that is just starting a few seconds."""
        deadline = time.monotonic() + 15
        while True:
            connection = None
            try:
                connection = await self.connect()
                return await connection.fetchval(question)
            except Exception as error:
                if not is_transient(error) or time.monotonic() > deadline:
                    raise
                log.warning("database: %s, trying again", error or type(error).__name__)
            finally:
                if connection is not None:
                    connection.terminate()
            await asyncio.sleep(0.5)

    @contextlib.asynccontextmanager
    async def connection(self) -> AsyncIterator[Connection]:
        if self._pool is None:
            raise RuntimeError("The database is not open. Use `async with Holdfast(dsn) as holdfast:`.")
        async with self._pool.acquire() as connection:
            yield connection

    async def run(self, work: Callable[[Connection], Awaitable[T]], *, patience: float | None = 15) -> T:
        """Runs `work` with a connection, and again with another one if the first breaks.

        A commit whose answer got lost is repeated too, so everything passed in here has to be safe to repeat.
        With `patience=None` it goes on until the task is cancelled. Even then, a statement that is under way runs to
        its end. Breaking it off would leave the connection in a state that takes several round trips to clean up,
        and nobody would know what the statement did.
        """
        started = time.monotonic()
        delay = 0.05
        while True:
            try:
                return await self._undisturbed(self._once(work))
            except Exception as error:
                if not is_transient(error):
                    raise
                if patience is not None and time.monotonic() - started > patience:
                    raise
                log.warning("database: %s, trying again", error or type(error).__name__)
            await asyncio.sleep(delay * random.uniform(0.5, 1.5))
            delay = min(delay * 2, 2)

    async def _once(self, work: Callable[[Connection], Awaitable[T]]) -> T:
        async with self.connection() as connection:
            try:
                return await work(connection)
            except asyncpg.InternalClientError:
                connection.terminate()  # Or the pool would hand it out again.
                raise

    async def _undisturbed(self, work: Coroutine[Any, Any, T]) -> T:
        task = asyncio.create_task(work)
        self._under_way.add(task)
        task.add_done_callback(self._ended)
        await asyncio.wait([task])  # Unlike `await task`, this does not cancel the task when it is cancelled itself.
        return task.result()

    def _ended(self, task: "asyncio.Task[Any]") -> None:
        self._under_way.discard(task)
        if not task.cancelled():
            task.exception()  # Marks it as seen, for the case that nobody waits for it any more.

    # Migrations

    async def migrate(self) -> list[str]:
        """Brings the tables up to date and returns the names of what was applied.

        Everything happens in one transaction under one lock, so any number of processes may do this at once.
        """
        applied = []
        connection = await self.connect()
        try:
            async with connection.transaction():
                await connection.execute("SELECT pg_advisory_xact_lock($1)", MIGRATION_LOCK)
                if await connection.fetchval("SELECT to_regclass('holdfast.migrations')") is None:
                    await connection.execute(
                        "CREATE SCHEMA IF NOT EXISTS holdfast; CREATE TABLE holdfast.migrations "
                        "(version int PRIMARY KEY, name text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now())"
                    )
                current = await connection.fetchval("SELECT coalesce(max(version), 0) FROM holdfast.migrations")
                for version, name, sql in migrations():
                    if version > current:
                        await connection.execute(sql)
                        await connection.execute(
                            "INSERT INTO holdfast.migrations (version, name) VALUES ($1, $2)", version, name
                        )
                        applied.append(name)
        finally:
            await connection.close()
        return applied

    async def check_schema(self) -> None:
        async def read(connection: Connection) -> Any:
            if await connection.fetchval("SELECT to_regclass('holdfast.migrations')") is None:
                return 0
            return await connection.fetchval("SELECT coalesce(max(version), 0) FROM holdfast.migrations")

        current, needed = await self.run(read), migrations()[-1][0]
        if current < needed:
            raise SchemaError(
                f"The database has version {current} of the Holdfast tables, and this version of the library needs "
                f"{needed}. Run `holdfast migrate`."
            )


async def _keep_session(connection: Any) -> None:
    pass


def migrations() -> list[tuple[int, str, str]]:
    """Version, name and SQL of every migration, oldest first."""
    files = [f for f in resources.files("holdfast").joinpath("migrations").iterdir() if f.name.endswith(".sql")]
    return sorted((int(f.name.split("_")[0]), f.name.removesuffix(".sql"), f.read_text()) for f in files)


class Listener:
    """Hears notifications on a connection of its own, and reconnects when it drops.

    Notifications only make things faster. Whoever uses this has to look into the tables from time to time as well,
    since what is sent while the connection is down is gone.
    """

    def __init__(self, database: Database) -> None:
        self._database = database
        self._callbacks: set[Callable[[str], None]] = set()
        self._task: asyncio.Task[None] | None = None

    @contextlib.contextmanager
    def subscribe(self, callback: Callable[[str], None]) -> Any:
        """Calls `callback` with each message, and with an empty one when messages may have been missed."""
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._listen(), name="holdfast-listener")
        self._callbacks.add(callback)
        try:
            yield
        finally:
            self._callbacks.discard(callback)

    async def close(self) -> None:
        if self._task is not None:
            self._task.cancel()
            await asyncio.wait([self._task])

    def _tell(self, message: str) -> None:
        for callback in list(self._callbacks):
            callback(message)

    async def _listen(self) -> None:
        delay = 0.1
        while True:
            connection = None
            try:
                connection = await self._database.connect()
                closed = asyncio.Event()
                connection.add_termination_listener(lambda _, closed=closed: closed.set())
                await connection.add_listener(CHANNEL, lambda _c, _pid, _channel, message: self._tell(str(message)))
                self._tell("")
                delay = 0.1
                await closed.wait()
            except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as error:
                log.warning("listener: %s", error or type(error).__name__)
            finally:
                if connection is not None and not connection.is_closed():
                    connection.terminate()
            await asyncio.sleep(delay)
            delay = min(delay * 2, 5)
