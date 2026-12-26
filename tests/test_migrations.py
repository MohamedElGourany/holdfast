import asyncio
import uuid

import pytest

from holdfast import App, Context, Holdfast, SchemaError, Worker

from .conftest import _execute, dsn_of


async def test_many_processes_can_migrate_at_once(server: str) -> None:
    name = f"holdfast_test_{uuid.uuid4().hex[:12]}"
    await _execute(f"CREATE DATABASE {name}")
    try:
        async with Holdfast(dsn_of(name)) as holdfast:
            applied = await asyncio.gather(*(holdfast.migrate() for _ in range(8)))
            assert sorted(len(names) for names in applied) == [0] * 7 + [1]
            assert await holdfast.migrate() == []
            await holdfast.database.check_schema()
    finally:
        await _execute(f"DROP DATABASE {name} WITH (FORCE)")


async def test_says_what_to_do_when_the_tables_are_missing(server: str) -> None:
    name = f"holdfast_test_{uuid.uuid4().hex[:12]}"
    await _execute(f"CREATE DATABASE {name}")
    app = App()

    @app.workflow
    async def nothing(ctx: Context) -> None: ...

    try:
        async with Holdfast(dsn_of(name)) as holdfast:
            with pytest.raises(SchemaError, match="holdfast migrate"):
                await Worker(holdfast, app).run()
            with pytest.raises(SchemaError, match="holdfast migrate"):
                await holdfast.start(nothing())
    finally:
        await _execute(f"DROP DATABASE {name} WITH (FORCE)")
