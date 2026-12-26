from holdfast import App, Connection, Context

app = App()


async def nothing(n: int) -> int:
    return n


async def nothing_in_transaction(connection: Connection, n: int) -> int:
    return n


@app.workflow
async def steps(ctx: Context, count: int) -> int:
    for n in range(count):
        await ctx.step(nothing, n)
    return count


@app.workflow
async def transactions(ctx: Context, count: int) -> int:
    for n in range(count):
        await ctx.transaction(nothing_in_transaction, n)
    return count


@app.workflow
async def side_by_side(ctx: Context, count: int) -> int:
    return len(await ctx.gather(*(ctx.step(nothing, n) for n in range(count)), limit=10))


@app.workflow
async def replay(ctx: Context, count: int) -> int:
    for n in range(count):
        await ctx.step(nothing, n)
    await ctx.wait_for("go")
    return count


@app.workflow
async def ping(ctx: Context) -> None:
    await ctx.wait_for("ping")
