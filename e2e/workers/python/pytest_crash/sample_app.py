"""A charge outside a step and one whose checkpoint survives a crash before completion."""

import ripresa

app = ripresa.App()
charges: list[str] = []


@app.task("unsafe_charge")
async def unsafe_charge(ctx: ripresa.Context, order: str) -> int:
    charges.append(order)
    return ctx.epoch


@app.task("safe_charge")
async def safe_charge(ctx: ripresa.Context, order: str) -> int:
    await ctx.step("charge", lambda: charges.append(order))
    return ctx.epoch
