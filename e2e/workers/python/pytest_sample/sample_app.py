"""A sample project's app, for the pytest plugin's test (Python round 15, item 4)."""

from __future__ import annotations

from typing import Any

import ripresa

app = ripresa.App()
charged: list[str] = []


@app.task("sample_order", queue="sample")
async def sample_order(ctx: ripresa.Context, order: dict[str, Any]) -> dict[str, Any]:
    def charge() -> str:
        charged.append(order["id"])
        return f"receipt-{order['id']}"

    receipt = await ctx.step("charge", charge)
    await ctx.sleep(86_400)  # a day before shipping
    shipped = await ctx.step("ship", lambda: True)
    return {"receipt": receipt, "shipped": shipped}
