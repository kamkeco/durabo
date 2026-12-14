"""A producer client's first call (an enqueue, which opens its pool) on DURABO_DSN: prints what
happened as one JSON line, the session-settings refusal's message and findings included (core
contract, section 6, item 2; tests/sdk-python/session-settings.e2e.ts)."""

from __future__ import annotations

import asyncio
import json
import os

import durabo

app = durabo.App(os.environ["DURABO_DSN"])


@app.task("noop", queue="settings")
async def noop(ctx: durabo.Context, x: int) -> int:
    return x


async def main() -> None:
    try:
        await noop.enqueue(1)
        print(json.dumps({"ok": True}))
    except durabo.SessionSettingsError as exc:
        print(json.dumps({"error": type(exc).__name__, "message": str(exc), "found": exc.found}))
    finally:
        await app.close()


if __name__ == "__main__":
    asyncio.run(main())
