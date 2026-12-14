"""A sample project's tests using every fixture of durabo.testing.pytest (Python round 15, item 4)."""

from __future__ import annotations

from types import ModuleType

import psycopg
import pytest
from durabo import App, testing
from sample_app import charged, sample_order


@pytest.mark.asyncio
async def test_an_order_ships_a_day_later(
    durabo_db: str, durabo_app: App, durabo_clock: testing.VirtualClock, durabo_worker: testing.InProcessWorker
) -> None:
    assert durabo_app.dsn == durabo_db
    ref = await sample_order.enqueue({"id": "A1"})
    await durabo_worker.drain(auto_advance=True)
    await durabo_worker.until(ref, "succeeded")
    assert await ref.result() == {"receipt": "receipt-A1", "shipped": True}
    kinds = [(r.kind, r.name) for r in await testing.history(durabo_app, ref)]
    assert ("step", "charge") in kinds and ("step", "ship") in kinds
    record = await testing.assert_once(durabo_app, ref, "charge")
    assert record.value == {"ok": "receipt-A1"}
    assert charged.count("A1") == 1


@pytest.mark.asyncio
async def test_a_lost_checkpoint_answer_charges_once(
    durabo_app: App, durabo_worker: testing.InProcessWorker, durabo_faults: ModuleType
) -> None:
    durabo_faults.arm("checkpoint.committed_unanswered", "drop_answer")
    ref = await sample_order.enqueue({"id": "B2"})
    await durabo_worker.drain(auto_advance=True)
    await durabo_worker.until(ref, "succeeded")
    assert durabo_faults.fired("checkpoint.committed_unanswered") == 1
    await testing.assert_once(durabo_app, ref, "charge")
    assert charged.count("B2") == 1


def test_the_database_is_a_test_install(durabo_db: str) -> None:
    with psycopg.connect(durabo_db) as conn:
        row = conn.execute("select test_install from durabo.installation").fetchone()
    assert row == (True,)
