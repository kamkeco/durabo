"""A sample project's tests using every fixture of ripresa.testing.pytest (Python round 15, item 4)."""

from __future__ import annotations

from types import ModuleType

import psycopg
import pytest
from ripresa import App, testing
from sample_app import charged, sample_order


@pytest.mark.asyncio
async def test_an_order_ships_a_day_later(
    ripresa_db: str, ripresa_app: App, ripresa_clock: testing.VirtualClock, ripresa_worker: testing.InProcessWorker
) -> None:
    assert ripresa_app.dsn == ripresa_db
    ref = await sample_order.enqueue({"id": "A1"})
    await ripresa_worker.drain(auto_advance=True)
    await ripresa_worker.until(ref, "succeeded")
    assert await ref.result() == {"receipt": "receipt-A1", "shipped": True}
    kinds = [(r.kind, r.name) for r in await testing.history(ripresa_app, ref)]
    assert ("step", "charge") in kinds and ("step", "ship") in kinds
    record = await testing.assert_once(ripresa_app, ref, "charge")
    assert record.value == {"ok": "receipt-A1"}
    assert charged.count("A1") == 1


@pytest.mark.asyncio
async def test_a_lost_checkpoint_answer_charges_once(
    ripresa_app: App, ripresa_worker: testing.InProcessWorker, ripresa_faults: ModuleType
) -> None:
    ripresa_faults.arm("checkpoint.committed_unanswered", "drop_answer")
    ref = await sample_order.enqueue({"id": "B2"})
    await ripresa_worker.drain(auto_advance=True)
    await ripresa_worker.until(ref, "succeeded")
    assert ripresa_faults.fired("checkpoint.committed_unanswered") == 1
    await testing.assert_once(ripresa_app, ref, "charge")
    assert charged.count("B2") == 1


def test_the_database_is_a_test_install(ripresa_db: str) -> None:
    with psycopg.connect(ripresa_db) as conn:
        row = conn.execute("select test_install from ripresa.installation").fetchone()
    assert row == (True,)
