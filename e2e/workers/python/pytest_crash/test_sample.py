"""Run with pytest -p durabo.testing.pytest -o durabo_app=sample_app:app. Only unsafe should fail."""

from types import ModuleType

import pytest
from durabo import testing
from sample_app import charges, safe_charge, unsafe_charge


@pytest.mark.asyncio
@pytest.mark.parametrize("order", ["uninterrupted", "safe", "unsafe"])
async def test_charge_once(order: str, durabo_worker: testing.InProcessWorker, durabo_faults: ModuleType) -> None:
    crash = order != "uninterrupted"
    if crash:
        # A boundary observer raising here ends the attempt after the handler returned.
        durabo_faults.arm("before_complete", "raise")
    handler = safe_charge if order == "safe" else unsafe_charge
    ref = await handler.enqueue(order)
    await durabo_worker.drain(auto_advance=True)
    await durabo_worker.until(ref, "succeeded")
    assert durabo_faults.fired("before_complete") == int(crash)
    assert await ref.result() == (2 if crash else 1)
    count = charges.count(order)
    assert count == 1, f"charge effect ran {count} times for {order}, expected once"
