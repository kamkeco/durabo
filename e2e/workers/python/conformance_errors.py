"""Error classes the conformance runner raises (conformance_handlers.thrown): one per error type a
scenario's handlers raise, retryable or not, all made at ``start`` (``register``) so that a runner
process replaying another's checkpoints has them too.

A rebuildable class is importable, as Python users write them: an attribute of this module (a
retryable one) or of ``conformance_errors_final`` (a ``NonRetryable`` one) under its own name, so its
qualified name, the ``type`` the SDK stores, is the scenario's type. An unrebuildable one claims a
module that doesn't exist, so the SDK can't import it on replay and hands the handler a
``StepError`` instead, on the first run too (STATUS, "Step failures replay exactly").
"""

from __future__ import annotations

from typing import Any

from ripresa import NonRetryable

import conformance_errors_final

LOST_MODULE = "conformance_errors_unregistered"
"""The module an unrebuildable class names: there is no such module to import it from."""


class Unsupported(Exception):
    """An instruction or option the Python runner doesn't map: the runner's limit, never the SDK's."""


_classes: dict[tuple[str, bool, bool], type[Exception]] = {}


def error_class(name: str, retryable: bool, rebuildable: bool = True) -> type[Exception]:
    key = (name, retryable, rebuildable)
    cls = _classes.get(key)
    if cls is None:
        module = (__name__ if retryable else conformance_errors_final.__name__) if rebuildable else LOST_MODULE
        base: type[Exception] = Exception if retryable else NonRetryable
        cls = type(name, (base,), {"__module__": module, "__qualname__": name})
        if rebuildable:
            holder = globals() if retryable else vars(conformance_errors_final)
            if holder.get(name, cls) is not cls:
                raise Unsupported(f"error type {name} clashes with a name of the runner's module {module}")
            holder[name] = cls
        _classes[key] = cls
    return cls


def register(handlers: dict[str, list[dict[str, Any]]]) -> None:
    """Makes every error class the handlers raise, before any replay needs to rebuild one."""
    for instructions in handlers.values():
        for ins in instructions:
            for member in ins.get("steps", [ins]):
                raises = member.get("raises")
                if raises is not None:
                    error_class(
                        str(raises["error"]["type"]),
                        raises.get("retryable", True) is not False,
                        raises.get("rebuildable", True) is not False,
                    )
                elif member.get("op") in ("fail", "keep_going") and member.get("error") is not None:
                    error_class(
                        str(member["error"]["type"]),
                        member.get("retryable", True) is not False or member.get("op") == "keep_going",
                    )
