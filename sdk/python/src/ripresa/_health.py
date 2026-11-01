"""``Worker.health()`` and its opt-in HTTP endpoint (``health_port=``), for a supervisor's probes
(Kubernetes' liveness and readiness probes, say).

The endpoint runs on the worker's own event loop with the standard library's asyncio streams, on
127.0.0.1 unless ``health_host`` says otherwise. ``GET /livez`` answers 200 while the worker is live
and ``GET /readyz`` 200 while it's ready, 503 otherwise, each with the JSON body of ``Health`` and
the worker's id. Neither body holds a payload value, or any value the application gave the SDK:
the reasons are fixed words and durations. An event loop that something blocks doesn't answer at
all, which a probe's timeout counts as a failure.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Final

_STATUS: Final = {200: "OK", 404: "Not Found", 405: "Method Not Allowed", 503: "Service Unavailable"}
_PATHS: Final = {"/livez": "live", "/readyz": "ready"}
_READ_TIMEOUT: Final = 5.0
"""Seconds a probe gets for each line of its request."""
_MAX_HEADERS: Final = 100


@dataclass(frozen=True)
class Health:
    """What ``Worker.health()`` says about the worker.

    * ``live``: its loops are running (the claim loop, the tick loop, and lease renewal's threads)
      and the claim loop passed within its bound: outside its waits (for work, a free slot, the
      poll or a back-off), no pass took longer than ``liveness_bound``. A supervisor restarts a
      worker that isn't live. A worker that is starting, draining or stopping is live.
    * ``ready``: it is live, registered, its pool answered within the last ``max(5 s, lease / 3)``
      (the tick loop calls it every second), lease renewal is connected (or holds no lease yet),
      and it isn't draining or stopping.
    * ``live_reasons`` and ``ready_reasons`` say why not, in words that hold no value; both are
      empty when all is well. Each of ``live_reasons`` is one of ``ready_reasons`` too.
    """

    live: bool
    ready: bool
    live_reasons: tuple[str, ...] = ()
    ready_reasons: tuple[str, ...] = ()

    def to_json(self) -> dict[str, Any]:
        """The endpoint's body, without the worker's id."""
        return {
            "live": self.live,
            "ready": self.ready,
            "live_reasons": list(self.live_reasons),
            "ready_reasons": list(self.ready_reasons),
        }


async def serve(host: str, port: int, health: Callable[[], Health], worker_id: str) -> asyncio.Server:
    """Starts the endpoint on ``host:port`` (port 0: any free port); the caller closes it. Each
    request gets one answer, then the connection closes. A probe that sends too much, too slowly
    or not at all gets nothing."""

    async def answer(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            request = await asyncio.wait_for(reader.readline(), _READ_TIMEOUT)
            for _ in range(_MAX_HEADERS):  # the headers, ignored, up to the blank line
                if not (await asyncio.wait_for(reader.readline(), _READ_TIMEOUT)).strip():
                    break
            method, target = [*request.decode("latin-1").split(), "", ""][:2]
            path = target.split("?", 1)[0]
            body: dict[str, Any]
            if method not in ("GET", "HEAD"):
                status, body = 405, {"error": "only GET and HEAD are answered"}
            elif path not in _PATHS:
                status, body = 404, {"error": "GET /livez or /readyz"}
            else:
                now = health()
                good = now.live if _PATHS[path] == "live" else now.ready
                status, body = (200 if good else 503), {**now.to_json(), "worker_id": worker_id}
            data = json.dumps(body).encode()
            head = (
                f"HTTP/1.1 {status} {_STATUS[status]}\r\nContent-Type: application/json\r\n"
                f"Content-Length: {len(data)}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n"
            )
            writer.write(head.encode("ascii") + (b"" if method == "HEAD" else data))
            await writer.drain()
        except (asyncio.TimeoutError, OSError, ValueError, UnicodeError):
            pass  # a probe that hung up, sent too long a line or too little in time
        finally:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

    return await asyncio.start_server(answer, host, port)
