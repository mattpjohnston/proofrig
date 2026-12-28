"""Pure-stdlib process-group, pipe-draining, and socket accept-loop helpers."""

from __future__ import annotations

import contextlib
import os
import selectors
import socket
import threading
from collections.abc import Callable
from typing import cast


def pgroup_alive(pid_or_pgid: int) -> bool:
    """Return True if at least one process in process group `pid_or_pgid` still exists."""
    try:
        os.killpg(pid_or_pgid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def drain_pipe_selector(sel: selectors.BaseSelector, *, timeout: float, max_bytes: int) -> None:
    """Read available chunks from registered non-blocking fds, keeping at most `max_bytes` tail bytes."""
    for key, _ in sel.select(timeout=max(0.0, timeout)):
        try:
            chunk = os.read(key.fd, 8192)
        except BlockingIOError:
            continue
        except OSError:
            with contextlib.suppress(KeyError, ValueError):
                sel.unregister(key.fd)
            continue
        if not chunk:
            with contextlib.suppress(KeyError, ValueError):
                sel.unregister(key.fd)
            continue
        buf = cast(bytearray, key.data)
        buf.extend(chunk)
        if len(buf) > max_bytes:
            del buf[: len(buf) - max_bytes]


def run_accept_loop(
    srv: socket.socket,
    stop_event: threading.Event,
    handle_client: Callable[[socket.socket], None],
    workers: list[threading.Thread],
) -> None:
    """Accept sockets until `stop_event` is set or `srv` closes, spawning a daemon thread per client."""
    while not stop_event.is_set():
        try:
            client, _ = srv.accept()
        except TimeoutError:
            continue
        except OSError:
            break
        worker = threading.Thread(target=handle_client, args=(client,), daemon=True)
        worker.start()
        workers.append(worker)
