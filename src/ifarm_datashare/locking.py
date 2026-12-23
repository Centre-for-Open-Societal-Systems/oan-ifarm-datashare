"""One writer at a time: the consumer and `retry` share the state on disk."""
from __future__ import annotations

import os
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from .registry import RegistryUnavailable

# Held for one event, registry calls included; those time out, so this is plenty.
WAIT_SECONDS = 600


class StateBusy(RegistryUnavailable):
    """Another process kept the state locked too long; handled like an outage: try again later."""


@contextmanager
def exclusive(path: Path, wait_seconds: float = WAIT_SECONDS) -> Iterator[None]:
    """Hold an exclusive lock on ``path``; the system releases it if the process dies."""
    with open(path, "a+b") as handle:
        handle.seek(0)
        deadline = time.monotonic() + wait_seconds
        while not _try_lock(handle):
            if time.monotonic() >= deadline:
                raise StateBusy(f"{path} still locked by another process after {wait_seconds:.0f}s")
            time.sleep(0.2)
        try:
            yield
        finally:
            handle.seek(0)
            _unlock(handle)


def _try_lock(handle) -> bool:
    try:
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except OSError:
        return False


def _unlock(handle) -> None:
    if os.name == "nt":
        import msvcrt

        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
    else:
        import fcntl

        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
