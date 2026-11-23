"""Fixture chung cho test đồng thời của ingest (không chờ thật)."""
import threading

import pytest


@pytest.fixture
def spy_lock():
    """Lớp lock giống `threading.Lock`; `contended` được set khi có luồng phải chờ lock đang bị giữ."""

    class SpyLock:
        contended = threading.Event()

        def __init__(self):
            self._lock = threading.Lock()

        def __enter__(self):
            if not self._lock.acquire(blocking=False):
                SpyLock.contended.set()
                self._lock.acquire()

        def __exit__(self, *exc):
            self._lock.release()

    return SpyLock
