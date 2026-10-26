"""Code nhóm viết (không thuộc thuml).

Đo thời gian chạy bằng time.perf_counter().
"""
from __future__ import annotations

import time


class Timer:
    """Context manager; sau khi thoát, `.seconds` là thời gian đã trôi qua."""

    def __init__(self) -> None:
        self.seconds: float = 0.0
        self._start: float | None = None

    def __enter__(self) -> "Timer":
        self._start = time.perf_counter()
        return self

    def __exit__(self, *exc) -> None:
        self.seconds = time.perf_counter() - self._start
