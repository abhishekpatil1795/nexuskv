"""Clocks expose milliseconds in two independent time domains."""

import time
from typing import Protocol


class Clock(Protocol):
    def wall(self) -> int: ...
    def monotonic(self) -> int: ...


class SystemClock:
    def wall(self) -> int:
        return time.time_ns() // 1_000_000

    def monotonic(self) -> int:
        return time.monotonic_ns() // 1_000_000
