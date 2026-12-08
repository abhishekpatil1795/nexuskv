from dataclasses import dataclass

import pytest


@dataclass
class FakeClock:
    utc: int = 1_700_000_000_000
    ticks: int = 0

    def wall(self) -> int:
        return self.utc

    def monotonic(self) -> int:
        return self.ticks

    def advance(self, milliseconds: int) -> None:
        self.utc += milliseconds
        self.ticks += milliseconds


@pytest.fixture
def clock():
    return FakeClock()
