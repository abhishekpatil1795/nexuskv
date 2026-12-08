"""Binary storage. A shard owns this object and serializes every call."""

import heapq
from collections.abc import Mapping
from dataclasses import dataclass

from .clock import Clock
from .lru import LRU


class CommandError(Exception):
    def __init__(self, message: str, code: str = "ERR") -> None:
        super().__init__(message)
        self.code = code


@dataclass(frozen=True, slots=True)
class Entry:
    value: bytes
    deadline: int | None = None  # UTC milliseconds


type Changes = dict[bytes, Entry | None]


@dataclass(slots=True)
class Slot:
    entry: Entry
    serial: int
    version: int
    local_deadline: int | None


class Store:
    def __init__(
        self,
        clock: Clock,
        budget: int = 16 << 20,
        eviction: str = "noeviction",
    ) -> None:
        if budget < 0 or eviction not in {"lru", "noeviction"}:
            raise ValueError("invalid cache configuration")
        self.clock = clock
        self.anchor = clock.wall() - clock.monotonic()
        self.budget = budget
        self.eviction = eviction
        self.data: dict[bytes, Slot] = {}
        self.slots: dict[int, bytes] = {}
        self.serial = 0
        self.version = 0
        self.heap: list[tuple[int, int, bytes]] = []
        self.expiring = 0
        self.used = 0
        self.lru = LRU()
        self.hits = self.misses = self.expired = self.evicted = 0

    def utc_now(self) -> int:
        return self.anchor + self.clock.monotonic()

    @staticmethod
    def size(key: bytes, entry: Entry) -> int:
        return len(key) + len(entry.value) + 192 + 64 * (entry.deadline is not None)

    def apply(self, changes: Mapping[bytes, Entry | None]) -> None:
        """Apply resolved changes, including explicit victims, without running eviction."""
        mono = self.clock.monotonic()
        wall = self.anchor + mono
        for key, entry in changes.items():
            old = self.data.get(key)
            if old is not None:
                self.used -= self.size(key, old.entry)
                self.expiring -= old.local_deadline is not None
            if entry is None:
                if old is not None:
                    del self.data[key]
                    del self.slots[old.serial]
                    self.lru.remove(key)
                continue
            self.version += 1
            if old is None:
                self.serial += 1
                self.slots[self.serial] = key
            serial = old.serial if old else self.serial
            local = old.local_deadline if old and old.entry.deadline == entry.deadline else None
            if entry.deadline is not None and local is None:
                local = mono + max(0, entry.deadline - wall)
            self.data[key] = Slot(entry, serial, self.version, local)
            self.lru.touch(key)
            self.used += self.size(key, entry)
            if local is not None:
                self.expiring += 1
                heapq.heappush(self.heap, (local, self.version, key))
        if len(self.heap) > max(128, 3 * self.expiring):
            self.heap = [
                (slot.local_deadline, slot.version, key)
                for key, slot in self.data.items()
                if slot.local_deadline is not None
            ]
            heapq.heapify(self.heap)

    def delete_expired(self, key: bytes, changes: Changes) -> Slot | None:
        slot = self.data.get(key)
        if slot and slot.local_deadline is not None:
            if self.clock.monotonic() >= slot.local_deadline:
                changes[key] = None
                self.apply({key: None})
                self.expired += 1
                return None
        return slot

    def lookup(self, key: bytes, changes: Changes, *, touch: bool = False) -> Slot | None:
        slot = self.delete_expired(key, changes)
        if touch:
            if slot is None:
                self.misses += 1
            else:
                self.hits += 1
                self.lru.touch(key)
        return slot

    def sweep(self, limit: int = 128) -> Changes:
        now = self.clock.monotonic()
        changes: Changes = {}
        for _ in range(limit):
            if not self.heap or self.heap[0][0] > now:
                break
            _, version, key = heapq.heappop(self.heap)
            slot = self.data.get(key)
            if slot and slot.version == version:
                changes[key] = None
        self.apply(changes)
        self.expired += len(changes)
        return changes

    def write(self, updates: Changes, changes: Changes) -> None:
        """Plan the entire memory decision before applying any updates or evictions."""
        target = self.used
        for key, entry in updates.items():
            old = self.data.get(key)
            target += self.size(key, entry) if entry is not None else 0
            target -= self.size(key, old.entry) if old else 0
        victims: Changes = {}
        if target > self.budget and self.eviction == "lru":
            for key in self.lru:
                if key not in updates:
                    victims[key] = None
                    target -= self.size(key, self.data[key].entry)
                    if target <= self.budget:
                        break
        if target > self.budget:
            raise CommandError("cache memory budget exceeded", "OOM")
        self.apply(victims | updates)
        changes.update(victims | updates)
        self.evicted += len(victims)

    def scan(self, cursor: int, count: int, changes: Changes) -> tuple[int, list[bytes]]:
        end = min(self.serial, cursor + count)
        keys = []
        for serial in range(cursor + 1, end + 1):
            key = self.slots.get(serial)
            if key is not None and self.delete_expired(key, changes):
                keys.append(key)
        return (end if end < self.serial else 0), keys

    def remaining(self, slot: Slot | None) -> int:
        if slot is None:
            return -2
        if slot.local_deadline is None:
            return -1
        return max(0, slot.local_deadline - self.clock.monotonic())
