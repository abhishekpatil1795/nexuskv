"""Stable 128-bit consistent hash ring with deterministic collision probing."""

from bisect import bisect_left
from collections.abc import Iterable
from hashlib import blake2b

MASK = 2**128 - 1


def digest(key: bytes) -> int:
    return int.from_bytes(blake2b(key, digest_size=16).digest(), "big")


class Ring:
    def __init__(self, shards: Iterable[str], virtual_nodes: int = 256) -> None:
        if not 1 <= virtual_nodes <= 4096:
            raise ValueError("invalid virtual node count")
        points: dict[int, str] = {}
        for shard in sorted(set(shards)):
            for index in range(virtual_nodes):
                token = digest(f"{shard}:{index}".encode())
                while token in points:
                    token = (token + 1) & MASK
                points[token] = shard
        if not points:
            raise ValueError("hash ring needs at least one shard")
        self.points = sorted(points)
        self.owners = [points[token] for token in self.points]

    def route(self, key: bytes) -> str:
        return self.owners[bisect_left(self.points, digest(key)) % len(self.points)]
