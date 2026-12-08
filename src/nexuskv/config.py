"""Trusted policy and resource configuration."""

import json
import os
from dataclasses import dataclass, field
from pathlib import Path

from .ratelimit.algorithms import Policy
from .security import NAME


@dataclass(frozen=True, slots=True)
class Settings:
    max_key: int = 1024
    max_value: int = 1 << 20
    cache_budget: int = 16 << 20
    rate_budget: int = 4 << 20
    eviction: str = "lru"
    fsync: str = "always"
    require_ack: bool = False
    snapshot_seconds: int = 120
    policies: dict[str, Policy] = field(
        default_factory=lambda: {
            "default": Policy("token_bucket", 12, 1000, 4),
            "fixed": Policy("fixed", 20, 10_000),
            "exact": Policy("sliding_log", 20, 10_000),
            "approx": Policy("sliding_counter", 20, 10_000),
        }
    )

    def __post_init__(self) -> None:
        if (
            not 1 <= self.max_key <= 8192
            or not 1 <= self.max_value <= 1 << 20
            or not 0 <= self.cache_budget <= 32 << 20
            or not 0 <= self.rate_budget <= 8 << 20
            or not 0 <= self.snapshot_seconds <= 86_400
            or self.fsync not in {"always", "second", "os"}
            or self.eviction not in {"lru", "noeviction"}
            or any(not NAME.fullmatch(name) for name in self.policies)
        ):
            raise ValueError("invalid settings")

    @classmethod
    def read(cls, path: Path | None) -> "Settings":
        raw = json.loads(path.read_text()) if path else {}
        if "policies" in raw:
            raw["policies"] = {name: Policy(**policy) for name, policy in raw["policies"].items()}
        if "NEXUS_FSYNC" in os.environ:
            raw["fsync"] = os.environ["NEXUS_FSYNC"]
        if "NEXUS_REPLICA_ACK" in os.environ:
            raw["require_ack"] = os.environ["NEXUS_REPLICA_ACK"] == "1"
        return cls(**raw)
