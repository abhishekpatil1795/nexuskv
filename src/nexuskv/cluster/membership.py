"""Strictly versioned trusted membership and a Linux process fence."""

import fcntl
import json
import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

from nexuskv.core.commands import validate
from nexuskv.core.store import CommandError
from nexuskv.persistence.journal import durable_directory
from nexuskv.ratelimit.engine import authorize
from nexuskv.security import NAME, Principal

from .hashing import Ring


@dataclass(frozen=True, slots=True)
class Member:
    shard: str
    primary: str
    replica: str
    epoch: int = 1
    rate_blocked: bool = False
    rate_blocked_since: int = 0


class Membership:
    def __init__(self, content: dict) -> None:
        self.content = content
        self.version = content["version"]
        self.virtual_nodes = content.get("virtual_nodes", 256)
        self.nodes: dict[str, str] = dict(content["nodes"])
        members = [Member(**item) for item in content["shards"]]
        self.members = {member.shard: member for member in members}
        self.order = sorted(self.members)
        used = [node for member in members for node in (member.primary, member.replica) if node]
        if (
            type(self.version) is not int
            or not 1 <= self.version < 2**31
            or not 1 <= len(members) <= 128
            or len(self.members) != len(members)
            or len(set(used)) != len(used)
            or set(used) != set(self.nodes)
            or any(not NAME.fullmatch(name) or name in {".", ".."} for name in self.nodes)
            or any(
                not NAME.fullmatch(member.shard)
                or member.epoch < 1
                or member.primary not in self.nodes
                for member in members
            )
        ):
            raise ValueError("invalid membership")
        for address in self.nodes.values():
            url = urlsplit(address)
            if (
                url.scheme not in {"http", "https"}
                or not url.hostname
                or url.username
                or url.query
                or url.fragment
                or url.path not in {"", "/"}
            ):
                raise ValueError("invalid node URL")
        self.ring = Ring(self.order, self.virtual_nodes)

    @classmethod
    def read(cls, path: Path) -> "Membership":
        return cls(json.loads(path.read_text()))

    def member_for(self, node: str) -> Member:
        for member in self.members.values():
            if node in {member.primary, member.replica}:
                return member
        raise ValueError("node is absent from current membership")

    def owner(self, parts: list[bytes], principal: Principal, max_key: int, max_value: int) -> str:
        command, keys = validate(parts, max_key, max_value)
        if command == b"RATE_LIMIT":
            identity, policy, _, _ = authorize(parts[1:], principal)
            return self.ring.route(f"{policy}:{identity}".encode())
        if not keys:
            raise ValueError("command requires explicit metadata shard")
        owner = self.ring.route(keys[0])
        if any(self.ring.route(key) != owner for key in keys[1:]):
            raise CommandError("multi-key command spans primary shards", "CROSSSHARD")
        return owner

    def directory(self, root: Path, node: str) -> Path:
        return root / "data" / f"v{self.version}" / node


@contextmanager
def fence(path: Path, *, exclusive: bool, blocking: bool = False) -> Iterator[None]:
    """All participants must use the same persistent lock inode."""
    durable_directory(path.parent)
    fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        try:
            mode = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
            fcntl.flock(fd, mode if blocking else mode | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("fencing lock held by a running participant") from exc
        yield
    finally:
        os.close(fd)
