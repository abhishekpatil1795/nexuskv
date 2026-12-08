"""Checksummed records and atomic generation switches for snapshots and AOF."""

import hashlib
import json
import os
import re
import struct
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, BinaryIO

MAGIC = b"NXK1"
HEADER = struct.Struct(">4sQQI")  # format version, epoch, sequence, body length
DIGEST = 32
MAX_BODY = 128 << 20


class Corruption(ValueError):
    """Persistent state failed validation."""


def json_bytes(value: Any) -> bytes:
    return json.dumps(value, separators=(",", ":"), sort_keys=True, allow_nan=False).encode()


def record(epoch: int, offset: int, body: dict[str, Any]) -> bytes:
    payload = json_bytes(body)
    if len(payload) > MAX_BODY:
        raise ValueError("record exceeds persistence limit")
    header = HEADER.pack(MAGIC, epoch, offset, len(payload))
    return header + hashlib.sha256(header).digest() + payload + hashlib.sha256(payload).digest()


def records(
    stream: BinaryIO,
    *,
    truncate_tail: bool = False,
    before_repair: Callable[[], None] | None = None,
) -> Iterator[tuple[int, int, dict[str, Any]]]:
    while True:
        start = stream.tell()
        header = stream.read(HEADER.size + DIGEST)
        if not header:
            return
        if len(header) != HEADER.size + DIGEST:
            break
        fields = header[: HEADER.size]
        if hashlib.sha256(fields).digest() != header[HEADER.size :]:
            raise Corruption(f"header checksum mismatch at byte {start}")
        magic, epoch, offset, size = HEADER.unpack(fields)
        if magic != MAGIC or epoch < 1 or size > MAX_BODY:
            raise Corruption(f"invalid version, epoch or record size at byte {start}")
        body = stream.read(size + DIGEST)
        if len(body) != size + DIGEST:
            break
        if hashlib.sha256(body[:size]).digest() != body[size:]:
            raise Corruption(f"payload checksum mismatch at byte {start}")
        try:
            data = json.loads(body[:size])
        except (UnicodeError, ValueError) as exc:
            raise Corruption(f"invalid payload at byte {start}") from exc
        if not isinstance(data, dict):
            raise Corruption(f"invalid record shape at byte {start}")
        yield epoch, offset, data
    if not truncate_tail:
        raise Corruption(f"incomplete record at byte {start}")
    if before_repair is not None:
        before_repair()
    stream.truncate(start)
    stream.flush()
    os.fsync(stream.fileno())


def sync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def durable_directory(path: Path) -> None:
    if path.is_dir():
        return
    durable_directory(path.parent)
    path.mkdir(mode=0o700, exist_ok=True)
    sync_dir(path.parent)


def atomic_write(path: Path, content: bytes) -> None:
    temp = path.with_name(f".{path.name}.{uuid.uuid4().hex}")
    try:
        fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "wb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp, path)
        sync_dir(path.parent)
    finally:
        temp.unlink(missing_ok=True)


class Journal:
    """One owner, serialized by the shard. Disk I/O runs outside its event loop."""

    def __init__(self, path: Path, epoch: int, fsync: str = "always") -> None:
        if fsync not in {"always", "second", "os"}:
            raise ValueError("invalid fsync policy")
        self.path = path
        self.manifest = path / "CURRENT"
        self.fsync = fsync
        self.repaired_bytes = 0
        self.last_sync = time.monotonic()
        durable_directory(path)
        if not self.manifest.exists():
            if any(path.glob("*.snapshot")) or any(path.glob("*.aof")):
                raise Corruption("generation files exist without CURRENT")
            self.install(epoch, 0, {"kv": [], "rate": []})
        self.generation = self.manifest.read_text().strip()
        if not re.fullmatch(r"[a-f0-9]{32}", self.generation):
            raise Corruption("invalid generation manifest")
        if not self.log_path.is_file() or not self.snapshot_path.is_file():
            raise Corruption("generation files missing")

    @property
    def log_path(self) -> Path:
        return self.path / f"{self.generation}.aof"

    @property
    def snapshot_path(self) -> Path:
        return self.path / f"{self.generation}.snapshot"

    def recover(self) -> Iterator[tuple[int, int, dict[str, Any]]]:
        with self.snapshot_path.open("rb") as stream:
            snapshot = list(records(stream))
        if len(snapshot) != 1:
            raise Corruption("expected exactly one snapshot record")
        epoch, offset, _ = snapshot[0]
        yield snapshot[0]
        with self.log_path.open("r+b") as stream:
            initial = os.fstat(stream.fileno()).st_size
            for row in records(stream, truncate_tail=True, before_repair=self.mark_uncertain):
                if row[0] != epoch or row[1] != offset + 1:
                    raise Corruption("AOF epoch mismatch or offset gap")
                offset = row[1]
                yield row
            self.repaired_bytes = initial - os.fstat(stream.fileno()).st_size

    @property
    def uncertain(self) -> Path:
        return self.path / "RATE_UNCERTAIN"

    def mark_uncertain(self) -> None:
        if not self.uncertain.exists():
            atomic_write(self.uncertain, b"truncated journal tail\n")

    def append(
        self, epoch: int, offset: int, body: dict[str, Any], *, durable: bool = False
    ) -> None:
        with self.log_path.open("ab") as stream:
            stream.write(record(epoch, offset, body))
            stream.flush()
            if self.fsync == "always" or durable:
                os.fsync(stream.fileno())

    def sync(self, *, force: bool = False) -> None:
        now = time.monotonic()
        if force or (self.fsync == "second" and now - self.last_sync >= 1):
            with self.log_path.open("r+b") as stream:
                os.fsync(stream.fileno())
            self.last_sync = now

    def install(self, epoch: int, offset: int, body: dict[str, Any]) -> None:
        previous = getattr(self, "generation", None)
        generation = uuid.uuid4().hex
        atomic_write(self.path / f"{generation}.snapshot", record(epoch, offset, body))
        atomic_write(self.path / f"{generation}.aof", b"")
        atomic_write(self.manifest, (generation + "\n").encode())
        self.generation = generation
        if previous is not None:
            (self.path / f"{previous}.snapshot").unlink()
            (self.path / f"{previous}.aof").unlink()
            sync_dir(self.path)
