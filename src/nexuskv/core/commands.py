"""Validation and synchronous single-shard command execution."""

import re

from .store import Changes, CommandError, Entry, Store

type Reply = bytes | int | str | list[Reply] | None
INTEGER = re.compile(rb"-?[0-9]+")
MIN_INT, MAX_INT = -(2**63), 2**63 - 1
ARITY = {
    b"PING": (0, 1),
    b"GET": (1, 1),
    b"SET": (2, 5),
    b"DEL": (1, 127),
    b"EXISTS": (1, 127),
    b"INCR": (1, 1),
    b"DECR": (1, 1),
    b"SETNX": (2, 2),
    b"EXPIRE": (2, 2),
    b"PEXPIRE": (2, 2),
    b"TTL": (1, 1),
    b"PTTL": (1, 1),
    b"PERSIST": (1, 1),
    b"MGET": (1, 127),
    b"MSET": (2, 126),
    b"SCAN": (1, 2),
    b"INFO": (0, 0),
    b"DBSIZE": (0, 0),
    b"RATE_LIMIT": (3, 4),
}


def integer(value: bytes) -> int:
    if len(value) > 20 or not INTEGER.fullmatch(value):
        raise CommandError("invalid signed 64-bit integer")
    number = int(value)
    if not MIN_INT <= number <= MAX_INT:
        raise CommandError("signed 64-bit integer overflow")
    return number


def validate(parts: list[bytes], max_key: int, max_value: int) -> tuple[bytes, list[bytes]]:
    if not parts or len(parts[0]) > 32:
        raise CommandError("invalid command")
    command, args = parts[0].upper(), parts[1:]
    bounds = ARITY.get(command)
    if bounds is None:
        raise CommandError("unknown command")
    if not bounds[0] <= len(args) <= bounds[1] or (command == b"MSET" and len(args) % 2):
        raise CommandError("wrong number of arguments")
    keys: list[bytes] = []
    values: list[bytes] = []
    if command in {b"DEL", b"EXISTS", b"MGET"}:
        keys = args
    elif command == b"MSET":
        keys, values = args[::2], args[1::2]
    elif command in {b"SET", b"SETNX"}:
        keys, values = args[:1], args[1:2]
    elif command == b"PING":
        values = args
    elif command not in {b"SCAN", b"INFO", b"DBSIZE", b"RATE_LIMIT"}:
        keys = args[:1]
    if any(not key or len(key) > max_key for key in keys):
        raise CommandError("invalid key size")
    if any(len(value) > max_value for value in values):
        raise CommandError("value exceeds configured limit")
    return command, keys


def set_options(args: list[bytes]) -> tuple[bytes | None, int | None, bool]:
    condition = None
    duration = None
    keep_ttl = False
    index = 0
    while index < len(args):
        option = args[index].upper()
        index += 1
        if option in {b"NX", b"XX"} and condition is None:
            condition = option
        elif option == b"KEEPTTL" and not keep_ttl and duration is None:
            keep_ttl = True
        elif option in {b"EX", b"PX"} and duration is None and not keep_ttl and index < len(args):
            duration = integer(args[index]) * (1000 if option == b"EX" else 1)
            index += 1
            if not 0 < duration <= MAX_INT // 2:
                raise CommandError("invalid expiration")
        else:
            raise CommandError("invalid SET options")
    return condition, duration, keep_ttl


def execute(
    store: Store,
    command: bytes,
    args: list[bytes],
    changes: Changes,
    max_value: int = 1 << 20,
) -> Reply:
    if command == b"PING":
        return args[0] if args else "PONG"
    if command == b"INFO":
        return (
            f"keys:{len(store.data)}\nused_bytes:{store.used}\n"
            f"hits:{store.hits}\nmisses:{store.misses}\n"
        ).encode()
    if command == b"DBSIZE":
        changes.update(store.sweep())
        return len(store.data)
    if command == b"SCAN":
        cursor = integer(args[0])
        count = integer(args[1]) if len(args) == 2 else 64
        if cursor < 0 or not 1 <= count <= 256:
            raise CommandError("invalid SCAN cursor or count")
        next_cursor, keys = store.scan(cursor, count, changes)
        return [next_cursor, list(keys)]
    if command == b"MSET":
        updates: Changes = {
            key: Entry(value) for key, value in zip(args[::2], args[1::2], strict=True)
        }
        for key in updates:
            store.lookup(key, changes)
        store.write(updates, changes)
        return "OK"
    if command == b"MGET":
        return [
            slot.entry.value if (slot := store.lookup(key, changes, touch=True)) else None
            for key in args
        ]
    if command in {b"DEL", b"EXISTS"}:
        live = [key for key in args if store.lookup(key, changes)]
        if command == b"EXISTS":
            return len(live)
        deletes: Changes = dict.fromkeys(live)
        store.apply(deletes)
        changes.update(deletes)
        return len(deletes)

    key = args[0]
    slot = store.lookup(key, changes, touch=command == b"GET")
    if command == b"GET":
        return slot.entry.value if slot else None
    if command in {b"SET", b"SETNX"}:
        condition, duration, keep = (
            set_options(args[2:]) if command == b"SET" else (b"NX", None, False)
        )
        if (condition == b"NX" and slot) or (condition == b"XX" and not slot):
            return 0 if command == b"SETNX" else None
        deadline = store.utc_now() + duration if duration else None
        if keep and slot:
            deadline = slot.entry.deadline
        store.write({key: Entry(args[1], deadline)}, changes)
        return 1 if command == b"SETNX" else "OK"
    if command in {b"INCR", b"DECR"}:
        number = integer(slot.entry.value) if slot else 0
        number += 1 if command == b"INCR" else -1
        if not MIN_INT <= number <= MAX_INT:
            raise CommandError("signed 64-bit integer overflow")
        value = str(number).encode()
        if len(value) > max_value:
            raise CommandError("value exceeds configured limit")
        store.write({key: Entry(value, slot.entry.deadline if slot else None)}, changes)
        return number
    if command in {b"TTL", b"PTTL"}:
        remaining = store.remaining(slot)
        return remaining // 1000 if command == b"TTL" and remaining >= 0 else remaining
    if command == b"PERSIST":
        if slot is None or slot.entry.deadline is None:
            return 0
        store.write({key: Entry(slot.entry.value)}, changes)
        return 1
    if command in {b"EXPIRE", b"PEXPIRE"}:
        duration = integer(args[1]) * (1000 if command == b"EXPIRE" else 1)
        if duration > MAX_INT // 2:
            raise CommandError("invalid expiration")
        if slot is None:
            return 0
        entry = Entry(slot.entry.value, store.utc_now() + duration) if duration > 0 else None
        store.write({key: entry}, changes)
        return 1
    raise AssertionError("unroutable command")
