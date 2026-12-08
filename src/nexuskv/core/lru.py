"""Hash-indexed doubly linked recency list, oldest first."""

from collections.abc import Iterator
from dataclasses import dataclass


@dataclass(slots=True)
class Link:
    key: bytes
    prev: "Link | None" = None
    next: "Link | None" = None


class LRU:
    def __init__(self) -> None:
        self.links: dict[bytes, Link] = {}
        self.head: Link | None = None
        self.tail: Link | None = None

    def remove(self, key: bytes) -> None:
        link = self.links.pop(key, None)
        if link is None:
            return
        if link.prev is None:
            self.head = link.next
        else:
            link.prev.next = link.next
        if link.next is None:
            self.tail = link.prev
        else:
            link.next.prev = link.prev

    def touch(self, key: bytes) -> None:
        if self.tail is not None and self.tail.key == key:
            return
        self.remove(key)
        link = Link(key, prev=self.tail)
        self.links[key] = link
        if self.tail is None:
            self.head = link
        else:
            self.tail.next = link
        self.tail = link

    def __iter__(self) -> Iterator[bytes]:
        link = self.head
        while link is not None:
            yield link.key
            link = link.next
