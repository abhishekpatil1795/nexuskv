"""Credential scopes, constant-time matching and a shared admin budget."""

import hmac
import json
import os
import re
import time
from dataclasses import dataclass

from nexuskv.core.store import CommandError

NAME = re.compile(r"[A-Za-z0-9_.-]{1,64}\Z")


@dataclass(frozen=True, slots=True)
class Principal:
    identity: str
    policies: frozenset[str] = frozenset()
    admin: bool = False


@dataclass(slots=True)
class Security:
    credentials: tuple[tuple[bytes, Principal], ...] = ()
    admin_token: bytes = b""
    require_auth: bool = True
    next_admin: float = 0.0

    @classmethod
    def from_env(cls) -> "Security":
        mapping = json.loads(os.getenv("NEXUS_CLIENTS") or "{}")
        admin = os.getenv("NEXUS_ADMIN_TOKEN", "").encode()
        seen: set[bytes] = set()
        credentials = []
        for identity, data in mapping.items():
            token = data["token"].encode()
            policies = frozenset(data["policies"])
            if not NAME.fullmatch(identity) or any(not NAME.fullmatch(p) for p in policies):
                raise ValueError("invalid principal or policy identifier")
            if not token or len(token) > 512 or token in seen or token == admin:
                raise ValueError("invalid or duplicate credential")
            seen.add(token)
            credentials.append((token, Principal(identity, policies)))
        if len(admin) > 512:
            raise ValueError("admin credential exceeds limit")
        required = os.getenv("NEXUS_REQUIRE_AUTH", "1") != "0"
        if required and not credentials and not admin:
            raise ValueError("authentication enabled without credentials")
        return cls(tuple(credentials), admin, required)

    def initial(self) -> Principal | None:
        return None if self.require_auth else Principal("anonymous", frozenset({"default"}))

    def authenticate(self, token: bytes) -> Principal:
        selected = None
        if self.admin_token and hmac.compare_digest(token, self.admin_token):
            selected = Principal("admin", admin=True)
        for secret, principal in self.credentials:
            if hmac.compare_digest(token, secret):
                selected = principal
        if selected is None:
            raise CommandError("invalid credentials", "NOAUTH")
        return selected

    def admin_check(self, principal: Principal | None) -> None:
        if principal is None or not principal.admin:
            raise CommandError("administrator permission required", "NOPERM")
        now = time.monotonic()
        if now < self.next_admin:
            raise CommandError("administrative request throttled", "BUSY")
        self.next_admin = now + 0.25
