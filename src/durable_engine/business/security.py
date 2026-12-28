"""Workspace account roles and partner isolation, configured through environment references."""

from __future__ import annotations

import hmac
import json
import os
import re
from typing import Any

from aiohttp import web

# RequestKey is new in aiohttp 3.14; older supported runtimes use string storage.
ACTOR_KEY: Any = getattr(web, "RequestKey", lambda *_: "business_identity")(
    "business_identity", dict
)


class Access:
    def __init__(self, token: str):
        self.token = token
        self.accounts: list[tuple[str, dict[str, Any]]] = []
        configured = json.loads(os.environ.get("DURABLE_ENGINE_ACCOUNTS", "[]") or "[]")
        if not isinstance(configured, list) or len(configured) > 50:
            raise ValueError("Accounts must be a list of at most 50 identities")
        if configured and not token:
            raise ValueError("Set DURABLE_ENGINE_TOKEN before enabling additional accounts")
        seen = set()
        for account in configured:
            if not isinstance(account, dict) or set(account) - {
                "id",
                "name",
                "role",
                "partner_id",
                "token_env",
            }:
                raise ValueError("Invalid account configuration")
            if account.get("role") not in {
                "admin",
                "manager",
                "operator",
                "viewer",
                "partner",
                "callback",
            }:
                raise ValueError("Unknown account role")
            identifier = account.get("id", "")
            variable = account.get("token_env", "")
            if not re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", identifier) or identifier in seen:
                raise ValueError("Account IDs must be unique slugs")
            if not re.fullmatch(r"[A-Z_][A-Z0-9_]*", variable):
                raise ValueError("Account tokens must use environment references")
            secret = os.environ.get(variable)
            if not secret or secret == token or any(secret == item[0] for item in self.accounts):
                raise ValueError("Account tokens must be configured and unique")
            if account["role"] == "partner" and not account.get("partner_id"):
                raise ValueError("Partner accounts require partner_id")
            seen.add(identifier)
            self.accounts.append(
                (secret, {key: value for key, value in account.items() if key != "token_env"})
            )

    def authenticate(self, authorization: str) -> dict[str, Any] | None:
        if not self.token:
            return {
                "id": "local-operator",
                "name": "Local operator",
                "role": "admin",
                "partner_id": "",
            }
        if hmac.compare_digest(authorization.encode(), ("Bearer " + self.token).encode()):
            return {
                "id": "workspace-admin",
                "name": "Workspace administrator",
                "role": "admin",
                "partner_id": "",
            }
        for secret, identity in self.accounts:
            if hmac.compare_digest(authorization.encode(), ("Bearer " + secret).encode()):
                return identity
        return None

    @staticmethod
    def allowed(identity: dict[str, Any], path: str, method: str) -> bool:
        role = identity["role"]
        if role == "admin":
            return True
        prefix = "/v1/business/"
        if not path.startswith(prefix):
            return False
        part = path[len(prefix) :]
        if role == "callback":
            return method == "POST" and bool(
                re.fullmatch(r"runs/[a-f0-9]{32}/steps/[a-z][a-z0-9_-]{0,63}/callback", part)
            )
        if part == "me":
            return True
        if role == "partner":
            return part.startswith("portal/")
        if part.startswith(("partner-services", "invoice-exchange")):
            return False
        if part.startswith("portal/"):
            return False
        if method in {"GET", "HEAD"}:
            return True
        if part == "goods-receipts" and method == "POST":
            return role in {"operator", "manager"}
        if part.startswith("goods-receipts/") and part.endswith("/void") and method == "POST":
            return bool(role == "manager")
        if role == "viewer":
            return False
        if part == "audit":
            return role == "manager"
        return (
            part.endswith("/decide")
            or part.endswith("/review")
            or part.endswith("/validate")
            or part.endswith("/notes")
            or part == "runs"
            or part == "documents/upload"
            or part.endswith("/resolve")
        )
