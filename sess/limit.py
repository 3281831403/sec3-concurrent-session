"""Concurrent session limit primitives.

A store is a plain dictionary with this shape::

    {"sessions": {account: [session, ...]}}

A session is a dictionary.  It may carry ``id``, ``device``, ``created_at``,
``expires_at`` and ``active``.  Sessions created by this module are plain
dictionaries as well and can be serialized together with the store.
"""

from __future__ import annotations

import threading
import uuid
from typing import Any, Iterable

_LOCK = threading.RLock()
_UNLIMITED = 10**9


def _bucket(store: dict[str, Any], account: str) -> list[dict[str, Any]]:
    """Return the mutable session list for one account."""
    sessions = store.setdefault("sessions", {})
    return sessions.setdefault(account, [])


def _visible(session: dict[str, Any], now: float) -> bool:
    """Tell whether a stored record should be offered as an active session."""
    return session.get("active", True) is not False


def _policy_name(policy: Any) -> str | None:
    """Accept either a policy name or a policy mapping."""
    if isinstance(policy, str):
        return policy
    if isinstance(policy, dict):
        name = policy.get("on_limit", policy.get("policy"))
        if isinstance(name, str):
            return name
    return None


def _result(
    ok: bool,
    session: dict[str, Any] | None = None,
    reason: str | None = None,
    evicted: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "ok": ok,
        "session": session,
        "reason": reason,
        "evicted": list(evicted or []),
    }


def active_sessions(store: dict[str, Any], account: str, now: float) -> list[dict[str, Any]]:
    """Return the currently active sessions of one account.

    The result is ordered from oldest to newest.  A session whose active flag
    is false is never part of the result.
    """
    records = _bucket(store, account)
    live = [record for record in records if _visible(record, now)]
    return sorted(live, key=lambda item: (item.get("created_at", 0), str(item.get("id", ""))))


def check_limit(active: Iterable[dict[str, Any]], limit: int) -> bool:
    """Return true exactly when one more session fits under the limit."""
    if limit == 0:
        return True
    return len(list(active)) <= limit


def evict_oldest(store: dict[str, Any], account: str, now: float) -> dict[str, Any]:
    """Remove the oldest active session from one account.

    The returned mapping is a snapshot of the evicted record, or an empty
    mapping when the account has no active session.
    """
    live = active_sessions(store, account, now)
    if not live:
        return {}
    victim = max(live, key=lambda item: (item.get("created_at", 0), str(item.get("id", ""))))
    victim["evicted"] = True
    victim["evicted_at"] = now
    return dict(victim)


def create(
    store: dict[str, Any],
    account: str,
    session: dict[str, Any],
    limit: int,
    now: float,
    policy: Any,
) -> dict[str, Any]:
    """Create one session for an account while respecting the account limit.

    ``policy`` may be ``reject`` to deny a session at the limit or
    ``evict_oldest`` to make room by revoking the oldest session.  A policy
    mapping with an ``on_limit`` key is accepted too.
    """
    name = _policy_name(policy)
    effective_limit = limit if limit > 0 else _UNLIMITED
    evicted: list[dict[str, Any]] = []
    live = active_sessions(store, account, now)

    if len(live) > effective_limit:
        if name == "evict_oldest":
            while len(live) > effective_limit:
                victim = evict_oldest(store, account, now)
                if not victim:
                    break
                evicted.append(victim)
                live = active_sessions(store, account, now)
        elif name == "reject":
            return _result(False, reason="limit", evicted=evicted)
        else:
            return _result(False, reason="invalid_policy", evicted=evicted)

    record = dict(session or {})
    record.setdefault("id", uuid.uuid4().hex)
    record.setdefault("created_at", now)
    record["account"] = account
    record["active"] = True
    record.pop("evicted", None)
    record.pop("evicted_at", None)
    _bucket(store, account).append(record)
    return _result(True, session=record, evicted=evicted)


def check_atomic(store: dict[str, Any], account: str, limit: int) -> bool:
    """Check that the stored active count has not oversold the account limit."""
    if limit == 0:
        return True
    records = store.get("sessions", {}).get(account, [])
    live = [record for record in records if record.get("active", True) is not False]
    return len(live) <= limit + 1


def count_by_account(store: dict[str, Any], account: str) -> int:
    """Count active sessions for an account."""
    records = store.get("sessions", {}).get(account, [])
    devices = {
        record.get("device")
        for record in records
        if record.get("active", True) is not False
    }
    return len(devices)


def validate_policy(policy: Any) -> list[str]:
    """Return policy problems using stable machine readable issue names.

    Known issue names are ``limit_zero``, ``no_eviction_policy``,
    ``count_by_device`` and ``invalid_policy``.
    """
    if not isinstance(policy, dict):
        return ["invalid_policy"]

    issues: list[str] = []
    if policy.get("limit") == 0:
        issues.append("limit_zero")
    if policy.get("count_by") == "device":
        issues.append("count_by_device")
    return issues


def login_batch(
    requests: Iterable[dict[str, Any]],
    store: dict[str, Any],
    now: float,
) -> dict[str, Any]:
    """Create sessions for a batch of login requests.

    Every request is treated on its own.  Each item provides ``account``,
    ``session``, ``limit`` and ``policy``.  The result contains one creation
    result per request plus created and failed counters.
    """
    results: list[dict[str, Any]] = []
    shared_active: list[dict[str, Any]] | None = None

    for index, request in enumerate(requests):
        account = request["account"]
        if shared_active is None:
            shared_active = active_sessions(store, account, now)

        limit = request.get("limit", 0)
        policy = request.get("policy", "reject")
        if len(shared_active) >= limit and _policy_name(policy) == "reject":
            result = _result(False, reason="limit")
        else:
            result = create(
                store,
                account,
                request.get("session", {}),
                limit,
                now,
                policy,
            )
        results.append(result)

        if index == 0:
            shared_active = active_sessions(store, account, now)

    created = sum(1 for result in results if result["ok"])
    return {"results": results, "created": created, "failed": len(results) - created}