"""Concurrent session limit primitives.

A store is a plain dictionary with this shape::

    {"sessions": {account: [session, ...]}}

A session is a dictionary.  It may carry ``id``, ``device``, ``created_at``,
``expires_at`` and ``active``.  Sessions created by this module are plain
dictionaries as well and can be serialized together with the store.

All mutating helpers take a module level re-entrant lock so that the
read-check-write sequence used to admit a session cannot interleave with
another admission for the same account.  That makes "create" an atomic
reservation: the active count can never exceed the account limit, even when
several logins race for the last slot.
"""

from __future__ import annotations

import threading
import uuid
from typing import Any, Iterable

_LOCK = threading.RLock()
_EVICTION_POLICIES = frozenset({"reject", "evict_oldest"})


def _bucket(store: dict[str, Any], account: str) -> list[dict[str, Any]]:
    """Return the mutable session list for one account."""
    sessions = store.setdefault("sessions", {})
    return sessions.setdefault(account, [])


def _visible(session: dict[str, Any], now: float) -> bool:
    """Tell whether a stored record is an active session at ``now``."""
    if session.get("active", True) is False:
        return False
    expires_at = session.get("expires_at")
    if expires_at is not None and expires_at <= now:
        return False
    return True


def _capacity(limit: Any) -> int:
    """Normalise a limit value.  A zero (or negative) limit admits nothing."""
    try:
        return max(0, int(limit))
    except (TypeError, ValueError):
        return 0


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

    The result is ordered from oldest to newest.  Revoked sessions and
    sessions whose ``expires_at`` is at or before ``now`` are excluded.
    """
    with _LOCK:
        records = _bucket(store, account)
        live = [record for record in records if _visible(record, now)]
        return sorted(live, key=lambda item: (item.get("created_at", 0), str(item.get("id", ""))))


def check_limit(active: Iterable[dict[str, Any]], limit: int) -> bool:
    """Return true exactly when one more session fits under the limit.

    ``limit`` is the maximum number of concurrent sessions, so a limit of
    zero never admits a new session and a full bucket (``len(active) ==
    limit``) has no room left.
    """
    capacity = _capacity(limit)
    if capacity <= 0:
        return False
    return sum(1 for _ in active) < capacity


def evict_oldest(store: dict[str, Any], account: str, now: float) -> dict[str, Any]:
    """Revoke the oldest active session from one account.

    The session is marked inactive in place, so it stops being usable
    immediately.  The returned mapping is a snapshot of the evicted record,
    or an empty mapping when the account has no active session.
    """
    with _LOCK:
        live = active_sessions(store, account, now)
        if not live:
            return {}
        victim = live[0]
        victim["active"] = False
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

    The limit check and the append happen while holding ``_LOCK``, so
    concurrent creations cannot both observe a free slot.
    """
    with _LOCK:
        name = _policy_name(policy)
        if name not in _EVICTION_POLICIES:
            return _result(False, reason="invalid_policy")

        capacity = _capacity(limit)
        evicted: list[dict[str, Any]] = []
        live = active_sessions(store, account, now)

        if capacity <= 0:
            return _result(False, reason="limit", evicted=evicted)

        if len(live) >= capacity:
            if name == "reject":
                return _result(False, reason="limit", evicted=evicted)

            while len(live) >= capacity:
                victim = evict_oldest(store, account, now)
                if not victim:
                    break
                evicted.append(victim)
                live = active_sessions(store, account, now)

            if len(live) >= capacity:
                return _result(False, reason="limit", evicted=evicted)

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
    with _LOCK:
        capacity = _capacity(limit)
        records = store.get("sessions", {}).get(account, [])
        live = [record for record in records if record.get("active", True) is not False]
        return len(live) <= capacity


def count_by_account(store: dict[str, Any], account: str, now: float | None = None) -> int:
    """Count active sessions for an account, one per session not per device."""
    with _LOCK:
        records = store.get("sessions", {}).get(account, [])
        if now is None:
            return sum(
                1 for record in records if record.get("active", True) is not False
            )
        return sum(1 for record in records if _visible(record, now))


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

    name = policy.get("on_limit", policy.get("policy"))
    if name is None:
        issues.append("no_eviction_policy")
    elif name not in _EVICTION_POLICIES:
        issues.append("invalid_policy")
    return issues


def login_batch(
    requests: Iterable[dict[str, Any]],
    store: dict[str, Any],
    now: float,
) -> dict[str, Any]:
    """Create sessions for a batch of login requests.

    Every request is treated on its own: it is checked against the state of
    its own account at the moment it is processed, never against a count
    captured from an earlier request.  The result contains one creation
    result per request plus created and failed counters.
    """
    results: list[dict[str, Any]] = []
    for request in requests:
        result = create(
            store,
            request["account"],
            request.get("session", {}),
            request.get("limit", 0),
            now,
            request.get("policy", "reject"),
        )
        results.append(result)

    created = sum(1 for result in results if result["ok"])
    return {"results": results, "created": created, "failed": len(results) - created}
