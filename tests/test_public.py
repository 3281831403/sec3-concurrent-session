"""Five public checks for the concurrent session limit exercise."""

from __future__ import annotations

from sess import (
    active_sessions,
    check_limit,
    create,
    evict_oldest,
    login_batch,
)

NOW = 1000.0


def make_session(
    session_id: str,
    created_at: float,
    *,
    device: str = "device-a",
    active: bool = True,
    expires_at: float | None = None,
) -> dict:
    record = {
        "id": session_id,
        "device": device,
        "created_at": created_at,
        "active": active,
    }
    if expires_at is not None:
        record["expires_at"] = expires_at
    return record


def test_active_sessions_excludes_expired_and_revoked() -> None:
    store = {
        "sessions": {
            "team": [
                make_session("live", 1.0, expires_at=2000.0),
                make_session("expired", 2.0, expires_at=500.0),
                make_session("revoked", 3.0, active=False),
            ]
        }
    }

    assert [item["id"] for item in active_sessions(store, "team", NOW)] == ["live"]


def test_check_limit_at_capacity() -> None:
    assert check_limit([], 3) is True
    assert check_limit([{"id": "a"}, {"id": "b"}], 2) is False
    assert check_limit([], 0) is False


def test_evict_oldest_returns_oldest_session() -> None:
    store = {
        "sessions": {
            "team": [
                make_session("old", 10.0),
                make_session("middle", 20.0),
                make_session("new", 30.0),
            ]
        }
    }

    victim = evict_oldest(store, "team", NOW)

    assert victim["id"] == "old"
    assert [item["id"] for item in active_sessions(store, "team", NOW)] == ["middle", "new"]


def test_create_rejects_at_limit() -> None:
    store = {
        "sessions": {
            "team": [
                make_session("a", 1.0),
                make_session("b", 2.0),
            ]
        }
    }

    result = create(
        store,
        "team",
        make_session("c", 3.0),
        2,
        NOW,
        "reject",
    )

    assert result["ok"] is False
    assert result["session"] is None
    assert [item["id"] for item in active_sessions(store, "team", NOW)] == ["a", "b"]


def test_login_batch_requests_are_independent() -> None:
    store: dict = {}
    requests = [
        {
            "account": "alpha",
            "session": make_session("alpha-1", 1.0),
            "limit": 1,
            "policy": "reject",
        },
        {
            "account": "beta",
            "session": make_session("beta-1", 2.0),
            "limit": 1,
            "policy": "reject",
        },
    ]

    result = login_batch(requests, store, NOW)

    assert [item["ok"] for item in result["results"]] == [True, True]
    assert [item["id"] for item in active_sessions(store, "alpha", NOW)] == ["alpha-1"]
    assert [item["id"] for item in active_sessions(store, "beta", NOW)] == ["beta-1"]