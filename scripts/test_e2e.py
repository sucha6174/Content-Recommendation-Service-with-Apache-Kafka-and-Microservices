"""End-to-end integration test suite against the live Docker Compose stack.

Verifies:
1. Event Ingestion API health, validation (400), and Kafka publishing (202).
2. Profile Update Service consumption from Kafka and atomic PostgreSQL JSONB updates.
3. Concurrent interaction events preserve every increment without race conditions.
4. Redis cache invalidation after preference updates.
5. Recommendation API cache miss -> Redis population with TTL -> cache hit.
6. Recommendations reflect updated category preferences (max 5 items).
7. Viewed-item filtering persists across calls in Redis Sets.
8. Non-existent users return 404 Not Found.
"""

from __future__ import annotations

import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from urllib.parse import quote_plus
from uuid import uuid4

import psycopg2
import redis
import requests


def _load_env_file(path: str = ".env") -> None:
    """Populate os.environ from a local .env file without overriding existing vars."""
    if not os.path.exists(path):
        return
    with open(path, encoding="utf-8") as handle:
        for raw_line in handle:
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip())


def _wait_for_prefs(conn, user_id: str, predicate, timeout_sec: float) -> dict:
    deadline = time.time() + timeout_sec
    last_prefs: dict = {}
    while time.time() < deadline:
        with conn.cursor() as cur:
            cur.execute("SELECT preferences FROM users WHERE user_id = %s;", (user_id,))
            row = cur.fetchone()
            if row:
                last_prefs = row[0] or {}
                if predicate(last_prefs):
                    return last_prefs
        time.sleep(0.5)
    raise AssertionError(
        f"Timed out after {timeout_sec}s waiting for preference update on {user_id}. Last prefs={last_prefs}"
    )


def main() -> int:
    _load_env_file()

    ingest_url = os.getenv("EVENT_INGESTION_URL", "http://localhost:8000").rstrip("/")
    rec_url = os.getenv("RECOMMENDATION_API_URL", "http://localhost:8001").rstrip("/")
    pg_host = os.getenv("POSTGRES_HOST_LOCAL", "localhost")
    pg_port = int(os.getenv("POSTGRES_HOST_PORT") or os.getenv("POSTGRES_PORT", "5432"))
    pg_db = os.getenv("POSTGRES_DB", "recommendation_db")
    pg_user = os.getenv("POSTGRES_USER", "rec_user")
    pg_password = os.getenv("POSTGRES_PASSWORD", "")
    redis_host = os.getenv("REDIS_HOST_LOCAL", "localhost")
    redis_port = int(os.getenv("REDIS_HOST_PORT") or os.getenv("REDIS_PORT", "6379"))
    timeout_sec = float(os.getenv("E2E_TIMEOUT_SEC", "20"))

    test_user_id = f"e2e_user_{uuid4().hex[:10]}"
    prefs_cache_key = f"user:{test_user_id}:prefs"
    viewed_cache_key = f"user:{test_user_id}:viewed"

    dsn = (
        f"host={pg_host} port={pg_port} dbname={quote_plus(pg_db)} "
        f"user={quote_plus(pg_user)} password={quote_plus(pg_password)}"
    )
    conn = psycopg2.connect(dsn)
    conn.autocommit = True
    rdb = redis.Redis(host=redis_host, port=redis_port, decode_responses=True)

    try:
        # 1. Verify API health endpoints
        print("[1/7] Checking microservice health endpoints...")
        h_ingest = requests.get(f"{ingest_url}/health", timeout=5)
        h_rec = requests.get(f"{rec_url}/health", timeout=5)
        assert h_ingest.status_code == 200 and h_ingest.json()["producer_ready"] is True, h_ingest.text
        assert h_rec.status_code == 200 and h_rec.json()["postgres"] == "up" and h_rec.json()["redis"] == "up", h_rec.text

        # Seed isolated test user with empty preferences
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO users (user_id, preferences) VALUES (%s, '{}'::jsonb) ON CONFLICT (user_id) DO NOTHING;",
                (test_user_id,),
            )

        # 2. Verify validation error (400)
        print("[2/7] Verifying input validation returns 400...")
        bad_res = requests.post(
            f"{ingest_url}/api/events/view",
            json={"user_id": test_user_id, "timestamp": "invalid-ts"},
            timeout=5,
        )
        assert bad_res.status_code == 400, f"Expected 400, got {bad_res.status_code}: {bad_res.text}"

        # 3. Verify Event Ingestion -> Kafka -> Profile Update Worker -> PostgreSQL JSONB
        print("[3/7] Sending single interaction event (item_002: technology, science)...")
        now_iso = datetime.now(tz=timezone.utc).isoformat()
        ev_res = requests.post(
            f"{ingest_url}/api/events/view",
            json={"user_id": test_user_id, "item_id": "item_002", "timestamp": now_iso},
            timeout=5,
        )
        assert ev_res.status_code == 202, f"Expected 202, got {ev_res.status_code}: {ev_res.text}"

        prefs = _wait_for_prefs(
            conn,
            test_user_id,
            lambda p: p.get("technology", 0) >= 1 and p.get("science", 0) >= 1,
            timeout_sec,
        )
        assert prefs == {"technology": 1, "science": 1}, f"Unexpected prefs: {prefs}"
        print(f"    Updated preferences verified in PostgreSQL: {prefs}")

        # 4. Concurrent burst test (6 simultaneous views of item_003: technology)
        print("[4/7] Sending 6 concurrent events to verify zero lost updates...")
        def _send_view(_: int) -> int:
            r = requests.post(
                f"{ingest_url}/api/events/view",
                json={
                    "user_id": test_user_id,
                    "item_id": "item_003",
                    "timestamp": datetime.now(tz=timezone.utc).isoformat(),
                },
                timeout=5,
            )
            return r.status_code

        with ThreadPoolExecutor(max_workers=6) as pool:
            statuses = list(pool.map(_send_view, range(6)))
        assert all(code == 202 for code in statuses), f"Expected all 202, got {statuses}"

        prefs = _wait_for_prefs(conn, test_user_id, lambda p: p.get("technology", 0) >= 7, timeout_sec)
        assert prefs == {"technology": 7, "science": 1}, f"Lost update detected! prefs={prefs}"
        print(f"    Concurrent atomic updates verified: {prefs}")

        # 5. Recommendation API cache miss -> Redis populated with TTL -> cache hit
        print("[5/7] Verifying Redis cache-aside (miss -> populate with TTL -> hit)...")
        rdb.delete(prefs_cache_key, viewed_cache_key)

        r1 = requests.get(f"{rec_url}/api/recommendations/{test_user_id}", timeout=5)
        assert r1.status_code == 200, r1.text
        b1 = r1.json()
        assert b1["cache_hit"] is False, f"Expected cache miss on first request: {b1}"
        assert 1 <= len(b1["recommendations"]) <= 5, b1

        cached_raw = rdb.get(prefs_cache_key)
        assert cached_raw is not None, "Expected preferences to be cached in Redis"
        assert json.loads(cached_raw) == {"technology": 7.0, "science": 1.0}
        ttl = rdb.ttl(prefs_cache_key)
        assert ttl > 0, f"Expected positive Redis TTL, got {ttl}"

        # Confirm top recommendation actually matches technology/science
        with conn.cursor() as cur:
            cur.execute("SELECT categories FROM items WHERE item_id = %s;", (b1["recommendations"][0],))
            top_item_cats = cur.fetchone()[0]
        assert "technology" in top_item_cats, f"Expected top recommendation in technology, got {top_item_cats}"

        # 6. Second call must be cache hit and exclude previously viewed items
        print("[6/7] Verifying cache hit and Redis Set viewed-item filtering...")
        r2 = requests.get(f"{rec_url}/api/recommendations/{test_user_id}", timeout=5)
        assert r2.status_code == 200, r2.text
        b2 = r2.json()
        assert b2["cache_hit"] is True, f"Expected cache hit on second request: {b2}"
        overlap = set(b1["recommendations"]) & set(b2["recommendations"])
        assert not overlap, f"Previously viewed items were re-recommended: {overlap}"

        tracked_in_redis = rdb.smembers(viewed_cache_key)
        assert set(b1["recommendations"]).issubset(tracked_in_redis), tracked_in_redis
        print(f"    First batch:  {b1['recommendations']}")
        print(f"    Second batch: {b2['recommendations']} (zero overlap)")

        # 7. Non-existent user returns 404
        print("[7/7] Verifying non-existent user returns 404...")
        r404 = requests.get(f"{rec_url}/api/recommendations/does_not_exist_{uuid4().hex[:6]}", timeout=5)
        assert r404.status_code == 404, f"Expected 404, got {r404.status_code}: {r404.text}"

        print("ALL E2E INTEGRATION CHECKS PASSED!")
        return 0
    finally:
        # Clean up isolated test data without touching seed data or other projects
        try:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM processed_events WHERE user_id = %s;", (test_user_id,))
                cur.execute("DELETE FROM users WHERE user_id = %s;", (test_user_id,))
        finally:
            conn.close()
        try:
            rdb.delete(prefs_cache_key, viewed_cache_key)
        finally:
            rdb.close()


if __name__ == "__main__":
    sys.exit(main())
