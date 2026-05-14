import time
import psycopg2
import redis
from datetime import datetime, timezone

import os

REDIS_HOST      = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT      = 6379
LEADERBOARD_KEY = "leaderboard:global"
SNAPSHOT_EVERY  = 30

DB_CONFIG = {
    "host":     os.getenv("POSTGRES_HOST", "localhost"),
    "port":     5432,
    "dbname":   os.getenv("POSTGRES_DB", "leaderboard"),
    "user":     os.getenv("POSTGRES_USER", "leaderboard"),
    "password": os.getenv("POSTGRES_PASSWORD", "leaderboard123")
}

r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

def take_snapshot():
    """Read entire leaderboard from Redis, write to PostgreSQL."""
    snapshot_time = datetime.now(timezone.utc)

    # Get ALL players sorted by score (highest first)
    all_players = r.zrevrange(LEADERBOARD_KEY, 0, -1, withscores=True)

    if not all_players:
        print(f"  ⚠️  No data in Redis yet — skipping snapshot")
        return

    conn = psycopg2.connect(**DB_CONFIG)
    cur  = conn.cursor()

    # Insert each player's rank+score at this point in time
    rows = []
    for rank, (member, score) in enumerate(all_players, start=1):
        user_id, username = member.split(":", 1)
        rows.append((snapshot_time, rank, user_id, username, int(score)))

    cur.executemany("""
        INSERT INTO leaderboard_snapshots
            (snapshot_time, rank, user_id, username, score)
        VALUES (%s, %s, %s, %s, %s)
    """, rows)

    conn.commit()
    cur.close()
    conn.close()

    print(f"  📸 Snapshot saved — {len(rows)} players @ "
          f"{snapshot_time.strftime('%H:%M:%S')}")

def main():
    print(f"⏱️  Snapshot worker started — saving every {SNAPSHOT_EVERY}s")
    print(f"   Redis key : {LEADERBOARD_KEY}")
    print(f"   PostgreSQL: {DB_CONFIG['dbname']}@{DB_CONFIG['host']}\n")

    while True:
        try:
            take_snapshot()
        except Exception as e:
            print(f"  ❌ Snapshot failed: {e}")
        time.sleep(SNAPSHOT_EVERY)

if __name__ == "__main__":
    main()