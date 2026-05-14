import redis
import psycopg2
from fastapi import FastAPI, HTTPException, Query
from typing import Optional

app = FastAPI(
    title="Real-Time Leaderboard API",
    description="Live leaderboard powered by Kafka + Redis + PostgreSQL",
    version="1.0.0"
)

# ---------- Connections ----------

import os

def get_redis():
    return redis.Redis(
        host=os.getenv("REDIS_HOST", "localhost"),
        port=6379,
        decode_responses=True
    )

def get_db():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=5432,
        dbname=os.getenv("POSTGRES_DB", "leaderboard"),
        user=os.getenv("POSTGRES_USER", "leaderboard"),
        password=os.getenv("POSTGRES_PASSWORD", "leaderboard123")
    )
LEADERBOARD_KEY = "leaderboard:global"

# ---------- Routes ----------

@app.get("/")
def root():
    return {
        "service": "Leaderboard API",
        "version": "1.0.0",
        "endpoints": [
            "/leaderboard",
            "/rank/{user_id}",
            "/history"
        ]
    }


@app.get("/leaderboard")
def get_leaderboard(top: int = Query(default=10, ge=1, le=100)):
    """
    Get the live top-N leaderboard from Redis.
    Sub-10ms response time.
    """
    try:
        r = get_redis()
        results = r.zrevrange(LEADERBOARD_KEY, 0, top - 1, withscores=True)

        if not results:
            return {"leaderboard": [], "total_players": 0}

        leaderboard = []
        for rank, (member, score) in enumerate(results, start=1):
            user_id, username = member.split(":", 1)
            leaderboard.append({
                "rank":     rank,
                "user_id":  user_id,
                "username": username,
                "score":    int(score)
            })

        return {
            "leaderboard":   leaderboard,
            "total_players": r.zcard(LEADERBOARD_KEY),
            "showing_top":   top
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/rank/{user_id}")
def get_player_rank(user_id: str):
    """
    Get a specific player's current rank and score from Redis.
    """
    try:
        r = get_redis()

        # Find the member key — stored as "user_id:username"
        all_members = r.zrevrange(LEADERBOARD_KEY, 0, -1, withscores=True)
        player = next(
            ((m, s) for m, s in all_members if m.startswith(f"{user_id}:")),
            None
        )

        if not player:
            raise HTTPException(
                status_code=404,
                detail=f"Player '{user_id}' not found in leaderboard"
            )

        member, score = player
        username = member.split(":", 1)[1]

        # ZREVRANK gives 0-based rank from top, so +1 for human rank
        rank = r.zrevrank(LEADERBOARD_KEY, member) + 1

        return {
            "user_id":       user_id,
            "username":      username,
            "score":         int(score),
            "rank":          rank,
            "total_players": r.zcard(LEADERBOARD_KEY)
        }

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/history")
def get_history(
    user_id:  Optional[str] = Query(default=None),
    limit:    int           = Query(default=10, ge=1, le=100),
    snapshots: int          = Query(default=3,  ge=1, le=20)
):
    """
    Query historical leaderboard snapshots from PostgreSQL.
    - No user_id: returns top-N from last N snapshots
    - With user_id: returns that player's rank history over time
    """
    try:
        conn = get_db()
        cur  = conn.cursor()

        if user_id:
            # Single player rank history over time
            cur.execute("""
                SELECT snapshot_time, rank, score
                FROM leaderboard_snapshots
                WHERE user_id = %s
                ORDER BY snapshot_time DESC
                LIMIT %s
            """, (user_id, limit))

            rows = cur.fetchall()
            if not rows:
                raise HTTPException(
                    status_code=404,
                    detail=f"No history found for player '{user_id}'"
                )

            history = [
                {
                    "snapshot_time": row[0].isoformat(),
                    "rank":          row[1],
                    "score":         row[2]
                }
                for row in rows
            ]
            return {"user_id": user_id, "history": history}

        else:
            # Top-N from the last N snapshots
            cur.execute("""
                SELECT DISTINCT snapshot_time
                FROM leaderboard_snapshots
                ORDER BY snapshot_time DESC
                LIMIT %s
            """, (snapshots,))

            times = [row[0] for row in cur.fetchall()]
            if not times:
                return {"snapshots": []}

            result = []
            for snap_time in times:
                cur.execute("""
                    SELECT rank, user_id, username, score
                    FROM leaderboard_snapshots
                    WHERE snapshot_time = %s
                    ORDER BY rank
                    LIMIT %s
                """, (snap_time, limit))

                rows = cur.fetchall()
                result.append({
                    "snapshot_time": snap_time.isoformat(),
                    "leaderboard": [
                        {
                            "rank":     r[0],
                            "user_id":  r[1],
                            "username": r[2],
                            "score":    r[3]
                        }
                        for r in rows
                    ]
                })

            return {"snapshots": result}

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        cur.close()
        conn.close()