import psycopg2

import os

DB_CONFIG = {
    "host":     os.getenv("POSTGRES_HOST", "localhost"),
    "port":     5432,
    "dbname":   os.getenv("POSTGRES_DB", "leaderboard"),
    "user":     os.getenv("POSTGRES_USER", "leaderboard"),
    "password": os.getenv("POSTGRES_PASSWORD", "leaderboard123")
}

def init_db():
    conn = psycopg2.connect(**DB_CONFIG)
    cur  = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS leaderboard_snapshots (
            id            SERIAL PRIMARY KEY,
            snapshot_time TIMESTAMPTZ DEFAULT NOW(),
            rank          INTEGER NOT NULL,
            user_id       TEXT NOT NULL,
            username      TEXT NOT NULL,
            score         INTEGER NOT NULL
        );
    """)

    # Index for fast historical queries by time
    cur.execute("""
        CREATE INDEX IF NOT EXISTS idx_snapshot_time
        ON leaderboard_snapshots(snapshot_time DESC);
    """)

    # Index for fast queries by user
    cur.execute("""
        CREATE INDEX IF NOT EXISTS idx_snapshot_user
        ON leaderboard_snapshots(user_id);
    """)

    conn.commit()
    cur.close()
    conn.close()
    print("✅ Database tables and indexes created successfully")

if __name__ == "__main__":
    init_db()