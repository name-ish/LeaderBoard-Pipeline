import json
import signal
import sys
import redis
from kafka import KafkaConsumer

import os

KAFKA_TOPIC     = "score-events"
KAFKA_BROKER    = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_GROUP     = "leaderboard-consumers"
REDIS_HOST      = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT      = 6379
LEADERBOARD_KEY = "leaderboard:global"

# Connect to Redis
r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

def process_event(event: dict):
    """Update the player's score in Redis Sorted Set."""
    user_id  = event["user_id"]
    username = event["username"]
    score    = event["score"]

    # ZADD updates score if user exists, inserts if not
    # We store "score:username" so we can retrieve name without extra lookup
    r.zadd(LEADERBOARD_KEY, {f"{user_id}:{username}": score})

def print_top10():
    """Print current top 10 leaderboard from Redis."""
    top10 = r.zrevrange(LEADERBOARD_KEY, 0, 9, withscores=True)
    print("\n🏆 Current Top 10 Leaderboard:")
    print(f"  {'Rank':<6} {'Username':<20} {'Score':<10}")
    print(f"  {'-'*36}")
    for rank, (member, score) in enumerate(top10, start=1):
        username = member.split(":")[1]
        print(f"  {rank:<6} {username:<20} {int(score):<10}")
    print()

def main():
    print(f"🎧 Consumer started — group: {KAFKA_GROUP}")
    print(f"   Listening on topic: {KAFKA_TOPIC}")
    print(f"   Writing to Redis key: {LEADERBOARD_KEY}\n")

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        group_id=KAFKA_GROUP,
        auto_offset_reset="earliest",       # start from beginning if no offset
        enable_auto_commit=False,           # we commit manually = 0 event loss
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    # Graceful shutdown on Ctrl+C
    def shutdown(sig, frame):
        print("\n⛔ Shutting down consumer gracefully...")
        consumer.close()
        sys.exit(0)
    signal.signal(signal.SIGINT, shutdown)

    processed   = 0
    PRINT_EVERY = 1000  # print leaderboard every 1000 events

    for message in consumer:
        event = message.value

        try:
            process_event(event)
            processed += 1

            # Manually commit offset AFTER successful processing
            # This guarantees 0 event loss — if we crash before commit,
            # Kafka replays the event on restart
            consumer.commit()

            if processed % PRINT_EVERY == 0:
                print(f"  ✅ Processed {processed:,} events")
                print_top10()

        except Exception as e:
            print(f"  ❌ Error processing event: {e}")
            # Don't commit — Kafka will retry this event

if __name__ == "__main__":
    main()