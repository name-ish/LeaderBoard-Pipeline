import json
import time
import uuid
import random
from datetime import datetime, timezone
from kafka import KafkaProducer
from faker import Faker

fake = Faker()

import os

KAFKA_BROKER       = os.getenv("KAFKA_BROKER", "localhost:9092")
KAFKA_TOPIC        = "score-events"
EVENTS_PER_SECOND  = 5000
NUM_PLAYERS        = 500

# Pre-generate a pool of players so events feel realistic
PLAYERS = [
    {"user_id": f"player_{i}", "username": fake.user_name()}
    for i in range(NUM_PLAYERS)
]

EVENT_TYPES = ["kill", "assist", "objective", "bonus"]
DELTAS = {"kill": 150, "assist": 50, "objective": 300, "bonus": 100}

def create_event(player: dict) -> dict:
    event_type = random.choice(EVENT_TYPES)
    return {
        "event_id":   str(uuid.uuid4()),
        "user_id":    player["user_id"],
        "username":   player["username"],
        "score":      random.randint(100, 50000),
        "delta":      DELTAS[event_type],
        "event_type": event_type,
        "game_id":    f"match_{random.randint(1, 10)}",
        "timestamp":  datetime.now(timezone.utc).isoformat(),
        "metadata": {
            "level":  random.randint(1, 10),
            "weapon": random.choice(["sniper", "pistol", "rifle", "blade"]),
            "region": random.choice(["asia-south", "us-east", "eu-west"])
        }
    }

def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        # Performance tuning for high throughput
        batch_size=65536,
        linger_ms=5,
        compression_type="gzip",
        acks="all"  # ensures 0 event loss
    )

    print(f"🚀 Producer started — firing {EVENTS_PER_SECOND} events/sec")
    print(f"   Topic: {KAFKA_TOPIC} | Players: {NUM_PLAYERS}")
    print("   Press Ctrl+C to stop\n")

    total_sent = 0
    start_time = time.time()
    batch_start = time.time()
    batch_count = 0

    try:
        while True:
            player = random.choice(PLAYERS)
            event  = create_event(player)

            producer.send(KAFKA_TOPIC, value=event)
            total_sent  += 1
            batch_count += 1

            # Print stats every second
            if time.time() - batch_start >= 1.0:
                elapsed = time.time() - start_time
                rate    = batch_count / (time.time() - batch_start)
                print(f"  ✅ Sent: {total_sent:,} total | "
                      f"{rate:,.0f} events/sec | "
                      f"Elapsed: {elapsed:.0f}s")
                batch_count = 0
                batch_start = time.time()

            # Throttle to target rate
            if batch_count >= EVENTS_PER_SECOND:
                time.sleep(0.001)

    except KeyboardInterrupt:
        print(f"\n⛔ Stopped. Total events sent: {total_sent:,}")
    finally:
        producer.flush()
        producer.close()

if __name__ == "__main__":
    main()