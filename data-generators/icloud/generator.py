#!/usr/bin/env python3
"""
iCloud Event Generator

This script generates realistic iCloud storage and sync events including:
- File uploads (photos, videos, documents)
- Device backups
- Cross-device sync events
- File deletions

Usage:
    python generator.py --events 10000
    python generator.py --events 10000 --streaming
"""

import sys
import os
import json
import random
import argparse
import time
from datetime import datetime, timedelta
from typing import Dict, Any, List

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..'))

from shared.utils.kafka_helpers import create_kafka_producer, send_to_kafka, ensure_topic_exists
from shared.utils.data_helpers import generate_event_id, generate_user_id, generate_content_id
from shared.schemas.icloud_events import validate_icloud_event, STORAGE_TIERS
from faker import Faker

fake = Faker()

DEVICE_TYPES = ["iPhone", "iPad", "Mac", "Apple_Watch"]
LOCATIONS = ["US", "UK", "CA", "AU", "DE", "FR", "JP", "BR", "IN", "MX"]

EVENT_TYPE_PROBS = {
    "upload": 0.45,
    "download": 0.20,
    "backup": 0.15,
    "sync": 0.15,
    "delete": 0.05
}

FILE_TYPE_PROBS = {
    "photo": 0.50,
    "video": 0.25,
    "document": 0.15,
    "backup": 0.08,
    "app_data": 0.02
}

# Realistic file sizes in MB
FILE_SIZES = {
    "photo": (1, 10),       # 1-10 MB
    "video": (50, 500),     # 50-500 MB
    "document": (0.1, 5),   # 0.1-5 MB
    "backup": (500, 5000),  # 500MB-5GB
    "app_data": (1, 50)     # 1-50 MB
}


def weighted_choice(choices: Dict[str, float]) -> str:
    items = list(choices.keys())
    weights = list(choices.values())
    return random.choices(items, weights=weights, k=1)[0]


def generate_icloud_event(
    user_pool_size: int = 1000,
    timestamp: datetime = None
) -> Dict[str, Any]:
    """Generate a single iCloud event."""

    user_id = generate_user_id(random.randint(1, user_pool_size))
    file_id = generate_content_id("file", fake.uuid4())
    event_type = weighted_choice(EVENT_TYPE_PROBS)
    file_type = weighted_choice(FILE_TYPE_PROBS)

    # Generate realistic file size based on type
    size_range = FILE_SIZES.get(file_type, (1, 100))
    file_size_mb = round(random.uniform(size_range[0], size_range[1]), 2)

    if timestamp is None:
        timestamp = datetime.now()

    # Storage tier distribution
    storage_tier = weighted_choice({
        "5GB_Free": 0.40,
        "50GB": 0.30,
        "200GB": 0.20,
        "2TB": 0.08,
        "6TB": 0.01,
        "12TB": 0.01
    })

    # Sync status based on event type
    if event_type in ["upload", "download", "sync"]:
        sync_status = weighted_choice({
            "completed": 0.85,
            "in_progress": 0.10,
            "pending": 0.03,
            "failed": 0.02
        })
    else:
        sync_status = "completed"

    event = {
        "event_id": generate_event_id("icloud"),
        "event_type": event_type,
        "user_id": user_id,
        "file_id": file_id,
        "file_type": file_type,
        "file_size_mb": file_size_mb,
        "timestamp": timestamp.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "device_type": random.choice(DEVICE_TYPES),
        "location": random.choice(LOCATIONS),
        "storage_tier": storage_tier,
        "sync_status": sync_status
    }

    return event


def generate_batch_events(
    num_events: int,
    user_pool_size: int = 1000,
    days_back: int = 7
) -> List[Dict[str, Any]]:
    """Generate batch of events for historical data."""

    events = []
    end_date = datetime.now()
    start_date = end_date - timedelta(days=days_back)

    print(f"☁️  Generating {num_events} iCloud events...")
    print(f"   Date range: {start_date.date()} to {end_date.date()}")

    for i in range(num_events):
        random_offset = random.randint(0, days_back * 24 * 3600)
        event_time = start_date + timedelta(seconds=random_offset)

        event = generate_icloud_event(user_pool_size=user_pool_size, timestamp=event_time)

        if validate_icloud_event(event):
            events.append(event)

        if (i + 1) % 1000 == 0:
            print(f"   Generated {i + 1}/{num_events} events...")

    print(f"✅ Generated {len(events)} valid events")
    return events


def save_events_to_file(events: List[Dict[str, Any]], output_path: str):
    """Save events to JSON file."""
    with open(output_path, 'w') as f:
        for event in events:
            f.write(json.dumps(event) + '\n')
    print(f"💾 Saved {len(events)} events to {output_path}")


def stream_events_to_kafka(
    num_events: int,
    user_pool_size: int = 1000,
    events_per_second: int = 100,
    topic: str = "icloud-events"
):
    """Stream events to Kafka topic."""

    print(f"☁️  Streaming {num_events} iCloud events to Kafka...")
    print(f"   Topic: {topic}")
    print(f"   Rate: {events_per_second} events/second")

    ensure_topic_exists(topic, num_partitions=3)
    producer = create_kafka_producer()

    events_sent = 0
    start_time = time.time()

    try:
        for i in range(num_events):
            event = generate_icloud_event(user_pool_size=user_pool_size)
            send_to_kafka(producer, topic, value=event, key=event["user_id"])
            events_sent += 1

            if events_sent % 100 == 0:
                elapsed = time.time() - start_time
                rate = events_sent / elapsed if elapsed > 0 else 0
                print(f"   Sent {events_sent}/{num_events} events ({rate:.1f} events/sec)")

            if events_per_second > 0:
                time.sleep(1.0 / events_per_second)

    finally:
        producer.flush()
        producer.close()

    elapsed = time.time() - start_time
    print(f"✅ Sent {events_sent} events in {elapsed:.1f}s")


def main():
    parser = argparse.ArgumentParser(description="Generate iCloud events")
    parser.add_argument("--events", type=int, default=10000, help="Number of events")
    parser.add_argument("--users", type=int, default=1000, help="User pool size")
    parser.add_argument("--days", type=int, default=7, help="Days of history")
    parser.add_argument("--streaming", action="store_true", help="Stream to Kafka")
    parser.add_argument("--rate", type=int, default=100, help="Events per second")
    parser.add_argument("--topic", type=str, default="icloud-events", help="Kafka topic")
    parser.add_argument("--output", type=str, default="/tmp/icloud-events.json", help="Output file")

    args = parser.parse_args()

    print("=" * 70)
    print("🍎 iCloud Event Generator")
    print("=" * 70)

    if args.streaming:
        stream_events_to_kafka(args.events, args.users, args.rate, args.topic)
    else:
        events = generate_batch_events(args.events, args.users, args.days)
        save_events_to_file(events, args.output)

    print("=" * 70)
    print("✅ Generation complete!")
    print("=" * 70)


if __name__ == "__main__":
    main()
