#!/usr/bin/env python3
"""
App Store Event Generator

This script generates realistic App Store analytics events including:
- App downloads
- App updates
- User ratings and reviews
- In-app purchases
- Search queries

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
from shared.schemas.appstore_events import validate_appstore_event, APP_CATEGORIES
from faker import Faker

fake = Faker()

# Sample app data
SAMPLE_APPS = [
    {"name": "TikTok", "category": "Social Networking", "price": 0.0},
    {"name": "Instagram", "category": "Photo & Video", "price": 0.0},
    {"name": "WhatsApp", "category": "Social Networking", "price": 0.0},
    {"name": "Minecraft", "category": "Games", "price": 6.99},
    {"name": "YouTube", "category": "Photo & Video", "price": 0.0},
    {"name": "Spotify", "category": "Music", "price": 0.0},
    {"name": "Netflix", "category": "Entertainment", "price": 0.0},
    {"name": "Uber", "category": "Travel", "price": 0.0},
    {"name": "DoorDash", "category": "Food & Drink", "price": 0.0},
    {"name": "Amazon Shopping", "category": "Shopping", "price": 0.0},
    {"name": "Gmail", "category": "Productivity", "price": 0.0},
    {"name": "Google Maps", "category": "Navigation", "price": 0.0},
    {"name": "Snapchat", "category": "Photo & Video", "price": 0.0},
    {"name": "Twitter", "category": "Social Networking", "price": 0.0},
    {"name": "Zoom", "category": "Business", "price": 0.0},
    {"name": "Duolingo", "category": "Education", "price": 0.0},
    {"name": "Headspace", "category": "Health & Fitness", "price": 0.0},
    {"name": "Robinhood", "category": "Finance", "price": 0.0},
    {"name": "Kindle", "category": "Books", "price": 0.0},
    {"name": "Weather", "category": "Weather", "price": 0.0},
]

DEVICE_TYPES = ["iPhone", "iPad", "Mac", "Apple_Watch"]
LOCATIONS = ["US", "UK", "CA", "AU", "DE", "FR", "JP", "BR", "IN", "MX"]

EVENT_TYPE_PROBS = {
    "download": 0.35,
    "update": 0.25,
    "rating": 0.15,
    "review": 0.10,
    "iap": 0.10,
    "search": 0.05
}

REVIEW_TEMPLATES = [
    "Great app! Really love the {feature}.",
    "Best {category} app I've used!",
    "Needs improvement in {feature}.",
    "Perfect for {use_case}!",
    "Could be better. {complaint}",
    "Amazing experience! Highly recommend.",
    "Not what I expected. {complaint}",
    "Works perfectly on my {device}!",
]


def weighted_choice(choices: Dict[str, float]) -> str:
    items = list(choices.keys())
    weights = list(choices.values())
    return random.choices(items, weights=weights, k=1)[0]


def generate_appstore_event(
    user_pool_size: int = 1000,
    timestamp: datetime = None
) -> Dict[str, Any]:
    """Generate a single App Store event."""

    app = random.choice(SAMPLE_APPS)
    user_id = generate_user_id(random.randint(1, user_pool_size))
    app_id = generate_content_id("app", app["name"])
    event_type = weighted_choice(EVENT_TYPE_PROBS)

    if timestamp is None:
        timestamp = datetime.now()

    event = {
        "event_id": generate_event_id("app"),
        "event_type": event_type,
        "user_id": user_id,
        "app_id": app_id,
        "app_name": app["name"],
        "category": app["category"],
        "timestamp": timestamp.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "device_type": random.choice(DEVICE_TYPES),
        "location": random.choice(LOCATIONS),
    }

    # Add event-specific fields
    if event_type in ["download", "update"]:
        event["app_version"] = f"{random.randint(1, 10)}.{random.randint(0, 9)}.{random.randint(0, 20)}"

    elif event_type == "rating":
        # Ratings distribution: skewed toward higher ratings
        rating_choices = {1: 0.05, 2: 0.05, 3: 0.15, 4: 0.30, 5: 0.45}
        event["rating"] = int(weighted_choice({str(k): v for k, v in rating_choices.items()}))

    elif event_type == "review":
        # Rating with review text
        rating_choices = {1: 0.05, 2: 0.05, 3: 0.15, 4: 0.30, 5: 0.45}
        event["rating"] = int(weighted_choice({str(k): v for k, v in rating_choices.items()}))

        template = random.choice(REVIEW_TEMPLATES)
        review_text = template.format(
            feature=random.choice(["interface", "performance", "design", "features"]),
            category=app["category"].lower(),
            use_case=random.choice(["work", "entertainment", "daily use"]),
            complaint=random.choice(["crashes sometimes", "slow loading", "missing features"]),
            device=random.choice(["iPhone", "iPad"])
        )
        event["review_text"] = review_text

    elif event_type == "iap":
        # In-app purchase amounts (common price tiers)
        iap_amounts = [0.99, 1.99, 2.99, 4.99, 9.99, 19.99, 49.99, 99.99]
        event["purchase_amount"] = random.choice(iap_amounts)

    elif event_type == "search":
        # Generate search query
        search_queries = [
            app["category"].lower(),
            app["name"].lower(),
            fake.word() + " app",
            random.choice(["games", "productivity", "social", "photo editor", "music player"])
        ]
        event["search_query"] = random.choice(search_queries)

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

    print(f"📱 Generating {num_events} App Store events...")
    print(f"   Date range: {start_date.date()} to {end_date.date()}")

    for i in range(num_events):
        random_offset = random.randint(0, days_back * 24 * 3600)
        event_time = start_date + timedelta(seconds=random_offset)

        event = generate_appstore_event(user_pool_size=user_pool_size, timestamp=event_time)

        if validate_appstore_event(event):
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
    topic: str = "app-store-events"
):
    """Stream events to Kafka topic."""

    print(f"📱 Streaming {num_events} App Store events to Kafka...")
    print(f"   Topic: {topic}")
    print(f"   Rate: {events_per_second} events/second")

    ensure_topic_exists(topic, num_partitions=3)
    producer = create_kafka_producer()

    events_sent = 0
    start_time = time.time()

    try:
        for i in range(num_events):
            event = generate_appstore_event(user_pool_size=user_pool_size)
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
    parser = argparse.ArgumentParser(description="Generate App Store events")
    parser.add_argument("--events", type=int, default=10000, help="Number of events")
    parser.add_argument("--users", type=int, default=1000, help="User pool size")
    parser.add_argument("--days", type=int, default=7, help="Days of history")
    parser.add_argument("--streaming", action="store_true", help="Stream to Kafka")
    parser.add_argument("--rate", type=int, default=100, help="Events per second")
    parser.add_argument("--topic", type=str, default="app-store-events", help="Kafka topic")
    parser.add_argument("--output", type=str, default="/tmp/app-store-events.json", help="Output file")

    args = parser.parse_args()

    print("=" * 70)
    print("🍎 App Store Event Generator")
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
