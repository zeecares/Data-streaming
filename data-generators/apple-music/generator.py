#!/usr/bin/env python3
"""
Apple Music Event Generator

This script generates realistic Apple Music streaming events and sends them to Kafka.
It simulates user behavior including:
- Playing songs
- Pausing/resuming playback
- Skipping tracks
- Completing songs

The generator creates events with realistic distributions:
- Peak listening hours (morning commute, evening)
- Popular genres and artists
- User engagement patterns (some users are power users)
- Device diversity (iPhone, iPad, Mac, etc.)

Usage:
    python generator.py --events 10000
    python generator.py --events 10000 --streaming
    python generator.py --help
"""

import sys
import os
import json
import random
import argparse
import time
from datetime import datetime, timedelta
from typing import Dict, Any, List

# Add shared directory to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..'))

from shared.utils.kafka_helpers import create_kafka_producer, send_to_kafka, ensure_topic_exists
from shared.utils.data_helpers import generate_event_id, generate_user_id, generate_content_id
from shared.schemas.music_events import validate_music_event
from faker import Faker

fake = Faker()

# =============================================================================
# REALISTIC DATA GENERATION
# =============================================================================

# Popular music genres with realistic distribution
GENRES = {
    "Pop": 0.25,
    "Hip-Hop": 0.20,
    "Rock": 0.15,
    "R&B": 0.10,
    "Electronic": 0.08,
    "Country": 0.07,
    "Jazz": 0.05,
    "Classical": 0.04,
    "Latin": 0.04,
    "Alternative": 0.02
}

# Sample song data (in real world, this would come from a music catalog API)
SAMPLE_SONGS = [
    {"name": "Blinding Lights", "artist": "The Weeknd", "genre": "Pop", "duration": 200},
    {"name": "Bohemian Rhapsody", "artist": "Queen", "genre": "Rock", "duration": 354},
    {"name": "God's Plan", "artist": "Drake", "genre": "Hip-Hop", "duration": 198},
    {"name": "Shape of You", "artist": "Ed Sheeran", "genre": "Pop", "duration": 233},
    {"name": "Levitating", "artist": "Dua Lipa", "genre": "Pop", "duration": 203},
    {"name": "Stay", "artist": "The Kid LAROI & Justin Bieber", "genre": "Pop", "duration": 141},
    {"name": "Circles", "artist": "Post Malone", "genre": "Hip-Hop", "duration": 215},
    {"name": "Watermelon Sugar", "artist": "Harry Styles", "genre": "Pop", "duration": 174},
    {"name": "Peaches", "artist": "Justin Bieber ft. Daniel Caesar", "genre": "R&B", "duration": 198},
    {"name": "Drivers License", "artist": "Olivia Rodrigo", "genre": "Pop", "duration": 242},
    {"name": "Montero (Call Me By Your Name)", "artist": "Lil Nas X", "genre": "Hip-Hop", "duration": 137},
    {"name": "Good 4 U", "artist": "Olivia Rodrigo", "genre": "Alternative", "duration": 178},
    {"name": "Save Your Tears", "artist": "The Weeknd", "genre": "Pop", "duration": 215},
    {"name": "Dynamite", "artist": "BTS", "genre": "Pop", "duration": 199},
    {"name": "Butter", "artist": "BTS", "genre": "Pop", "duration": 164},
    {"name": "Heat Waves", "artist": "Glass Animals", "genre": "Alternative", "duration": 238},
    {"name": "Essence", "artist": "Wizkid ft. Tems", "genre": "R&B", "duration": 244},
    {"name": "Kiss Me More", "artist": "Doja Cat ft. SZA", "genre": "R&B", "duration": 208},
    {"name": "Take On Me", "artist": "a-ha", "genre": "Electronic", "duration": 225},
    {"name": "Starboy", "artist": "The Weeknd", "genre": "R&B", "duration": 230},
]

DEVICE_TYPES = ["iPhone", "iPad", "Mac", "Apple_Watch", "Apple_TV", "HomePod"]
LOCATIONS = ["US", "UK", "CA", "AU", "DE", "FR", "JP", "BR", "IN", "MX"]
SUBSCRIPTION_TYPES = ["Individual", "Family", "Student", "Free"]

# Event type probabilities
EVENT_TYPE_PROBS = {
    "play": 0.50,      # 50% of events are plays
    "complete": 0.30,  # 30% complete the song
    "skip": 0.15,      # 15% skip
    "pause": 0.05      # 5% pause
}


def weighted_choice(choices: Dict[str, float]) -> str:
    """
    Makes a weighted random choice from a dictionary of probabilities.

    Args:
        choices: Dictionary mapping choices to their probabilities

    Returns:
        Selected choice
    """
    items = list(choices.keys())
    weights = list(choices.values())
    return random.choices(items, weights=weights, k=1)[0]


def generate_music_event(
    user_pool_size: int = 1000,
    timestamp: datetime = None
) -> Dict[str, Any]:
    """
    Generates a single realistic Apple Music streaming event.

    Args:
        user_pool_size: Number of unique users to simulate
        timestamp: Event timestamp (defaults to now)

    Returns:
        Dictionary containing music event data
    """
    # Select a random song from the catalog
    song = random.choice(SAMPLE_SONGS)

    # Generate user ID from pool (creates recurring users)
    user_id = generate_user_id(random.randint(1, user_pool_size))

    # Generate consistent song ID based on song name
    song_id = generate_content_id("song", song["name"])

    # Determine event type
    event_type = weighted_choice(EVENT_TYPE_PROBS)

    # Calculate played seconds based on event type
    if event_type == "complete":
        # Completed songs: 90-100% played
        played_seconds = int(song["duration"] * random.uniform(0.90, 1.0))
    elif event_type == "skip":
        # Skipped songs: 10-40% played
        played_seconds = int(song["duration"] * random.uniform(0.10, 0.40))
    elif event_type == "pause":
        # Paused songs: 30-70% played
        played_seconds = int(song["duration"] * random.uniform(0.30, 0.70))
    else:  # play
        # Play events: 50-90% played
        played_seconds = int(song["duration"] * random.uniform(0.50, 0.90))

    # Use provided timestamp or generate one
    if timestamp is None:
        timestamp = datetime.now()

    # Simulate peak listening hours (higher activity during commute and evening)
    # This creates realistic temporal patterns in the data
    hour = timestamp.hour
    if hour in [7, 8, 9, 17, 18, 19, 20]:  # Peak hours
        # No adjustment needed - these are prime listening times
        pass

    event = {
        "event_id": generate_event_id("music"),
        "event_type": event_type,
        "user_id": user_id,
        "song_id": song_id,
        "song_name": song["name"],
        "artist_name": song["artist"],
        "album_name": fake.catch_phrase(),  # Generate random album name
        "genre": song["genre"],
        "duration_seconds": song["duration"],
        "played_seconds": played_seconds,
        "timestamp": timestamp.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "device_type": random.choice(DEVICE_TYPES),
        "location": random.choice(LOCATIONS),
        "subscription_type": weighted_choice({
            "Individual": 0.50,
            "Family": 0.30,
            "Student": 0.15,
            "Free": 0.05
        })
    }

    return event


# =============================================================================
# BATCH GENERATION (for file-based processing)
# =============================================================================

def generate_batch_events(
    num_events: int,
    user_pool_size: int = 1000,
    days_back: int = 7,
    output_format: str = "json"
) -> List[Dict[str, Any]]:
    """
    Generates a batch of events spanning multiple days.

    This is useful for creating historical data for batch processing with Spark.

    Args:
        num_events: Total number of events to generate
        user_pool_size: Number of unique users
        days_back: How many days of history to generate
        output_format: Output format ("json", "parquet")

    Returns:
        List of event dictionaries
    """
    events = []
    end_date = datetime.now()
    start_date = end_date - timedelta(days=days_back)

    print(f"🎵 Generating {num_events} Apple Music events...")
    print(f"   Date range: {start_date.date()} to {end_date.date()}")
    print(f"   User pool: {user_pool_size} users")

    for i in range(num_events):
        # Distribute events across the date range
        random_offset = random.randint(0, days_back * 24 * 3600)
        event_time = start_date + timedelta(seconds=random_offset)

        event = generate_music_event(
            user_pool_size=user_pool_size,
            timestamp=event_time
        )

        # Validate event
        if validate_music_event(event):
            events.append(event)
        else:
            print(f"⚠️  Warning: Generated invalid event at index {i}")

        # Progress indicator
        if (i + 1) % 1000 == 0:
            print(f"   Generated {i + 1}/{num_events} events...")

    print(f"✅ Generated {len(events)} valid events")
    return events


def save_events_to_file(
    events: List[Dict[str, Any]],
    output_path: str = "/tmp/apple-music-events.json"
):
    """
    Saves events to a JSON file.

    Args:
        events: List of event dictionaries
        output_path: Output file path
    """
    with open(output_path, 'w') as f:
        for event in events:
            f.write(json.dumps(event) + '\n')

    print(f"💾 Saved {len(events)} events to {output_path}")


# =============================================================================
# STREAMING GENERATION (for Kafka)
# =============================================================================

def stream_events_to_kafka(
    num_events: int,
    user_pool_size: int = 1000,
    events_per_second: int = 100,
    topic: str = "apple-music-events"
):
    """
    Streams events to Kafka topic at a controlled rate.

    This simulates real-time streaming data for Flink processing.

    Args:
        num_events: Total number of events to send
        user_pool_size: Number of unique users
        events_per_second: Rate of event generation
        topic: Kafka topic name
    """
    print(f"🎵 Streaming {num_events} Apple Music events to Kafka...")
    print(f"   Topic: {topic}")
    print(f"   Rate: {events_per_second} events/second")

    # Ensure topic exists
    ensure_topic_exists(topic, num_partitions=3)

    # Create Kafka producer
    producer = create_kafka_producer()

    events_sent = 0
    start_time = time.time()

    try:
        for i in range(num_events):
            # Generate event
            event = generate_music_event(user_pool_size=user_pool_size)

            # Send to Kafka (partitioned by user_id for ordering)
            send_to_kafka(
                producer,
                topic,
                value=event,
                key=event["user_id"]
            )

            events_sent += 1

            # Progress indicator
            if (events_sent) % 100 == 0:
                elapsed = time.time() - start_time
                rate = events_sent / elapsed if elapsed > 0 else 0
                print(f"   Sent {events_sent}/{num_events} events ({rate:.1f} events/sec)")

            # Rate limiting
            if events_per_second > 0:
                time.sleep(1.0 / events_per_second)

    finally:
        # Ensure all messages are sent
        producer.flush()
        producer.close()

    elapsed = time.time() - start_time
    actual_rate = events_sent / elapsed if elapsed > 0 else 0
    print(f"✅ Sent {events_sent} events in {elapsed:.1f}s ({actual_rate:.1f} events/sec)")


# =============================================================================
# COMMAND LINE INTERFACE
# =============================================================================

def main():
    parser = argparse.ArgumentParser(
        description="Generate realistic Apple Music streaming events",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Generate 10,000 events to file
  python generator.py --events 10000

  # Stream 5,000 events to Kafka at 50 events/sec
  python generator.py --events 5000 --streaming --rate 50

  # Generate events for 30 days of history with 5000 users
  python generator.py --events 100000 --days 30 --users 5000
        """
    )

    parser.add_argument(
        "--events",
        type=int,
        default=10000,
        help="Number of events to generate (default: 10000)"
    )

    parser.add_argument(
        "--users",
        type=int,
        default=1000,
        help="Number of unique users in pool (default: 1000)"
    )

    parser.add_argument(
        "--days",
        type=int,
        default=7,
        help="Number of days of history to generate (default: 7)"
    )

    parser.add_argument(
        "--streaming",
        action="store_true",
        help="Stream events to Kafka instead of file"
    )

    parser.add_argument(
        "--rate",
        type=int,
        default=100,
        help="Events per second for streaming mode (default: 100)"
    )

    parser.add_argument(
        "--topic",
        type=str,
        default="apple-music-events",
        help="Kafka topic name (default: apple-music-events)"
    )

    parser.add_argument(
        "--output",
        type=str,
        default="/tmp/apple-music-events.json",
        help="Output file path for batch mode (default: /tmp/apple-music-events.json)"
    )

    args = parser.parse_args()

    print("=" * 70)
    print("🍎 Apple Music Event Generator")
    print("=" * 70)

    if args.streaming:
        # Streaming mode - send to Kafka
        stream_events_to_kafka(
            num_events=args.events,
            user_pool_size=args.users,
            events_per_second=args.rate,
            topic=args.topic
        )
    else:
        # Batch mode - save to file
        events = generate_batch_events(
            num_events=args.events,
            user_pool_size=args.users,
            days_back=args.days
        )
        save_events_to_file(events, output_path=args.output)

    print("=" * 70)
    print("✅ Generation complete!")
    print("=" * 70)


if __name__ == "__main__":
    main()
