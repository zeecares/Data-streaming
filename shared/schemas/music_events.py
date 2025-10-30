"""
Apple Music Event Schemas

This module defines schemas for Apple Music streaming events.
These events simulate user interactions with Apple Music:
- Play events
- Pause events
- Skip events
- Song completions
"""

from typing import Dict, Any
from datetime import datetime

# =============================================================================
# PYDANTIC SCHEMA (for validation and type hints)
# =============================================================================

try:
    from pydantic import BaseModel, Field
    HAS_PYDANTIC = True
except ImportError:
    # Fallback if pydantic is not installed
    HAS_PYDANTIC = False
    BaseModel = object


class MusicEventSchema(BaseModel if HAS_PYDANTIC else object):
    """
    Schema for Apple Music streaming events.

    Attributes:
        event_id (str): Unique identifier for the event
        event_type (str): Type of event (play, pause, skip, complete)
        user_id (str): Unique user identifier
        song_id (str): Unique song identifier
        song_name (str): Name of the song
        artist_name (str): Name of the artist
        album_name (str): Name of the album
        genre (str): Music genre
        duration_seconds (int): Total song duration in seconds
        played_seconds (int): How many seconds were played
        timestamp (str): ISO format timestamp of the event
        device_type (str): Device used (iPhone, iPad, Mac, etc.)
        location (str): User's country/region
        subscription_type (str): Individual, Family, or Student
    """

    if HAS_PYDANTIC:
        event_id: str = Field(..., description="Unique event identifier")
        event_type: str = Field(..., description="Event type: play, pause, skip, complete")
        user_id: str = Field(..., description="Unique user identifier")
        song_id: str = Field(..., description="Unique song identifier")
        song_name: str = Field(..., description="Song title")
        artist_name: str = Field(..., description="Artist name")
        album_name: str = Field(..., description="Album name")
        genre: str = Field(..., description="Music genre")
        duration_seconds: int = Field(..., ge=0, description="Total song duration")
        played_seconds: int = Field(..., ge=0, description="Seconds played")
        timestamp: str = Field(..., description="ISO timestamp")
        device_type: str = Field(..., description="Device type")
        location: str = Field(..., description="User location")
        subscription_type: str = Field(..., description="Subscription tier")


# =============================================================================
# AVRO SCHEMA (for Kafka serialization)
# =============================================================================

MUSIC_EVENT_AVRO_SCHEMA = {
    "type": "record",
    "name": "MusicEvent",
    "namespace": "com.apple.music",
    "doc": "Schema for Apple Music streaming events",
    "fields": [
        {
            "name": "event_id",
            "type": "string",
            "doc": "Unique identifier for this event"
        },
        {
            "name": "event_type",
            "type": {
                "type": "enum",
                "name": "EventType",
                "symbols": ["play", "pause", "skip", "complete", "seek"]
            },
            "doc": "Type of music event"
        },
        {
            "name": "user_id",
            "type": "string",
            "doc": "Unique identifier for the user"
        },
        {
            "name": "song_id",
            "type": "string",
            "doc": "Unique identifier for the song"
        },
        {
            "name": "song_name",
            "type": "string",
            "doc": "Name of the song"
        },
        {
            "name": "artist_name",
            "type": "string",
            "doc": "Name of the artist"
        },
        {
            "name": "album_name",
            "type": "string",
            "doc": "Name of the album"
        },
        {
            "name": "genre",
            "type": "string",
            "doc": "Music genre (Pop, Rock, Hip-Hop, etc.)"
        },
        {
            "name": "duration_seconds",
            "type": "int",
            "doc": "Total duration of the song in seconds"
        },
        {
            "name": "played_seconds",
            "type": "int",
            "doc": "Number of seconds the user played"
        },
        {
            "name": "timestamp",
            "type": "string",
            "doc": "ISO 8601 formatted timestamp"
        },
        {
            "name": "device_type",
            "type": {
                "type": "enum",
                "name": "DeviceType",
                "symbols": ["iPhone", "iPad", "Mac", "Apple_Watch", "Apple_TV", "HomePod"]
            },
            "doc": "Device used to play music"
        },
        {
            "name": "location",
            "type": "string",
            "doc": "User's country/region code (US, UK, JP, etc.)"
        },
        {
            "name": "subscription_type",
            "type": {
                "type": "enum",
                "name": "SubscriptionType",
                "symbols": ["Individual", "Family", "Student", "Free"]
            },
            "doc": "Type of Apple Music subscription"
        }
    ]
}


# =============================================================================
# SPARK SCHEMA (for PySpark DataFrame creation)
# =============================================================================

def get_spark_schema():
    """
    Returns PySpark StructType schema for Music Events.

    Usage:
        from pyspark.sql import SparkSession
        schema = get_spark_schema()
        df = spark.read.schema(schema).json("path/to/events.json")
    """
    from pyspark.sql.types import (
        StructType, StructField, StringType, IntegerType, TimestampType
    )

    return StructType([
        StructField("event_id", StringType(), nullable=False),
        StructField("event_type", StringType(), nullable=False),
        StructField("user_id", StringType(), nullable=False),
        StructField("song_id", StringType(), nullable=False),
        StructField("song_name", StringType(), nullable=False),
        StructField("artist_name", StringType(), nullable=False),
        StructField("album_name", StringType(), nullable=False),
        StructField("genre", StringType(), nullable=False),
        StructField("duration_seconds", IntegerType(), nullable=False),
        StructField("played_seconds", IntegerType(), nullable=False),
        StructField("timestamp", StringType(), nullable=False),
        StructField("device_type", StringType(), nullable=False),
        StructField("location", StringType(), nullable=False),
        StructField("subscription_type", StringType(), nullable=False),
    ])


# =============================================================================
# HELPER FUNCTIONS
# =============================================================================

def validate_music_event(event: Dict[str, Any]) -> bool:
    """
    Validates a music event dictionary against the schema.

    Args:
        event: Dictionary containing music event data

    Returns:
        True if valid, False otherwise

    Example:
        event = {
            "event_id": "evt_12345",
            "event_type": "play",
            "user_id": "user_001",
            ...
        }
        is_valid = validate_music_event(event)
    """
    required_fields = [
        "event_id", "event_type", "user_id", "song_id", "song_name",
        "artist_name", "album_name", "genre", "duration_seconds",
        "played_seconds", "timestamp", "device_type", "location",
        "subscription_type"
    ]

    # Check all required fields exist
    for field in required_fields:
        if field not in event:
            return False

    # Validate event_type
    valid_event_types = ["play", "pause", "skip", "complete", "seek"]
    if event["event_type"] not in valid_event_types:
        return False

    # Validate numeric fields
    if not isinstance(event["duration_seconds"], int) or event["duration_seconds"] < 0:
        return False
    if not isinstance(event["played_seconds"], int) or event["played_seconds"] < 0:
        return False

    return True


def calculate_completion_rate(duration_seconds: int, played_seconds: int) -> float:
    """
    Calculates the completion rate (percentage) for a song play.

    Args:
        duration_seconds: Total song duration
        played_seconds: Seconds actually played

    Returns:
        Completion rate as a percentage (0-100)

    Example:
        rate = calculate_completion_rate(180, 90)  # Returns 50.0
    """
    if duration_seconds == 0:
        return 0.0
    return (played_seconds / duration_seconds) * 100


def is_skip_event(event: Dict[str, Any], threshold: float = 30.0) -> bool:
    """
    Determines if an event should be classified as a skip.

    A skip is when the user played less than the threshold percentage
    of the song before moving to the next track.

    Args:
        event: Music event dictionary
        threshold: Minimum completion percentage to not be considered a skip

    Returns:
        True if this is a skip event

    Example:
        event = {"duration_seconds": 180, "played_seconds": 30, ...}
        is_skip = is_skip_event(event)  # Returns True (only 16.6% played)
    """
    completion_rate = calculate_completion_rate(
        event["duration_seconds"],
        event["played_seconds"]
    )
    return completion_rate < threshold
