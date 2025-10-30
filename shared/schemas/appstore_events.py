"""
App Store Event Schemas

This module defines schemas for App Store analytics events.
These events simulate user interactions with the App Store:
- App downloads
- App updates
- App ratings and reviews
- In-app purchases
- Search queries
"""

from typing import Dict, Any

# =============================================================================
# PYDANTIC SCHEMA (for validation and type hints)
# =============================================================================

try:
    from pydantic import BaseModel, Field
    HAS_PYDANTIC = True
except ImportError:
    HAS_PYDANTIC = False
    BaseModel = object


class AppStoreEventSchema(BaseModel if HAS_PYDANTIC else object):
    """
    Schema for App Store events.

    Attributes:
        event_id (str): Unique identifier for the event
        event_type (str): Type of event (download, update, rating, review, iap, search)
        user_id (str): Unique user identifier
        app_id (str): Unique app identifier
        app_name (str): Name of the app
        category (str): App category
        timestamp (str): ISO format timestamp
        device_type (str): Device used
        location (str): User's country/region
        app_version (str): App version (for downloads/updates)
        rating (int): Star rating 1-5 (for rating events)
        review_text (str): Review text (for review events)
        purchase_amount (float): Purchase amount (for IAP events)
        search_query (str): Search query (for search events)
    """

    if HAS_PYDANTIC:
        event_id: str = Field(..., description="Unique event identifier")
        event_type: str = Field(..., description="Event type")
        user_id: str = Field(..., description="Unique user identifier")
        app_id: str = Field(..., description="Unique app identifier")
        app_name: str = Field(..., description="App name")
        category: str = Field(..., description="App category")
        timestamp: str = Field(..., description="ISO timestamp")
        device_type: str = Field(..., description="Device type")
        location: str = Field(..., description="User location")
        app_version: str = Field(default="", description="App version")
        rating: int = Field(default=0, ge=0, le=5, description="Star rating")
        review_text: str = Field(default="", description="Review text")
        purchase_amount: float = Field(default=0.0, ge=0, description="Purchase amount")
        search_query: str = Field(default="", description="Search query")


# =============================================================================
# AVRO SCHEMA (for Kafka serialization)
# =============================================================================

APPSTORE_EVENT_AVRO_SCHEMA = {
    "type": "record",
    "name": "AppStoreEvent",
    "namespace": "com.apple.appstore",
    "doc": "Schema for App Store events",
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
                "symbols": ["download", "update", "rating", "review", "iap", "search"]
            },
            "doc": "Type of App Store event"
        },
        {
            "name": "user_id",
            "type": "string",
            "doc": "Unique identifier for the user"
        },
        {
            "name": "app_id",
            "type": "string",
            "doc": "Unique identifier for the app"
        },
        {
            "name": "app_name",
            "type": "string",
            "doc": "Name of the app"
        },
        {
            "name": "category",
            "type": "string",
            "doc": "App category (Games, Productivity, Social, etc.)"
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
                "symbols": ["iPhone", "iPad", "Mac", "Apple_Watch"]
            },
            "doc": "Device used"
        },
        {
            "name": "location",
            "type": "string",
            "doc": "User's country/region code"
        },
        {
            "name": "app_version",
            "type": ["null", "string"],
            "default": null,
            "doc": "App version for download/update events"
        },
        {
            "name": "rating",
            "type": ["null", "int"],
            "default": null,
            "doc": "Star rating (1-5) for rating events"
        },
        {
            "name": "review_text",
            "type": ["null", "string"],
            "default": null,
            "doc": "Review text for review events"
        },
        {
            "name": "purchase_amount",
            "type": ["null", "double"],
            "default": null,
            "doc": "Purchase amount for in-app purchase events"
        },
        {
            "name": "search_query",
            "type": ["null", "string"],
            "default": null,
            "doc": "Search query for search events"
        }
    ]
}


# =============================================================================
# SPARK SCHEMA (for PySpark DataFrame creation)
# =============================================================================

def get_spark_schema():
    """
    Returns PySpark StructType schema for App Store Events.

    Usage:
        from pyspark.sql import SparkSession
        schema = get_spark_schema()
        df = spark.read.schema(schema).json("path/to/events.json")
    """
    from pyspark.sql.types import (
        StructType, StructField, StringType, IntegerType,
        DoubleType, TimestampType
    )

    return StructType([
        StructField("event_id", StringType(), nullable=False),
        StructField("event_type", StringType(), nullable=False),
        StructField("user_id", StringType(), nullable=False),
        StructField("app_id", StringType(), nullable=False),
        StructField("app_name", StringType(), nullable=False),
        StructField("category", StringType(), nullable=False),
        StructField("timestamp", StringType(), nullable=False),
        StructField("device_type", StringType(), nullable=False),
        StructField("location", StringType(), nullable=False),
        StructField("app_version", StringType(), nullable=True),
        StructField("rating", IntegerType(), nullable=True),
        StructField("review_text", StringType(), nullable=True),
        StructField("purchase_amount", DoubleType(), nullable=True),
        StructField("search_query", StringType(), nullable=True),
    ])


# =============================================================================
# HELPER FUNCTIONS
# =============================================================================

def validate_appstore_event(event: Dict[str, Any]) -> bool:
    """
    Validates an App Store event dictionary against the schema.

    Args:
        event: Dictionary containing App Store event data

    Returns:
        True if valid, False otherwise
    """
    required_fields = [
        "event_id", "event_type", "user_id", "app_id", "app_name",
        "category", "timestamp", "device_type", "location"
    ]

    # Check all required fields exist
    for field in required_fields:
        if field not in event:
            return False

    # Validate event_type
    valid_event_types = ["download", "update", "rating", "review", "iap", "search"]
    if event["event_type"] not in valid_event_types:
        return False

    # Event-specific validations
    if event["event_type"] == "rating":
        if "rating" not in event or not (1 <= event["rating"] <= 5):
            return False

    if event["event_type"] == "iap":
        if "purchase_amount" not in event or event["purchase_amount"] < 0:
            return False

    return True


def calculate_conversion_rate(searches: int, downloads: int) -> float:
    """
    Calculates the search-to-download conversion rate.

    Args:
        searches: Number of search events
        downloads: Number of download events

    Returns:
        Conversion rate as a percentage (0-100)

    Example:
        rate = calculate_conversion_rate(1000, 50)  # Returns 5.0%
    """
    if searches == 0:
        return 0.0
    return (downloads / searches) * 100


def calculate_average_rating(ratings: list) -> float:
    """
    Calculates average rating from a list of ratings.

    Args:
        ratings: List of rating values (1-5)

    Returns:
        Average rating rounded to 2 decimal places

    Example:
        avg = calculate_average_rating([5, 4, 5, 3, 4])  # Returns 4.2
    """
    if not ratings:
        return 0.0
    return round(sum(ratings) / len(ratings), 2)


# =============================================================================
# APP CATEGORIES (for data generation)
# =============================================================================

APP_CATEGORIES = [
    "Games",
    "Productivity",
    "Social Networking",
    "Entertainment",
    "Photo & Video",
    "Health & Fitness",
    "Music",
    "Education",
    "News",
    "Shopping",
    "Travel",
    "Food & Drink",
    "Finance",
    "Utilities",
    "Sports",
    "Weather",
    "Books",
    "Business",
    "Lifestyle",
    "Medical"
]
