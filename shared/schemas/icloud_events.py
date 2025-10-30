"""
iCloud Event Schemas

This module defines schemas for iCloud storage and sync events.
These events simulate user interactions with iCloud:
- File uploads (photos, videos, documents)
- Device backups
- Cross-device sync events
- Storage usage updates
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


class iCloudEventSchema(BaseModel if HAS_PYDANTIC else object):
    """
    Schema for iCloud events.

    Attributes:
        event_id (str): Unique identifier for the event
        event_type (str): Type of event (upload, backup, sync, delete)
        user_id (str): Unique user identifier
        file_id (str): Unique file/backup identifier
        file_type (str): Type of file (photo, video, document, backup)
        file_size_mb (float): File size in megabytes
        timestamp (str): ISO format timestamp
        device_type (str): Source device
        location (str): User's country/region
        storage_tier (str): iCloud storage plan (50GB, 200GB, 2TB)
        sync_status (str): Sync status (pending, in_progress, completed, failed)
    """

    if HAS_PYDANTIC:
        event_id: str = Field(..., description="Unique event identifier")
        event_type: str = Field(..., description="Event type")
        user_id: str = Field(..., description="Unique user identifier")
        file_id: str = Field(..., description="Unique file identifier")
        file_type: str = Field(..., description="File type")
        file_size_mb: float = Field(..., ge=0, description="File size in MB")
        timestamp: str = Field(..., description="ISO timestamp")
        device_type: str = Field(..., description="Device type")
        location: str = Field(..., description="User location")
        storage_tier: str = Field(..., description="Storage plan")
        sync_status: str = Field(default="completed", description="Sync status")


# =============================================================================
# AVRO SCHEMA (for Kafka serialization)
# =============================================================================

ICLOUD_EVENT_AVRO_SCHEMA = {
    "type": "record",
    "name": "iCloudEvent",
    "namespace": "com.apple.icloud",
    "doc": "Schema for iCloud storage and sync events",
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
                "symbols": ["upload", "download", "backup", "sync", "delete"]
            },
            "doc": "Type of iCloud event"
        },
        {
            "name": "user_id",
            "type": "string",
            "doc": "Unique identifier for the user"
        },
        {
            "name": "file_id",
            "type": "string",
            "doc": "Unique identifier for the file or backup"
        },
        {
            "name": "file_type",
            "type": {
                "type": "enum",
                "name": "FileType",
                "symbols": ["photo", "video", "document", "backup", "app_data"]
            },
            "doc": "Type of file being processed"
        },
        {
            "name": "file_size_mb",
            "type": "double",
            "doc": "Size of the file in megabytes"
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
            "doc": "Device that initiated the event"
        },
        {
            "name": "location",
            "type": "string",
            "doc": "User's country/region code"
        },
        {
            "name": "storage_tier",
            "type": {
                "type": "enum",
                "name": "StorageTier",
                "symbols": ["5GB_Free", "50GB", "200GB", "2TB", "6TB", "12TB"]
            },
            "doc": "User's iCloud storage plan"
        },
        {
            "name": "sync_status",
            "type": {
                "type": "enum",
                "name": "SyncStatus",
                "symbols": ["pending", "in_progress", "completed", "failed"]
            },
            "doc": "Status of the sync operation"
        }
    ]
}


# =============================================================================
# SPARK SCHEMA (for PySpark DataFrame creation)
# =============================================================================

def get_spark_schema():
    """
    Returns PySpark StructType schema for iCloud Events.

    Usage:
        from pyspark.sql import SparkSession
        schema = get_spark_schema()
        df = spark.read.schema(schema).json("path/to/events.json")
    """
    from pyspark.sql.types import (
        StructType, StructField, StringType, DoubleType, TimestampType
    )

    return StructType([
        StructField("event_id", StringType(), nullable=False),
        StructField("event_type", StringType(), nullable=False),
        StructField("user_id", StringType(), nullable=False),
        StructField("file_id", StringType(), nullable=False),
        StructField("file_type", StringType(), nullable=False),
        StructField("file_size_mb", DoubleType(), nullable=False),
        StructField("timestamp", StringType(), nullable=False),
        StructField("device_type", StringType(), nullable=False),
        StructField("location", StringType(), nullable=False),
        StructField("storage_tier", StringType(), nullable=False),
        StructField("sync_status", StringType(), nullable=False),
    ])


# =============================================================================
# HELPER FUNCTIONS
# =============================================================================

def validate_icloud_event(event: Dict[str, Any]) -> bool:
    """
    Validates an iCloud event dictionary against the schema.

    Args:
        event: Dictionary containing iCloud event data

    Returns:
        True if valid, False otherwise
    """
    required_fields = [
        "event_id", "event_type", "user_id", "file_id", "file_type",
        "file_size_mb", "timestamp", "device_type", "location",
        "storage_tier", "sync_status"
    ]

    # Check all required fields exist
    for field in required_fields:
        if field not in event:
            return False

    # Validate event_type
    valid_event_types = ["upload", "download", "backup", "sync", "delete"]
    if event["event_type"] not in valid_event_types:
        return False

    # Validate numeric fields
    if not isinstance(event["file_size_mb"], (int, float)) or event["file_size_mb"] < 0:
        return False

    return True


def calculate_storage_usage(events: list) -> Dict[str, float]:
    """
    Calculates total storage usage by file type.

    Args:
        events: List of iCloud event dictionaries

    Returns:
        Dictionary with file types as keys and total MB as values

    Example:
        events = [
            {"file_type": "photo", "file_size_mb": 5.2, "event_type": "upload"},
            {"file_type": "photo", "file_size_mb": 3.1, "event_type": "upload"},
            {"file_type": "video", "file_size_mb": 150.0, "event_type": "upload"},
        ]
        usage = calculate_storage_usage(events)
        # Returns: {"photo": 8.3, "video": 150.0}
    """
    usage = {}

    for event in events:
        if event.get("event_type") == "upload":
            file_type = event.get("file_type", "unknown")
            size_mb = event.get("file_size_mb", 0)

            if file_type in usage:
                usage[file_type] += size_mb
            else:
                usage[file_type] = size_mb
        elif event.get("event_type") == "delete":
            file_type = event.get("file_type", "unknown")
            size_mb = event.get("file_size_mb", 0)

            if file_type in usage:
                usage[file_type] = max(0, usage[file_type] - size_mb)

    return usage


def mb_to_gb(mb: float) -> float:
    """
    Converts megabytes to gigabytes.

    Args:
        mb: Size in megabytes

    Returns:
        Size in gigabytes rounded to 2 decimal places

    Example:
        gb = mb_to_gb(1536.5)  # Returns 1.54
    """
    return round(mb / 1024, 2)


def is_storage_full(used_gb: float, tier: str) -> bool:
    """
    Checks if storage is full or near capacity (>90%).

    Args:
        used_gb: Currently used storage in GB
        tier: Storage tier name

    Returns:
        True if storage is at or above 90% capacity

    Example:
        is_full = is_storage_full(180, "200GB")  # Returns True (90% full)
    """
    tier_limits = {
        "5GB_Free": 5,
        "50GB": 50,
        "200GB": 200,
        "2TB": 2048,
        "6TB": 6144,
        "12TB": 12288
    }

    limit = tier_limits.get(tier, 5)
    return used_gb >= (limit * 0.9)


# =============================================================================
# STORAGE TIERS (for data generation)
# =============================================================================

STORAGE_TIERS = {
    "5GB_Free": 5,      # Free tier
    "50GB": 50,         # $0.99/month
    "200GB": 200,       # $2.99/month
    "2TB": 2048,        # $9.99/month
    "6TB": 6144,        # $29.99/month (Family Sharing)
    "12TB": 12288       # $59.99/month (Family Sharing)
}
