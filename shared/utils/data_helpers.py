"""
Data Helper Utilities

This module provides common data manipulation and generation functions
used across all projects.
"""

import uuid
import hashlib
from datetime import datetime, timedelta
from typing import List, Tuple


# =============================================================================
# TIMESTAMP UTILITIES
# =============================================================================

def parse_timestamp(timestamp_str: str) -> datetime:
    """
    Parses an ISO format timestamp string to datetime object.

    Args:
        timestamp_str: ISO 8601 formatted timestamp string

    Returns:
        datetime object

    Example:
        dt = parse_timestamp("2024-01-15T14:30:00Z")
        # Returns: datetime(2024, 1, 15, 14, 30, 0)
    """
    # Handle both with and without timezone
    for fmt in ["%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S"]:
        try:
            return datetime.strptime(timestamp_str, fmt)
        except ValueError:
            continue

    raise ValueError(f"Could not parse timestamp: {timestamp_str}")


def format_timestamp(dt: datetime, format_type: str = "iso") -> str:
    """
    Formats a datetime object as a string.

    Args:
        dt: datetime object
        format_type: Output format ("iso", "date", "datetime")

    Returns:
        Formatted timestamp string

    Example:
        dt = datetime.now()
        iso_str = format_timestamp(dt, "iso")  # "2024-01-15T14:30:00Z"
        date_str = format_timestamp(dt, "date")  # "2024-01-15"
    """
    if format_type == "iso":
        return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    elif format_type == "date":
        return dt.strftime("%Y-%m-%d")
    elif format_type == "datetime":
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    else:
        raise ValueError(f"Unknown format_type: {format_type}")


def calculate_date_range(
    start_date: str,
    end_date: str
) -> List[str]:
    """
    Generates a list of dates between start and end (inclusive).

    Args:
        start_date: Start date in YYYY-MM-DD format
        end_date: End date in YYYY-MM-DD format

    Returns:
        List of date strings

    Example:
        dates = calculate_date_range("2024-01-01", "2024-01-05")
        # Returns: ["2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"]
    """
    start = datetime.strptime(start_date, "%Y-%m-%d")
    end = datetime.strptime(end_date, "%Y-%m-%d")

    dates = []
    current = start
    while current <= end:
        dates.append(current.strftime("%Y-%m-%d"))
        current += timedelta(days=1)

    return dates


def get_date_parts(timestamp_str: str) -> Tuple[int, int, int, int]:
    """
    Extracts date parts from a timestamp.

    Args:
        timestamp_str: ISO format timestamp

    Returns:
        Tuple of (year, month, day, hour)

    Example:
        year, month, day, hour = get_date_parts("2024-01-15T14:30:00Z")
        # Returns: (2024, 1, 15, 14)
    """
    dt = parse_timestamp(timestamp_str)
    return dt.year, dt.month, dt.day, dt.hour


# =============================================================================
# ID GENERATION UTILITIES
# =============================================================================

def generate_event_id(prefix: str = "evt") -> str:
    """
    Generates a unique event ID.

    Args:
        prefix: Prefix for the ID (e.g., "evt", "music", "app")

    Returns:
        Unique event ID string

    Example:
        event_id = generate_event_id("music")
        # Returns: "music_a1b2c3d4e5f6..."
    """
    unique_id = uuid.uuid4().hex[:12]
    return f"{prefix}_{unique_id}"


def generate_user_id(index: int) -> str:
    """
    Generates a consistent user ID from an index.

    This function generates the same user ID for the same index,
    which is useful for creating a fixed set of users.

    Args:
        index: User index number

    Returns:
        User ID string

    Example:
        user_id = generate_user_id(42)
        # Returns: "user_0000042"

        # Always returns same ID for same index
        assert generate_user_id(42) == generate_user_id(42)
    """
    return f"user_{index:07d}"


def generate_content_id(content_type: str, name: str) -> str:
    """
    Generates a deterministic content ID from a name.

    This ensures the same name always generates the same ID,
    which is useful for consistent song/app IDs.

    Args:
        content_type: Type of content ("song", "app", "file")
        name: Content name

    Returns:
        Content ID string

    Example:
        song_id = generate_content_id("song", "Bohemian Rhapsody")
        # Returns: "song_a1b2c3d4"

        # Same name always gives same ID
        assert generate_content_id("song", "Hey Jude") == generate_content_id("song", "Hey Jude")
    """
    # Create hash of the name
    hash_obj = hashlib.md5(name.encode())
    hash_hex = hash_obj.hexdigest()[:8]

    return f"{content_type}_{hash_hex}"


# =============================================================================
# DATA VALIDATION UTILITIES
# =============================================================================

def is_valid_email(email: str) -> bool:
    """
    Simple email validation.

    Args:
        email: Email address to validate

    Returns:
        True if email appears valid

    Example:
        is_valid_email("user@apple.com")  # Returns: True
        is_valid_email("invalid")  # Returns: False
    """
    return "@" in email and "." in email.split("@")[1]


def sanitize_string(text: str, max_length: int = 255) -> str:
    """
    Sanitizes a string for database storage.

    Args:
        text: Input string
        max_length: Maximum allowed length

    Returns:
        Sanitized string

    Example:
        clean = sanitize_string("  Hello World!  ", max_length=10)
        # Returns: "Hello Worl"
    """
    # Remove leading/trailing whitespace
    text = text.strip()

    # Truncate if needed
    if len(text) > max_length:
        text = text[:max_length]

    return text


# =============================================================================
# STATISTICAL UTILITIES
# =============================================================================

def calculate_percentile(values: List[float], percentile: int) -> float:
    """
    Calculates a percentile from a list of values.

    Args:
        values: List of numeric values
        percentile: Percentile to calculate (0-100)

    Returns:
        Percentile value

    Example:
        values = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
        p50 = calculate_percentile(values, 50)  # Returns: 5.5 (median)
        p95 = calculate_percentile(values, 95)  # Returns: 9.5
    """
    if not values:
        return 0.0

    sorted_values = sorted(values)
    index = (len(sorted_values) - 1) * (percentile / 100.0)

    # Linear interpolation if index is not an integer
    lower = int(index)
    upper = min(lower + 1, len(sorted_values) - 1)
    weight = index - lower

    return sorted_values[lower] * (1 - weight) + sorted_values[upper] * weight


def calculate_moving_average(values: List[float], window_size: int = 3) -> List[float]:
    """
    Calculates moving average over a window.

    Args:
        values: List of numeric values
        window_size: Size of the moving window

    Returns:
        List of moving averages

    Example:
        values = [1, 2, 3, 4, 5]
        ma = calculate_moving_average(values, window_size=3)
        # Returns: [1.0, 1.5, 2.0, 3.0, 4.0]
    """
    if not values:
        return []

    moving_averages = []
    for i in range(len(values)):
        start = max(0, i - window_size + 1)
        window = values[start:i + 1]
        moving_averages.append(sum(window) / len(window))

    return moving_averages


# =============================================================================
# FORMATTING UTILITIES
# =============================================================================

def format_bytes(bytes_value: int) -> str:
    """
    Formats bytes as human-readable string.

    Args:
        bytes_value: Size in bytes

    Returns:
        Formatted string (e.g., "1.5 GB")

    Example:
        format_bytes(1536000000)  # Returns: "1.43 GB"
        format_bytes(5242880)  # Returns: "5.00 MB"
    """
    for unit in ['B', 'KB', 'MB', 'GB', 'TB']:
        if bytes_value < 1024.0:
            return f"{bytes_value:.2f} {unit}"
        bytes_value /= 1024.0
    return f"{bytes_value:.2f} PB"


def format_duration(seconds: int) -> str:
    """
    Formats seconds as human-readable duration.

    Args:
        seconds: Duration in seconds

    Returns:
        Formatted string (e.g., "2h 15m 30s")

    Example:
        format_duration(8130)  # Returns: "2h 15m 30s"
        format_duration(90)  # Returns: "1m 30s"
    """
    hours = seconds // 3600
    minutes = (seconds % 3600) // 60
    secs = seconds % 60

    parts = []
    if hours > 0:
        parts.append(f"{hours}h")
    if minutes > 0:
        parts.append(f"{minutes}m")
    if secs > 0 or not parts:
        parts.append(f"{secs}s")

    return " ".join(parts)
