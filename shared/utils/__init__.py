"""
Apple Services Analytics Lab - Shared Utilities

This module provides common utilities used across Spark and Flink projects:
- Database connections
- Kafka helpers
- Data generation utilities
- Logging configuration
- Common transformations
"""

from .database import get_postgres_connection, write_to_postgres, read_from_postgres
from .kafka_helpers import create_kafka_producer, create_kafka_consumer, send_to_kafka
from .logging_config import setup_logging, get_logger
from .data_helpers import (
    parse_timestamp,
    format_timestamp,
    calculate_date_range,
    generate_user_id,
    generate_event_id
)

__all__ = [
    # Database
    'get_postgres_connection',
    'write_to_postgres',
    'read_from_postgres',
    # Kafka
    'create_kafka_producer',
    'create_kafka_consumer',
    'send_to_kafka',
    # Logging
    'setup_logging',
    'get_logger',
    # Data helpers
    'parse_timestamp',
    'format_timestamp',
    'calculate_date_range',
    'generate_user_id',
    'generate_event_id',
]
