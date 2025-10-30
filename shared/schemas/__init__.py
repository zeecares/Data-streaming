"""
Apple Services Analytics Lab - Data Schemas

This module defines the data schemas for all Apple service events.
Schemas are used for:
- Data validation
- Serialization/deserialization
- Documentation of event structures
"""

from .music_events import MusicEventSchema, MUSIC_EVENT_AVRO_SCHEMA
from .appstore_events import AppStoreEventSchema, APPSTORE_EVENT_AVRO_SCHEMA
from .icloud_events import iCloudEventSchema, ICLOUD_EVENT_AVRO_SCHEMA

__all__ = [
    'MusicEventSchema',
    'MUSIC_EVENT_AVRO_SCHEMA',
    'AppStoreEventSchema',
    'APPSTORE_EVENT_AVRO_SCHEMA',
    'iCloudEventSchema',
    'ICLOUD_EVENT_AVRO_SCHEMA',
]
