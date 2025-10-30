"""
Kafka Utilities

This module provides helper functions for interacting with Apache Kafka
for producing and consuming streaming data.
"""

import os
import json
import logging
from typing import Dict, Any, Optional, Callable
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import KafkaError

logger = logging.getLogger(__name__)


# =============================================================================
# KAFKA CONFIGURATION
# =============================================================================

def get_kafka_config() -> Dict[str, str]:
    """
    Retrieves Kafka configuration from environment variables.

    Environment variables:
        KAFKA_BOOTSTRAP_SERVERS: Comma-separated list of Kafka brokers
                                (default: localhost:9093)

    Returns:
        Dictionary with Kafka connection parameters

    Example:
        config = get_kafka_config()
        # Returns: {"bootstrap_servers": "localhost:9093"}
    """
    return {
        "bootstrap_servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9093")
    }


# =============================================================================
# PRODUCER FUNCTIONS
# =============================================================================

def create_kafka_producer(
    value_serializer: str = "json",
    **kwargs
) -> KafkaProducer:
    """
    Creates and returns a Kafka producer instance.

    The producer is configured to serialize Python dictionaries to JSON
    by default, making it easy to send event data to Kafka topics.

    Args:
        value_serializer: Serialization format ("json" or "string")
        **kwargs: Additional KafkaProducer configuration options

    Returns:
        KafkaProducer instance

    Example:
        # Create a JSON producer
        producer = create_kafka_producer()

        # Send a music event
        event = {"song_id": "song_123", "user_id": "user_456", ...}
        producer.send("apple-music-events", value=event)

        # Ensure all messages are sent
        producer.flush()
        producer.close()

    Note:
        Remember to call producer.flush() and producer.close() when done!
    """
    config = get_kafka_config()

    # Set up serializer
    if value_serializer == "json":
        serializer = lambda v: json.dumps(v).encode('utf-8')
    else:
        serializer = lambda v: v.encode('utf-8') if isinstance(v, str) else v

    try:
        producer = KafkaProducer(
            bootstrap_servers=config["bootstrap_servers"],
            value_serializer=serializer,
            # Ensure durability - wait for all replicas to acknowledge
            acks='all',
            # Retry failed sends
            retries=3,
            # Batch settings for efficiency
            batch_size=16384,
            linger_ms=10,
            # Compression for network efficiency
            compression_type='gzip',
            **kwargs
        )

        logger.info(f"Created Kafka producer connected to {config['bootstrap_servers']}")
        return producer

    except KafkaError as e:
        logger.error(f"Failed to create Kafka producer: {e}")
        raise


def send_to_kafka(
    producer: KafkaProducer,
    topic: str,
    value: Dict[str, Any],
    key: Optional[str] = None,
    callback: Optional[Callable] = None
):
    """
    Sends a message to a Kafka topic with error handling.

    This is a convenience wrapper around producer.send() that adds
    logging and error handling.

    Args:
        producer: KafkaProducer instance
        topic: Kafka topic name
        value: Message value (will be serialized)
        key: Optional partition key (for ordering guarantees)
        callback: Optional callback function called when send completes

    Example:
        producer = create_kafka_producer()

        # Send with automatic partitioning
        event = {"user_id": "user_123", "song_id": "song_456"}
        send_to_kafka(producer, "apple-music-events", event)

        # Send with key for partitioning (all events with same key go to same partition)
        send_to_kafka(
            producer,
            "apple-music-events",
            event,
            key="user_123"  # All events for this user go to same partition
        )

        # Send with callback
        def on_send_success(record_metadata):
            print(f"Sent to partition {record_metadata.partition}")

        send_to_kafka(producer, "apple-music-events", event, callback=on_send_success)

        producer.flush()
        producer.close()
    """
    try:
        # Serialize key if provided
        key_bytes = key.encode('utf-8') if key else None

        # Send the message
        future = producer.send(topic, value=value, key=key_bytes)

        # Add callback if provided
        if callback:
            future.add_callback(callback)

        # Add error callback
        future.add_errback(
            lambda e: logger.error(f"Failed to send message to {topic}: {e}")
        )

        logger.debug(f"Sent message to topic '{topic}'")

    except Exception as e:
        logger.error(f"Error sending message to Kafka topic '{topic}': {e}")
        raise


# =============================================================================
# CONSUMER FUNCTIONS
# =============================================================================

def create_kafka_consumer(
    topics: list,
    group_id: str = "apple-lab-consumer",
    value_deserializer: str = "json",
    auto_offset_reset: str = "earliest",
    **kwargs
) -> KafkaConsumer:
    """
    Creates and returns a Kafka consumer instance.

    The consumer is configured to deserialize JSON messages by default.

    Args:
        topics: List of topic names to subscribe to
        group_id: Consumer group ID for coordinating with other consumers
        value_deserializer: Deserialization format ("json" or "string")
        auto_offset_reset: Where to start reading ('earliest' or 'latest')
        **kwargs: Additional KafkaConsumer configuration options

    Returns:
        KafkaConsumer instance

    Example:
        # Create a consumer for Apple Music events
        consumer = create_kafka_consumer(
            topics=["apple-music-events"],
            group_id="music-processor"
        )

        # Consume messages
        for message in consumer:
            event = message.value
            print(f"User {event['user_id']} played {event['song_name']}")

        consumer.close()

    Note:
        The consumer will automatically deserialize JSON messages to dicts.
        Set value_deserializer="string" for plain text messages.
    """
    config = get_kafka_config()

    # Set up deserializer
    if value_deserializer == "json":
        deserializer = lambda v: json.loads(v.decode('utf-8'))
    else:
        deserializer = lambda v: v.decode('utf-8')

    try:
        consumer = KafkaConsumer(
            *topics,
            bootstrap_servers=config["bootstrap_servers"],
            group_id=group_id,
            value_deserializer=deserializer,
            auto_offset_reset=auto_offset_reset,
            # Enable automatic commit of offsets
            enable_auto_commit=True,
            auto_commit_interval_ms=5000,
            # Start from earliest message if no offset is committed
            **kwargs
        )

        logger.info(
            f"Created Kafka consumer in group '{group_id}' "
            f"subscribed to topics: {topics}"
        )
        return consumer

    except KafkaError as e:
        logger.error(f"Failed to create Kafka consumer: {e}")
        raise


# =============================================================================
# UTILITY FUNCTIONS
# =============================================================================

def get_topic_partitions(topic: str) -> int:
    """
    Gets the number of partitions for a Kafka topic.

    Args:
        topic: Topic name

    Returns:
        Number of partitions

    Example:
        num_partitions = get_topic_partitions("apple-music-events")
        print(f"Topic has {num_partitions} partitions")
    """
    from kafka.admin import KafkaAdminClient

    config = get_kafka_config()

    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers=config["bootstrap_servers"]
        )

        topic_metadata = admin_client.list_topics()
        if topic in topic_metadata:
            return len(topic_metadata[topic])
        else:
            logger.warning(f"Topic '{topic}' not found")
            return 0

    except KafkaError as e:
        logger.error(f"Failed to get topic partitions: {e}")
        return 0


def ensure_topic_exists(topic: str, num_partitions: int = 3, replication_factor: int = 1):
    """
    Creates a Kafka topic if it doesn't exist.

    This is useful for setting up topics before running data generators.

    Args:
        topic: Topic name to create
        num_partitions: Number of partitions (default: 3)
        replication_factor: Replication factor (default: 1 for learning environment)

    Example:
        # Ensure topic exists before sending data
        ensure_topic_exists("apple-music-events", num_partitions=3)

        producer = create_kafka_producer()
        send_to_kafka(producer, "apple-music-events", event_data)
    """
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError

    config = get_kafka_config()

    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers=config["bootstrap_servers"]
        )

        topic_list = [NewTopic(
            name=topic,
            num_partitions=num_partitions,
            replication_factor=replication_factor
        )]

        admin_client.create_topics(new_topics=topic_list, validate_only=False)
        logger.info(f"Created Kafka topic '{topic}' with {num_partitions} partitions")

    except TopicAlreadyExistsError:
        logger.info(f"Topic '{topic}' already exists")
    except KafkaError as e:
        logger.error(f"Failed to create topic '{topic}': {e}")
        raise


# =============================================================================
# SPARK/FLINK INTEGRATION HELPERS
# =============================================================================

def get_kafka_source_config(topics: list) -> Dict[str, str]:
    """
    Returns Kafka configuration for Spark Structured Streaming.

    Args:
        topics: List of topic names

    Returns:
        Dictionary with Kafka configuration for Spark

    Example (in Spark):
        config = get_kafka_source_config(["apple-music-events"])

        df = spark.readStream \\
            .format("kafka") \\
            .option("kafka.bootstrap.servers", config["bootstrap_servers"]) \\
            .option("subscribe", config["subscribe"]) \\
            .load()
    """
    kafka_config = get_kafka_config()

    return {
        "bootstrap_servers": kafka_config["bootstrap_servers"],
        "subscribe": ",".join(topics),
        "startingOffsets": "earliest",
        "failOnDataLoss": "false"
    }


def get_flink_kafka_properties() -> Dict[str, str]:
    """
    Returns Kafka properties for Flink KafkaSource.

    Returns:
        Dictionary with Kafka configuration for Flink

    Example (in Flink):
        properties = get_flink_kafka_properties()

        # Create Flink Kafka source
        kafka_source = KafkaSource.builder() \\
            .set_bootstrap_servers(properties["bootstrap.servers"]) \\
            .set_topics("apple-music-events") \\
            .set_group_id("flink-consumer") \\
            .build()
    """
    kafka_config = get_kafka_config()

    return {
        "bootstrap.servers": kafka_config["bootstrap_servers"],
        "group.id": "flink-consumer-group",
        "auto.offset.reset": "earliest"
    }
