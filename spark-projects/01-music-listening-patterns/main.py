#!/usr/bin/env python3
"""
Music Listening Patterns - Spark Implementation (Beginner)

This script demonstrates basic Spark DataFrame operations to analyze
Apple Music streaming data in batch mode.

Learning Focus:
- Reading JSON data into DataFrames
- Basic transformations (select, filter)
- Aggregations (groupBy, agg, count, sum, avg)
- Writing results to PostgreSQL
- Understanding Spark's lazy evaluation model

Author: Apple Services Analytics Lab
"""

import sys
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, sum as spark_sum, avg, hour,
    to_date, round as spark_round, when
)

# Add shared utilities to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..'))
from shared.utils.database import get_jdbc_url, get_jdbc_properties
from shared.utils.logging_config import setup_logging

# =============================================================================
# SETUP
# =============================================================================

# Configure logging for better debugging
logger = setup_logging("music-patterns-spark", level="INFO")

# Create Spark session
# NOTE: In a learning environment, we use local mode
# In production, this would connect to a Spark cluster
spark = SparkSession.builder \
    .appName("MusicListeningPatterns") \
    .master("local[*]") \
    .config("spark.driver.memory", "2g") \
    .getOrCreate()

# Set log level to reduce noise
spark.sparkContext.setLogLevel("WARN")

logger.info("=" * 70)
logger.info("🎵 Music Listening Patterns Analysis (Spark)")
logger.info("=" * 70)

# =============================================================================
# STEP 1: READ DATA
# =============================================================================

logger.info("📖 Step 1: Reading Apple Music events from JSON...")

# Define the data path
# TODO: In production, this would be an S3 path or HDFS
data_path = "/tmp/apple-music-events.json"

# Read JSON data into DataFrame
# Spark automatically infers the schema from JSON
df = spark.read.json(data_path)

# Show schema to understand data structure
logger.info("Data Schema:")
df.printSchema()

# Count total events
total_events = df.count()
logger.info(f"✅ Loaded {total_events:,} music events")

# Show sample records
logger.info("Sample records:")
df.show(5, truncate=False)

# =============================================================================
# STEP 2: CALCULATE USER LISTENING PATTERNS
# =============================================================================

logger.info("📊 Step 2: Calculating daily listening patterns per user...")

# Extract date from timestamp for grouping
# Add calculated columns for analysis
df_with_date = df.withColumn("date", to_date(col("timestamp")))

# Calculate completion rate: (played_seconds / duration_seconds) * 100
df_with_metrics = df_with_date.withColumn(
    "completion_rate",
    spark_round((col("played_seconds") / col("duration_seconds")) * 100, 2)
)

# Determine if event was a skip (< 30% completion)
df_with_metrics = df_with_metrics.withColumn(
    "is_skip",
    when(col("completion_rate") < 30, 1).otherwise(0)
)

# Group by user and date to calculate daily metrics
user_patterns = df_with_metrics.groupBy("user_id", "date").agg(
    count("*").alias("total_plays"),
    spark_round(spark_sum("played_seconds") / 60, 2).alias("total_listening_minutes"),
    count(when(col("song_id").isNotNull(), 1)).alias("unique_songs_played"),
    spark_round(avg("completion_rate"), 2).alias("completion_rate"),
    spark_round((spark_sum("is_skip") / count("*")) * 100, 2).alias("skip_rate")
)

logger.info("Sample user listening patterns:")
user_patterns.show(10)

# =============================================================================
# STEP 3: IDENTIFY TOP SONGS
# =============================================================================

logger.info("🏆 Step 3: Identifying top 100 songs...")

# Group by song to calculate metrics
top_songs = df_with_metrics.groupBy("song_id", "song_name", "artist_name").agg(
    count("*").alias("total_plays"),
    count("user_id").alias("unique_listeners"),
    spark_round(avg("completion_rate"), 2).alias("avg_completion_rate")
).orderBy(col("total_plays").desc()).limit(100)

# Add date column for time-series analysis
top_songs = top_songs.withColumn("date", to_date(col("timestamp")))

logger.info("Top 10 songs:")
top_songs.show(10)

# =============================================================================
# STEP 4: FIND PEAK LISTENING HOURS
# =============================================================================

logger.info("⏰ Step 4: Finding peak listening hours...")

# Extract hour from timestamp
df_with_hour = df_with_date.withColumn("hour_of_day", hour(col("timestamp")))

# Group by hour and date
peak_hours = df_with_hour.groupBy("hour_of_day", "date").agg(
    count("*").alias("total_plays"),
    count("user_id").alias("unique_users")
).orderBy("hour_of_day")

logger.info("Listening activity by hour:")
peak_hours.show(24)

# =============================================================================
# STEP 5: WRITE RESULTS TO POSTGRESQL
# =============================================================================

logger.info("💾 Step 5: Writing results to PostgreSQL...")

# Get database connection details
jdbc_url = get_jdbc_url()
jdbc_properties = get_jdbc_properties()

try:
    # Write user listening patterns
    logger.info("Writing user_listening_patterns table...")
    user_patterns.write.jdbc(
        url=jdbc_url,
        table="music_listening_patterns",
        mode="append",  # append = add to existing data
        properties=jdbc_properties
    )
    logger.info("✅ Wrote user listening patterns")

    # Write top songs
    logger.info("Writing top_songs table...")
    top_songs.write.jdbc(
        url=jdbc_url,
        table="top_songs",
        mode="append",
        properties=jdbc_properties
    )
    logger.info("✅ Wrote top songs")

    # Write peak hours
    logger.info("Writing peak_listening_hours table...")
    peak_hours.write.jdbc(
        url=jdbc_url,
        table="peak_listening_hours",
        mode="append",
        properties=jdbc_properties
    )
    logger.info("✅ Wrote peak listening hours")

except Exception as e:
    logger.error(f"❌ Failed to write to PostgreSQL: {e}")
    logger.info("Continuing with console output only...")

# =============================================================================
# SUMMARY
# =============================================================================

logger.info("=" * 70)
logger.info("✅ Analysis Complete!")
logger.info("=" * 70)
logger.info(f"Total events processed: {total_events:,}")
logger.info(f"Unique users: {df.select('user_id').distinct().count()}")
logger.info(f"Unique songs: {df.select('song_id').distinct().count()}")
logger.info(f"Date range: {df.agg({'date': 'min'}).collect()[0][0]} to {df.agg({'date': 'max'}).collect()[0][0]}")
logger.info("=" * 70)

# Stop Spark session
spark.stop()
