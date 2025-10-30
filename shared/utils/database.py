"""
Database Utilities for PostgreSQL

This module provides helper functions for interacting with PostgreSQL
to store and retrieve processed results from Spark and Flink jobs.
"""

import os
from typing import Dict, Any, List, Optional
import psycopg2
from psycopg2.extras import execute_values
import logging

logger = logging.getLogger(__name__)


# =============================================================================
# DATABASE CONFIGURATION
# =============================================================================

def get_db_config() -> Dict[str, str]:
    """
    Retrieves database configuration from environment variables.

    Environment variables:
        POSTGRES_HOST: Database host (default: localhost)
        POSTGRES_PORT: Database port (default: 5432)
        POSTGRES_DB: Database name (default: analytics)
        POSTGRES_USER: Database user (default: applelab)
        POSTGRES_PASSWORD: Database password (default: applelab123)

    Returns:
        Dictionary with database connection parameters

    Example:
        config = get_db_config()
        # Returns: {"host": "localhost", "port": "5432", ...}
    """
    return {
        "host": os.getenv("POSTGRES_HOST", "localhost"),
        "port": os.getenv("POSTGRES_PORT", "5432"),
        "database": os.getenv("POSTGRES_DB", "analytics"),
        "user": os.getenv("POSTGRES_USER", "applelab"),
        "password": os.getenv("POSTGRES_PASSWORD", "applelab123")
    }


# =============================================================================
# CONNECTION MANAGEMENT
# =============================================================================

def get_postgres_connection():
    """
    Creates and returns a PostgreSQL database connection.

    This function establishes a connection to the PostgreSQL database
    using configuration from environment variables.

    Returns:
        psycopg2.connection: Database connection object

    Example:
        conn = get_postgres_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM top_songs")
        results = cursor.fetchall()
        conn.close()

    Note:
        Remember to close the connection when done!
        Use context managers for automatic cleanup:
        ```python
        with get_postgres_connection() as conn:
            # Your code here
            pass
        ```
    """
    config = get_db_config()

    try:
        conn = psycopg2.connect(**config)
        logger.info(f"Connected to PostgreSQL database: {config['database']}")
        return conn
    except psycopg2.Error as e:
        logger.error(f"Failed to connect to PostgreSQL: {e}")
        raise


# =============================================================================
# WRITE OPERATIONS
# =============================================================================

def write_to_postgres(
    table_name: str,
    data: List[Dict[str, Any]],
    columns: Optional[List[str]] = None
) -> int:
    """
    Writes data to PostgreSQL table using bulk insert.

    This function performs a batch insert of multiple rows into a table.
    It's optimized for performance using psycopg2's execute_values.

    Args:
        table_name: Name of the target table
        data: List of dictionaries, each representing a row
        columns: Optional list of column names. If None, uses keys from first dict

    Returns:
        Number of rows inserted

    Example:
        data = [
            {"user_id": "user_001", "total_plays": 50, "date": "2024-01-15"},
            {"user_id": "user_002", "total_plays": 32, "date": "2024-01-15"},
        ]
        rows_inserted = write_to_postgres("music_listening_patterns", data)
        print(f"Inserted {rows_inserted} rows")

    Raises:
        ValueError: If data is empty or columns mismatch
        psycopg2.Error: If database operation fails
    """
    if not data:
        logger.warning("No data to write to PostgreSQL")
        return 0

    # Get columns from first row if not provided
    if columns is None:
        columns = list(data[0].keys())

    # Validate all rows have the same columns
    for row in data:
        if set(row.keys()) != set(columns):
            raise ValueError(f"Row columns {row.keys()} don't match expected {columns}")

    # Prepare values for bulk insert
    values = [[row.get(col) for col in columns] for row in data]

    # Build INSERT query with ON CONFLICT handling
    columns_str = ", ".join(columns)
    placeholders = ", ".join(["%s"] * len(columns))
    query = f"INSERT INTO {table_name} ({columns_str}) VALUES %s"

    # Optional: Add ON CONFLICT clause for upsert behavior
    # Uncomment if you need to update on duplicate keys
    # query += " ON CONFLICT (primary_key_columns) DO UPDATE SET ..."

    try:
        with get_postgres_connection() as conn:
            with conn.cursor() as cursor:
                # Use execute_values for efficient batch insert
                execute_values(cursor, query, values)
                conn.commit()

                rows_inserted = len(data)
                logger.info(f"Successfully inserted {rows_inserted} rows into {table_name}")
                return rows_inserted

    except psycopg2.Error as e:
        logger.error(f"Failed to write to PostgreSQL table {table_name}: {e}")
        raise


def upsert_to_postgres(
    table_name: str,
    data: List[Dict[str, Any]],
    conflict_columns: List[str],
    update_columns: List[str]
) -> int:
    """
    Performs UPSERT (INSERT ... ON CONFLICT UPDATE) to PostgreSQL.

    This function inserts new rows or updates existing rows if there's a conflict
    on specified columns (usually primary key or unique constraint).

    Args:
        table_name: Name of the target table
        data: List of dictionaries, each representing a row
        conflict_columns: Columns to check for conflict (e.g., ["user_id", "date"])
        update_columns: Columns to update on conflict

    Returns:
        Number of rows upserted

    Example:
        data = [
            {"user_id": "user_001", "date": "2024-01-15", "total_plays": 50},
        ]
        rows = upsert_to_postgres(
            "music_listening_patterns",
            data,
            conflict_columns=["user_id", "date"],
            update_columns=["total_plays"]
        )
    """
    if not data:
        return 0

    columns = list(data[0].keys())
    values = [[row.get(col) for col in columns] for row in data]

    columns_str = ", ".join(columns)
    conflict_str = ", ".join(conflict_columns)
    update_str = ", ".join([f"{col} = EXCLUDED.{col}" for col in update_columns])

    query = f"""
        INSERT INTO {table_name} ({columns_str})
        VALUES %s
        ON CONFLICT ({conflict_str})
        DO UPDATE SET {update_str}
    """

    try:
        with get_postgres_connection() as conn:
            with conn.cursor() as cursor:
                execute_values(cursor, query, values)
                conn.commit()

                rows_upserted = len(data)
                logger.info(f"Successfully upserted {rows_upserted} rows into {table_name}")
                return rows_upserted

    except psycopg2.Error as e:
        logger.error(f"Failed to upsert to PostgreSQL table {table_name}: {e}")
        raise


# =============================================================================
# READ OPERATIONS
# =============================================================================

def read_from_postgres(
    query: str,
    params: Optional[tuple] = None,
    as_dict: bool = True
) -> List[Dict[str, Any]]:
    """
    Reads data from PostgreSQL using a SQL query.

    Args:
        query: SQL SELECT query to execute
        params: Optional tuple of parameters for parameterized query
        as_dict: If True, returns list of dicts. If False, returns list of tuples

    Returns:
        List of results (dicts or tuples depending on as_dict parameter)

    Example:
        # Simple query
        results = read_from_postgres("SELECT * FROM top_songs LIMIT 10")

        # Parameterized query
        query = "SELECT * FROM top_songs WHERE date = %s"
        results = read_from_postgres(query, params=("2024-01-15",))

        # Get tuples instead of dicts
        results = read_from_postgres("SELECT song_name, total_plays FROM top_songs", as_dict=False)
    """
    try:
        with get_postgres_connection() as conn:
            if as_dict:
                # Use DictCursor to get results as dictionaries
                from psycopg2.extras import RealDictCursor
                cursor = conn.cursor(cursor_factory=RealDictCursor)
            else:
                cursor = conn.cursor()

            cursor.execute(query, params)
            results = cursor.fetchall()

            logger.info(f"Retrieved {len(results)} rows from PostgreSQL")
            return results

    except psycopg2.Error as e:
        logger.error(f"Failed to read from PostgreSQL: {e}")
        raise


def table_exists(table_name: str) -> bool:
    """
    Checks if a table exists in the database.

    Args:
        table_name: Name of the table to check

    Returns:
        True if table exists, False otherwise

    Example:
        if table_exists("top_songs"):
            print("Table exists!")
        else:
            print("Table does not exist")
    """
    query = """
        SELECT EXISTS (
            SELECT FROM information_schema.tables
            WHERE table_schema = 'public'
            AND table_name = %s
        )
    """

    try:
        results = read_from_postgres(query, params=(table_name,), as_dict=False)
        return results[0][0] if results else False
    except Exception as e:
        logger.error(f"Failed to check if table exists: {e}")
        return False


# =============================================================================
# HELPER FUNCTIONS FOR SPARK/FLINK INTEGRATION
# =============================================================================

def get_jdbc_properties() -> Dict[str, str]:
    """
    Returns JDBC properties for Spark DataFrame write operations.

    This is useful when writing Spark DataFrames directly to PostgreSQL.

    Returns:
        Dictionary with JDBC connection properties

    Example (in Spark):
        properties = get_jdbc_properties()
        df.write.jdbc(
            url="jdbc:postgresql://localhost:5432/analytics",
            table="top_songs",
            mode="append",
            properties=properties
        )
    """
    config = get_db_config()
    return {
        "user": config["user"],
        "password": config["password"],
        "driver": "org.postgresql.Driver"
    }


def get_jdbc_url() -> str:
    """
    Returns JDBC URL for PostgreSQL connection.

    Returns:
        JDBC connection string

    Example:
        jdbc:postgresql://localhost:5432/analytics
    """
    config = get_db_config()
    return f"jdbc:postgresql://{config['host']}:{config['port']}/{config['database']}"
