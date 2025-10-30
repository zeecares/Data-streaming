"""
Logging Configuration

This module provides centralized logging configuration for all Spark and Flink jobs.
"""

import logging
import sys
from typing import Optional


def setup_logging(
    name: str = "apple-lab",
    level: str = "INFO",
    log_file: Optional[str] = None
) -> logging.Logger:
    """
    Sets up logging configuration with consistent formatting.

    Args:
        name: Logger name (typically module or job name)
        level: Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        log_file: Optional file path to write logs to

    Returns:
        Configured logger instance

    Example:
        # In your Spark/Flink job
        logger = setup_logging("music-patterns-job", level="DEBUG")
        logger.info("Starting job...")
        logger.debug("Processing event: %s", event)
        logger.error("Failed to process: %s", error)
    """
    # Create logger
    logger = logging.getLogger(name)
    logger.setLevel(getattr(logging, level.upper()))

    # Remove existing handlers to avoid duplicates
    logger.handlers = []

    # Create formatter
    formatter = logging.Formatter(
        fmt='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )

    # Console handler (stdout)
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(getattr(logging, level.upper()))
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)

    # File handler (if specified)
    if log_file:
        file_handler = logging.FileHandler(log_file)
        file_handler.setLevel(getattr(logging, level.upper()))
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)

    return logger


def get_logger(name: str) -> logging.Logger:
    """
    Gets an existing logger or creates a new one with default config.

    Args:
        name: Logger name

    Returns:
        Logger instance

    Example:
        logger = get_logger(__name__)
        logger.info("Processing started")
    """
    return logging.getLogger(name)
