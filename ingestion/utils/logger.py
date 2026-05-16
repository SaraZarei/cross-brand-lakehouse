"""
ingestion/utils/logger.py
-------------------------
Centralised structured logging for all pipeline components.
Uses loguru for clean, levelled output with JSON support for CloudWatch.
"""

import sys
import json
from loguru import logger


def get_logger(name: str) -> "logger":
    """
    Returns a configured loguru logger with context binding.
    All pipeline modules call this instead of configuring loguru directly.
    """
    logger.remove()  # Remove default handler

    # Console handler — human-readable during local dev
    logger.add(
        sys.stdout,
        format="<green>{time:YYYY-MM-DD HH:mm:ss}</green> | "
               "<level>{level: <8}</level> | "
               "<cyan>{extra[pipeline]}</cyan> | "
               "{message}",
        level="INFO",
        colorize=True
    )

    # JSON handler — structured for CloudWatch / log aggregators
    logger.add(
        sys.stderr,
        format="{message}",
        level="WARNING",
        serialize=True  # Outputs JSON
    )

    return logger.bind(pipeline=name)
