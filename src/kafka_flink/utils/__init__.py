"""
Utility functions for the Kafka-Flink pipeline.
"""

from kafka_flink.utils.logging import setup_logging, get_logger
from kafka_flink.utils.config import get_kafka_config, get_postgres_config

__all__ = [
    "setup_logging",
    "get_logger",
    "get_kafka_config",
    "get_postgres_config",
]

