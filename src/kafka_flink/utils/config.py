"""
Configuration utilities.
"""

import os
from typing import Dict, Any


def get_kafka_config() -> Dict[str, Any]:
    """
    Get Kafka configuration from environment variables.
    
    Returns:
        Dictionary with Kafka configuration
    """
    return {
        "bootstrap_servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        "topic": os.getenv("KAFKA_TOPIC", "chat_messages"),
        "group_id": os.getenv("KAFKA_GROUP_ID", "flink-chat-consumer"),
    }


def get_postgres_config() -> Dict[str, str]:
    """
    Get PostgreSQL configuration from environment variables.
    
    Returns:
        Dictionary with PostgreSQL configuration
    """
    return {
        "host": os.getenv("POSTGRES_HOST", "postgres"),
        "port": os.getenv("POSTGRES_PORT", "5432"),
        "database": os.getenv("POSTGRES_DB", "chatdb"),
        "user": os.getenv("POSTGRES_USER", "chatuser"),
        "password": os.getenv("POSTGRES_PASSWORD", "chatpass"),
    }

