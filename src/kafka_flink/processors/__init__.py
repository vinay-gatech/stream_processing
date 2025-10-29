"""
Stream processors for Kafka messages.
"""

from kafka_flink.processors.flink_job import create_flink_job, main as flink_main
from kafka_flink.processors.flink_multiple_sinks import (
    create_flink_job_multiple_sinks,
    main as flink_multiple_sinks_main
)
from kafka_flink.processors.simple_processor import SimpleKafkaProcessor

__all__ = [
    "create_flink_job",
    "flink_main",
    "create_flink_job_multiple_sinks",
    "flink_multiple_sinks_main",
    "SimpleKafkaProcessor",
]

