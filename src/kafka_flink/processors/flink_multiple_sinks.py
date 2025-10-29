"""
Apache Flink stream processing job with multiple sinks.
"""

import json
import time
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    FlinkKafkaConsumer,
    FlinkKafkaProducer
)
from pyflink.common.serialization import SimpleStringSchema, Encoder
from pyflink.common.typeinfo import Types
from pyflink.datastream.functions import (
    MapFunction,
    FilterFunction,
    SinkFunction
)
from pyflink.datastream.connectors.filesystem import FileSink, OutputFileConfig

from kafka_flink.utils.logging import setup_logging, get_logger
from kafka_flink.utils.config import get_kafka_config

# Setup logging
setup_logging()
logger = get_logger(__name__)


class ChatMessageProcessor(MapFunction):
    """
    Process chat messages from Kafka.
    """
    
    def map(self, value):
        try:
            # Parse JSON message
            message = json.loads(value)
            
            # Extract fields
            chat_id = message.get('chat_id')
            message_id = message.get('message_id')
            sender = message.get('sender')
            recipient = message.get('recipient')
            
            # Validate required fields
            if not all([chat_id, message_id, sender, recipient]):
                logger.warning(f"Incomplete message: {message}")
                return None
            
            # Create processed message
            processed_message = {
                'chat_id': chat_id,
                'message_id': message_id,
                'sender': sender,
                'recipient': recipient,
                'timestamp': int(time.time() * 1000),
                'processed_by': 'apache_flink'
            }
            
            logger.info(
                f"✅ Flink processed message: {message_id} from {sender} to {recipient}"
            )
            return json.dumps(processed_message)
            
        except Exception as e:
            logger.error(f"❌ Error processing message: {str(e)}")
            return None


class MessageFilter(FilterFunction):
    """
    Filter out invalid messages.
    """
    
    def filter(self, value):
        return value is not None


class LogSink(SinkFunction):
    """
    Custom sink that logs messages to console.
    """
    
    def invoke(self, value, context):
        logger.info(f"📝 LogSink: {value}")


class FileSinkEncoder(Encoder):
    """
    Custom encoder for file sink.
    """
    
    def encode(self, element):
        return element.encode('utf-8') + b'\n'


def create_flink_job_multiple_sinks():
    """
    Create and configure the Flink job with multiple sinks.
    
    Returns:
        Configured StreamExecutionEnvironment
    """
    import os
    
    # Set up Flink environment
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    
    # Get Kafka configuration
    kafka_config = get_kafka_config()
    kafka_bootstrap_servers = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", 
        "kafka:29092"
    )
    kafka_topic = kafka_config["topic"]
    kafka_group_id = kafka_config["group_id"]
    
    logger.info(f"🔗 Connecting to Kafka: {kafka_bootstrap_servers}")
    logger.info(f"📋 Topic: {kafka_topic}, Group: {kafka_group_id}")
    
    # Create Kafka consumer
    kafka_consumer = FlinkKafkaConsumer(
        topics=kafka_topic,
        deserialization_schema=SimpleStringSchema(),
        properties={
            'bootstrap.servers': kafka_bootstrap_servers,
            'group.id': kafka_group_id,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': 'true'
        }
    )
    
    # Add Kafka source
    kafka_stream = env.add_source(kafka_consumer)
    
    # Process messages
    processed_stream = kafka_stream.map(
        ChatMessageProcessor(), 
        output_type=Types.STRING()
    )
    
    # Filter out None values
    filtered_stream = processed_stream.filter(MessageFilter())
    
    # SINK 1: Print to console (default sink)
    filtered_stream.print("Console Output")
    
    # SINK 2: Custom Log Sink
    filtered_stream.add_sink(LogSink()).name("LogSink")
    
    # SINK 3: Write to file
    file_sink = FileSink.for_row_format(
        base_path="/opt/flink/output",
        encoder=FileSinkEncoder()
    ).with_output_file_config(
        OutputFileConfig.builder()
        .with_part_prefix("chat_messages")
        .with_part_suffix(".json")
        .build()
    ).build()
    
    filtered_stream.sink_to(file_sink).name("FileSink")
    
    # SINK 4: Send to another Kafka topic (processed messages)
    kafka_producer = FlinkKafkaProducer(
        topic="processed_chat_messages",
        serialization_schema=SimpleStringSchema(),
        producer_config={
            'bootstrap.servers': kafka_bootstrap_servers
        }
    )
    
    filtered_stream.add_sink(kafka_producer).name("KafkaProducerSink")
    
    logger.info("🎯 Flink job configured with 4 sinks:")
    logger.info("   1. Console Output (print)")
    logger.info("   2. LogSink (custom logging)")
    logger.info("   3. FileSink (write to files)")
    logger.info("   4. KafkaProducerSink (send to processed topic)")
    
    return env


def main():
    """
    Main function to run the Flink job.
    """
    try:
        logger.info(
            "🎯 Starting Apache Flink Chat Message Processing Job with Multiple Sinks"
        )
        
        # Create the Flink job
        env = create_flink_job_multiple_sinks()
        
        # Execute the job
        logger.info("🚀 Executing Flink job...")
        env.execute("ChatMessageProcessingJobWithMultipleSinks")
        
    except Exception as e:
        logger.error(f"💥 Flink job failed: {str(e)}")
        raise e


if __name__ == "__main__":
    main()

