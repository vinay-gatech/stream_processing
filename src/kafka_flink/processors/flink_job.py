"""
Apache Flink stream processing job for chat messages.
"""

import json
import time
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.typeinfo import Types
from pyflink.datastream.functions import MapFunction, FilterFunction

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


def create_flink_job():
    """
    Create and configure the Flink job.
    
    Returns:
        Configured StreamExecutionEnvironment
    """
    # Set up Flink environment
    env = StreamExecutionEnvironment.get_execution_environment()
    
    # Set parallelism
    env.set_parallelism(1)
    
    # Get Kafka configuration
    import os
    kafka_config = get_kafka_config()
    kafka_bootstrap_servers = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", 
        "kafka:29092"
    )
    kafka_topic = kafka_config["topic"]
    kafka_group_id = kafka_config["group_id"]
    
    logger.info(f"🚀 Starting Apache Flink job")
    logger.info(f"📡 Kafka: {kafka_bootstrap_servers}")
    logger.info(f"📋 Topic: {kafka_topic}")
    logger.info(f"👥 Group: {kafka_group_id}")
    
    # Wait for Kafka to be ready
    logger.info("⏳ Waiting for Kafka to be ready...")
    time.sleep(5)
    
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
    
    # Print processed messages (for debugging)
    filtered_stream.print()
    
    return env


def main():
    """
    Main function to run the Flink job.
    """
    import os
    try:
        logger.info("🎯 Starting Apache Flink Chat Message Processing Job")
        
        # Create and execute the job
        env = create_flink_job()
        
        logger.info("⚡ Executing Flink job...")
        env.execute("ChatMessageProcessingJob")
        
    except Exception as e:
        logger.error(f"💥 Flink job failed: {str(e)}")
        import traceback
        logger.error(f"📋 Full traceback: {traceback.format_exc()}")
        raise e


if __name__ == "__main__":
    main()

