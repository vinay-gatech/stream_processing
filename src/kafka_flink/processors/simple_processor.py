"""
Simple Kafka consumer processor that writes to PostgreSQL.
"""

import json
import time
import psycopg2
from kafka import KafkaConsumer

from kafka_flink.utils.logging import setup_logging, get_logger
from kafka_flink.utils.config import get_kafka_config, get_postgres_config

# Setup logging
setup_logging()
logger = get_logger(__name__)


class SimpleKafkaProcessor:
    """
    Simple Kafka consumer that writes messages to PostgreSQL.
    """
    
    def __init__(self):
        self.kafka_consumer = None
        self.postgres_connection = None
        
    def connect_postgres(self):
        """Connect to PostgreSQL and create table if needed."""
        try:
            # Get PostgreSQL configuration
            db_config = get_postgres_config()
            
            self.postgres_connection = psycopg2.connect(**db_config)
            self.postgres_connection.autocommit = True
            
            # Create table if it doesn't exist
            cursor = self.postgres_connection.cursor()
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS chat_messages (
                    chat_id VARCHAR(255),
                    message_id VARCHAR(255) PRIMARY KEY,
                    sender VARCHAR(255),
                    recipient VARCHAR(255),
                    timestamp BIGINT,
                    processed_by VARCHAR(255)
                )
            """)
            cursor.close()
            
            logger.info("✅ PostgreSQL connection established")
            
        except Exception as e:
            logger.error(f"❌ Failed to connect to PostgreSQL: {str(e)}")
            raise e
    
    def connect_kafka(self):
        """Connect to Kafka."""
        import os
        try:
            kafka_config = get_kafka_config()
            kafka_bootstrap_servers = os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS", 
                "kafka:29092"
            )
            
            self.kafka_consumer = KafkaConsumer(
                kafka_config["topic"],
                bootstrap_servers=kafka_bootstrap_servers,
                group_id=kafka_config["group_id"],
                auto_offset_reset='earliest',
                value_deserializer=lambda x: json.loads(x.decode('utf-8'))
            )
            
            logger.info(f"✅ Connected to Kafka: {kafka_bootstrap_servers}")
            logger.info(
                f"📋 Topic: {kafka_config['topic']}, "
                f"Group: {kafka_config['group_id']}"
            )
            
        except Exception as e:
            logger.error(f"❌ Failed to connect to Kafka: {str(e)}")
            raise e
    
    def process_message(self, message):
        """Process a single message and save to PostgreSQL."""
        try:
            # Extract message data
            chat_id = message.get('chat_id')
            message_id = message.get('message_id')
            sender = message.get('sender')
            recipient = message.get('recipient')
            
            # Validate required fields
            if not all([chat_id, message_id, sender, recipient]):
                logger.warning(f"Incomplete message: {message}")
                return
            
            # Add timestamp and processor info
            timestamp = int(time.time() * 1000)
            processed_by = 'python_processor'
            
            # Save to PostgreSQL
            cursor = self.postgres_connection.cursor()
            cursor.execute("""
                INSERT INTO chat_messages (
                    chat_id, message_id, sender, recipient, 
                    timestamp, processed_by
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (message_id) DO NOTHING
            """, (chat_id, message_id, sender, recipient, timestamp, processed_by))
            cursor.close()
            
            logger.info(
                f"💾 Saved to PostgreSQL: {message_id} from {sender} to {recipient}"
            )
            
        except Exception as e:
            logger.error(f"❌ Error processing message: {str(e)}")
    
    def run(self):
        """Main processing loop."""
        try:
            logger.info("🚀 Starting Simple Kafka Processor")
            
            # Connect to services
            self.connect_postgres()
            self.connect_kafka()
            
            # Process messages
            logger.info("📨 Waiting for messages...")
            for message in self.kafka_consumer:
                logger.info(f"📨 Received message: {message.value}")
                self.process_message(message.value)
                
        except KeyboardInterrupt:
            logger.info("🛑 Processor stopped by user")
        except Exception as e:
            logger.error(f"💥 Processor failed: {str(e)}")
            raise e
        finally:
            self.cleanup()
    
    def cleanup(self):
        """Clean up connections."""
        if self.kafka_consumer:
            self.kafka_consumer.close()
            logger.info("🔌 Kafka consumer closed")
        
        if self.postgres_connection:
            self.postgres_connection.close()
            logger.info("🔌 PostgreSQL connection closed")


def main():
    """Main function."""
    processor = SimpleKafkaProcessor()
    processor.run()


if __name__ == "__main__":
    main()

