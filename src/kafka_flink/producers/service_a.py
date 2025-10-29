"""
ServiceA: FastAPI service for producing chat messages to Kafka.
"""

import uuid
import json
from fastapi import FastAPI, HTTPException
from kafka import KafkaProducer
from typing import List

from kafka_flink.models.message import ChatMessage, ChatMessageRequest
from kafka_flink.utils.logging import setup_logging, get_logger
from kafka_flink.utils.config import get_kafka_config

# Setup logging
setup_logging()
logger = get_logger(__name__)

# Get Kafka configuration
kafka_config = get_kafka_config()
KAFKA_BOOTSTRAP_SERVERS = kafka_config["bootstrap_servers"]
KAFKA_TOPIC = kafka_config["topic"]

# Initialize FastAPI app
app = FastAPI(title="ServiceA - Message Producer", version="1.0.0")


def create_producer() -> KafkaProducer:
    """
    Create and configure a Kafka producer.
    
    Returns:
        Configured KafkaProducer instance
    """
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda k: k.encode('utf-8') if k else None,
        retries=5,
        retry_backoff_ms=1000,
        request_timeout_ms=30000
    )


# Global producer instance
producer = create_producer()


@app.get("/")
async def root():
    """Root endpoint for health check."""
    return {"message": "ServiceA - Chat Message Producer", "status": "running"}


@app.get("/health")
async def health_check():
    """Health check endpoint."""
    return {"status": "healthy", "service": "ServiceA"}


@app.post("/send-message", response_model=ChatMessage)
async def send_message(message_request: ChatMessageRequest):
    """
    Send a chat message to Kafka topic.
    
    Args:
        message_request: Chat message request with sender and recipient
        
    Returns:
        Created chat message with generated IDs
    """
    try:
        # Generate unique IDs
        chat_id = str(uuid.uuid4())
        message_id = str(uuid.uuid4())
        
        # Create message object
        message = ChatMessage(
            chat_id=chat_id,
            message_id=message_id,
            sender=message_request.sender,
            recipient=message_request.recipient
        )
        
        # Send to Kafka
        future = producer.send(
            kafka_config["topic"],
            key=chat_id,  # Use chat_id as key for partitioning
            value=message.dict()
        )
        
        # Wait for confirmation
        record_metadata = future.get(timeout=10)
        
        logger.info(
            f"Message sent successfully: {message_id} to topic "
            f"{record_metadata.topic} partition {record_metadata.partition}"
        )
        
        return message
        
    except Exception as e:
        logger.error(f"Failed to send message: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Failed to send message: {str(e)}")


@app.post("/send-batch-messages")
async def send_batch_messages(messages: List[ChatMessageRequest]):
    """
    Send multiple chat messages to Kafka topic.
    
    Args:
        messages: List of chat message requests
        
    Returns:
        Dictionary with sent messages and count
    """
    try:
        results = []
        futures = []
        
        for message_request in messages:
            # Generate unique IDs
            chat_id = str(uuid.uuid4())
            message_id = str(uuid.uuid4())
            
            # Create message object
            message = ChatMessage(
                chat_id=chat_id,
                message_id=message_id,
                sender=message_request.sender,
                recipient=message_request.recipient
            )
            
            # Send to Kafka
            future = producer.send(
                kafka_config["topic"],
                key=chat_id,
                value=message.dict()
            )
            
            futures.append(future)
            results.append(message)
        
        # Wait for all messages to be sent
        for future in futures:
            future.get(timeout=10)
        
        logger.info(f"Batch of {len(messages)} messages sent successfully")
        
        return {"messages": results, "count": len(results)}
        
    except Exception as e:
        logger.error(f"Failed to send batch messages: {str(e)}")
        raise HTTPException(
            status_code=500, 
            detail=f"Failed to send batch messages: {str(e)}"
        )


@app.get("/kafka-info")
async def get_kafka_info():
    """
    Get Kafka configuration information.
    
    Returns:
        Dictionary with Kafka configuration details
    """
    return {
        "bootstrap_servers": KAFKA_BOOTSTRAP_SERVERS,
        "topic": kafka_config["topic"],
        "producer_config": {
            "retries": 5,
            "retry_backoff_ms": 1000,
            "request_timeout_ms": 30000
        }
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)

