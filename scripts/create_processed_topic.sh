#!/bin/bash

# Create processed messages topic for Flink multiple sinks demo
echo "Creating processed_chat_messages topic..."

docker exec kafka-flink-kafka kafka-topics --create \
  --topic processed_chat_messages \
  --bootstrap-server kafka:29092 \
  --partitions 1 \
  --replication-factor 1

echo "Topic created successfully!"
echo "You can now run the Flink job with multiple sinks"

