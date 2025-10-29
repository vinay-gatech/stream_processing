#!/bin/bash

# Kafka topic creation script
# This script creates the chat_messages topic in Kafka

echo "Creating Kafka topic: chat_messages"

# Wait for Kafka to be ready
echo "Waiting for Kafka to be ready..."
sleep 30

# Create the topic
kafka-topics --create \
  --topic chat_messages \
  --bootstrap-server localhost:9093 \
  --partitions 3 \
  --replication-factor 1 \
  --config cleanup.policy=delete \
  --config retention.ms=604800000

# List topics to verify
echo "Listing all topics:"
kafka-topics --list --bootstrap-server localhost:9093

echo "Kafka topic creation completed!"
