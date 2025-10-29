#!/bin/bash

# Setup script for Kafka-Flink-PostgreSQL Pipeline

echo "🚀 Setting up Kafka-Flink-PostgreSQL Pipeline"
echo "=============================================="

# Check if docker-compose is available
if ! command -v docker-compose &> /dev/null; then
    echo "❌ docker-compose is not installed. Please install Docker Compose first."
    exit 1
fi

# Check if .env file exists
if [ ! -f "docker.env" ]; then
    echo "❌ docker.env file not found. Please create it first."
    exit 1
fi

echo "📦 Starting services with custom configuration..."
docker-compose --env-file docker.env up -d

echo "⏳ Waiting for services to be ready..."
sleep 30

echo "🔧 Creating Kafka topic..."
./create_kafka_topic.sh

echo "✅ Setup completed!"
echo ""
echo "📋 Service URLs:"
echo "  - ServiceA API: http://localhost:8001"
echo "  - Kafka UI: http://localhost:8081"
echo "  - PostgreSQL: localhost:5433"
echo ""
echo "🧪 Test the pipeline:"
echo "  python test_pipeline.py"
echo ""
echo "📊 Check logs:"
echo "  docker-compose logs"
