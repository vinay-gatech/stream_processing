#!/bin/bash

# Cleanup script for Kafka-Flink-PostgreSQL Pipeline

echo "🧹 Cleaning up Kafka-Flink-PostgreSQL Pipeline"
echo "=============================================="

echo "🛑 Stopping services..."
docker-compose --env-file docker.env down

echo "🗑️ Removing volumes (this will delete all data)..."
read -p "Are you sure you want to delete all data? (y/N): " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]; then
    docker-compose --env-file docker.env down -v
    echo "✅ All data has been deleted"
else
    echo "ℹ️ Volumes preserved"
fi

echo "🧽 Cleaning up Docker images..."
docker image prune -f

echo "✅ Cleanup completed!"
