#!/bin/bash

# Local Flink Setup Guide
echo "🚀 Apache Flink Local Setup Guide"
echo "=================================="

echo ""
echo "📋 Prerequisites:"
echo "1. Java 11+ installed"
echo "2. Python 3.8+ installed"
echo "3. Kafka running (from Docker Compose)"

echo ""
echo "🔧 Step 1: Install PyFlink"
echo "pip install apache-flink==1.17.1"

echo ""
echo "🔧 Step 2: Download Flink (if not using Docker)"
echo "wget https://archive.apache.org/dist/flink/flink-1.17.1/flink-1.17.1-bin-scala_2.12.tgz"
echo "tar -xzf flink-1.17.1-bin-scala_2.12.tgz"
echo "cd flink-1.17.1"

echo ""
echo "🔧 Step 3: Start Flink Cluster"
echo "bin/start-cluster.sh"

echo ""
echo "🔧 Step 4: Run Flink Job Locally"
echo "python3 simple_flink_job.py"

echo ""
echo "🌐 Access Flink Web UI:"
echo "http://localhost:8081"

echo ""
echo "📊 Monitor Jobs:"
echo "- Jobs: http://localhost:8081/#/overview"
echo "- Job Manager: http://localhost:8081/#/jobmanager"
echo "- Task Managers: http://localhost:8081/#/task-manager"

echo ""
echo "🛑 Stop Flink:"
echo "bin/stop-cluster.sh"

