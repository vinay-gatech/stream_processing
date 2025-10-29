# Kafka-Flink-PostgreSQL Pipeline

This project implements a complete data pipeline where ServiceA (FastAPI) sends chat messages to Kafka, which are then processed by both a simple Python processor and a real Apache Flink job, and stored in PostgreSQL.

## Project Structure

```
kafka_flink/
├── src/
│   └── kafka_flink/          # Main Python package
│       ├── __init__.py
│       ├── models/           # Data models
│       │   ├── __init__.py
│       │   └── message.py
│       ├── producers/        # Message producers
│       │   ├── __init__.py
│       │   └── service_a.py
│       ├── processors/       # Stream processors
│       │   ├── __init__.py
│       │   ├── flink_job.py
│       │   ├── flink_multiple_sinks.py
│       │   └── simple_processor.py
│       └── utils/            # Utility functions
│           ├── __init__.py
│           ├── config.py
│           └── logging.py
├── scripts/                  # Shell and Python scripts
│   ├── *.sh                  # Utility scripts
│   └── run_*.py              # Entry point scripts
├── docker/                   # Dockerfiles
│   ├── Dockerfile.service-a
│   ├── Dockerfile.flink
│   └── Dockerfile.flink-processor
├── tests/                    # Test files
│   └── test_pipeline.py
├── docs/                     # Documentation
│   ├── FLINK_ARCHITECTURE.md
│   └── MEDIUM_ARTICLE.md
├── docker-compose.yml        # Docker Compose configuration
├── requirements.txt          # Python dependencies
├── setup.py                  # Package setup
└── README.md                 # This file
```

## Architecture

```
ServiceA (FastAPI) → Kafka → [Python Processor + Apache Flink] → PostgreSQL
```

## Components

1. **ServiceA**: FastAPI service that produces chat messages to Kafka
2. **Kafka**: Message broker for streaming data
3. **Python Processor**: Simple Kafka consumer that writes to PostgreSQL
4. **Apache Flink**: Real Flink job for stream processing (consumes from Kafka)
5. **PostgreSQL**: Relational database for storing chat messages
6. **Zookeeper**: Coordination service for Kafka

## Data Schema

### Chat Message Format
```json
{
  "chat_id": "unique-uuid",
  "message_id": "unique-uuid", 
  "sender": "user A",
  "recipient": "user B"
}
```

### PostgreSQL Table Schema
- **Table**: `chat_messages`
- **Columns**:
  - `id` (SERIAL PRIMARY KEY)
  - `chat_id` (VARCHAR(255))
  - `message_id` (VARCHAR(255) UNIQUE)
  - `sender` (VARCHAR(255))
  - `recipient` (VARCHAR(255))
  - `timestamp` (BIGINT)
  - `created_at` (TIMESTAMP)

## Quick Start

### Prerequisites
- Docker and Docker Compose
- Python 3.11+

### 1. Start the Infrastructure

```bash
# Start all services using the environment configuration
docker-compose --env-file docker.env up -d

# Check service status
docker-compose ps
```

### 2. Create Kafka Topic

```bash
# Run the topic creation script
./scripts/create_kafka_topic.sh
```

### 3. Test the Pipeline

#### Send a single message:
```bash
curl -X POST "http://localhost:8001/send-message" \
  -H "Content-Type: application/json" \
  -d '{
    "sender": "Alice",
    "recipient": "Bob"
  }'
```

#### Send multiple messages:
```bash
curl -X POST "http://localhost:8001/send-batch-messages" \
  -H "Content-Type: application/json" \
  -d '[
    {"sender": "Alice", "recipient": "Bob"},
    {"sender": "Charlie", "recipient": "Diana"},
    {"sender": "Eve", "recipient": "Frank"}
  ]'
```

## Service Endpoints

### ServiceA (FastAPI) - Port 8001

- `GET /` - Health check
- `GET /health` - Service status
- `POST /send-message` - Send single message
- `POST /send-batch-messages` - Send multiple messages
- `GET /kafka-info` - Kafka configuration info

## Monitoring

### Kafka UI - Port 8081
Access Kafka UI at: http://localhost:8081

### Apache Flink Web UI - Port 8082
Access Flink Web UI at: http://localhost:8082

### PostgreSQL - Port 5433
Connect to PostgreSQL:
- Host: localhost
- Port: 5433
- Database: chatdb
- Username: chatuser
- Password: chatpass

## Development

### Running Services Individually

#### ServiceA (FastAPI)
```bash
# Install the package (optional, for development)
pip install -e .

# Or install dependencies directly
pip install -r requirements.txt

# Run the service
python scripts/run_service_a.py
# Or using the package
python -m kafka_flink.producers.service_a
```

#### Flink Processor
```bash
# Install dependencies
pip install -r requirements.txt

# Run the Flink job
python scripts/run_flink_job.py
# Or using the package
python -m kafka_flink.processors.flink_job

# Run the simple processor
python scripts/run_simple_processor.py
# Or using the package
python -m kafka_flink.processors.simple_processor
```

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `ZOOKEEPER_PORT` | `2182` | Zookeeper external port |
| `KAFKA_PORT` | `9093` | Kafka external port |
| `KAFKA_UI_PORT` | `8081` | Kafka UI external port |
| `POSTGRES_PORT` | `5433` | PostgreSQL external port |
| `SERVICE_A_PORT` | `8001` | ServiceA external port |
| `KAFKA_TOPIC` | `chat_messages` | Kafka topic name |
| `KAFKA_GROUP_ID` | `flink-chat-consumer` | Kafka consumer group |
| `POSTGRES_DB` | `chatdb` | PostgreSQL database name |
| `POSTGRES_USER` | `chatuser` | PostgreSQL username |
| `POSTGRES_PASSWORD` | `chatpass` | PostgreSQL password |

## Troubleshooting

### Check Service Logs
```bash
# View all logs
docker-compose logs

# View specific service logs
docker-compose logs kafka-flink-service-a
docker-compose logs kafka-flink-processor
docker-compose logs kafka-flink-kafka
docker-compose logs kafka-flink-postgres
```

### Verify Kafka Topic
```bash
# List topics
docker exec kafka-flink-kafka kafka-topics --list --bootstrap-server localhost:9092

# Check topic details
docker exec kafka-flink-kafka kafka-topics --describe --topic chat_messages --bootstrap-server localhost:9092
```

### Verify PostgreSQL Data
```bash
# Connect to PostgreSQL
docker exec -it kafka-flink-postgres psql -U chatuser -d chatdb

# List tables
\dt

# Query chat messages
SELECT * FROM chat_messages ORDER BY created_at DESC LIMIT 10;
```

### Common Issues

1. **Services not starting**: Check if ports are already in use
2. **Kafka connection issues**: Ensure Zookeeper is running first
3. **PostgreSQL connection issues**: Check if PostgreSQL container is running
4. **Message not appearing in PostgreSQL**: Check Flink processor logs for errors

## Cleanup

```bash
# Stop all services
docker-compose down

# Remove volumes (WARNING: This will delete all data)
docker-compose down -v
```

## Production Considerations

1. **Security**: Add authentication and encryption
2. **Monitoring**: Implement proper logging and metrics
3. **Scaling**: Configure Kafka partitions and HBase regions
4. **Backup**: Implement data backup strategies
5. **Error Handling**: Add retry mechanisms and dead letter queues
