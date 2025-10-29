#!/bin/bash

# Script to switch between different Flink job configurations

case "$1" in
    "single")
        echo "Switching to single sink Flink job..."
        docker exec kafka-real-flink bash -c "cd /opt/flink && python3 usrlib/flink_job.py"
        ;;
    "multiple")
        echo "Switching to multiple sinks Flink job..."
        docker exec kafka-real-flink bash -c "cd /opt/flink && python3 usrlib/flink_job_multiple_sinks.py"
        ;;
    "stop")
        echo "Stopping Flink job..."
        docker exec kafka-real-flink pkill -f "python3 usrlib/"
        ;;
    *)
        echo "Usage: $0 {single|multiple|stop}"
        echo "  single   - Run Flink job with single sink (console output only)"
        echo "  multiple - Run Flink job with multiple sinks (console, log, file, kafka)"
        echo "  stop     - Stop current Flink job"
        exit 1
        ;;
esac

