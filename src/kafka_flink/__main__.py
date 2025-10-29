"""
Entry point for running the service components.
"""

import sys
import argparse


def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(
        description="Kafka-Flink Stream Processing Pipeline"
    )
    parser.add_argument(
        "component",
        choices=["service-a", "flink-job", "flink-multiple-sinks", "simple-processor"],
        help="Component to run"
    )
    
    args = parser.parse_args()
    
    if args.component == "service-a":
        from kafka_flink.producers.service_a import app
        import uvicorn
        uvicorn.run(app, host="0.0.0.0", port=8000)
    elif args.component == "flink-job":
        from kafka_flink.processors.flink_job import main
        main()
    elif args.component == "flink-multiple-sinks":
        from kafka_flink.processors.flink_multiple_sinks import main
        main()
    elif args.component == "simple-processor":
        from kafka_flink.processors.simple_processor import main
        main()
    else:
        parser.print_help()
        sys.exit(1)


if __name__ == "__main__":
    main()

