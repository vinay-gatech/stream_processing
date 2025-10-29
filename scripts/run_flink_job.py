#!/usr/bin/env python3
"""
Entry script to run Flink job.
"""

import sys
import os

# Add src to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))

from kafka_flink.processors.flink_job import main

if __name__ == "__main__":
    main()

