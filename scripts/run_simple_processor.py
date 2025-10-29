#!/usr/bin/env python3
"""
Entry script to run simple processor.
"""

import sys
import os

# Add src to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))

from kafka_flink.processors.simple_processor import main

if __name__ == "__main__":
    main()

