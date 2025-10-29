"""
Setup script for kafka-flink package.
"""

from setuptools import setup, find_packages

with open("README.md", "r", encoding="utf-8") as fh:
    long_description = fh.read()

with open("requirements.txt", "r", encoding="utf-8") as fh:
    requirements = [line.strip() for line in fh if line.strip() and not line.startswith("#")]

setup(
    name="kafka-flink",
    version="1.0.0",
    author="Your Name",
    author_email="your.email@example.com",
    description="Stream processing pipeline using Apache Kafka and Apache Flink",
    long_description=long_description,
    long_description_content_type="text/markdown",
    url="https://github.com/yourusername/kafka-flink",
    packages=find_packages(where="src"),
    package_dir={"": "src"},
    classifiers=[
        "Development Status :: 4 - Beta",
        "Intended Audience :: Developers",
        "Topic :: Software Development :: Libraries :: Python Modules",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.11",
        "License :: OSI Approved :: MIT License",
    ],
    python_requires=">=3.11",
    install_requires=requirements,
    entry_points={
        "console_scripts": [
            "kafka-flink-service-a=kafka_flink.producers.service_a:app",
            "kafka-flink-processor=kafka_flink.processors.simple_processor:main",
            "kafka-flink-job=kafka_flink.processors.flink_job:main",
        ],
    },
)

