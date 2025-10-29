"""
Logging utilities.
"""

import logging
from typing import Optional


def setup_logging(level: int = logging.INFO, logger_name: Optional[str] = None):
    """
    Configure logging for the application.
    
    Args:
        level: Logging level (default: INFO)
        logger_name: Optional logger name
    """
    logging.basicConfig(
        level=level,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    return get_logger(logger_name)


def get_logger(name: Optional[str] = None):
    """
    Get a logger instance.
    
    Args:
        name: Logger name (default: root logger)
        
    Returns:
        Logger instance
    """
    return logging.getLogger(name)

