#!/usr/bin/env python3
"""
Simple collector runner for background/daemon operation.
Run with: caffeinate -i python run_collector.py &
Monitor with: tail -f collector.log
"""

import asyncio
import sys
import os
import logging
from datetime import datetime

import structlog

# Get absolute path for log file
LOG_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "collector.log")

# Open log file for direct writing (line buffered)
log_file_handle = open(LOG_FILE, 'a', buffering=1)

def write_to_log(msg):
    """Write message to log file."""
    log_file_handle.write(msg + "\n")
    log_file_handle.flush()

# Custom structlog processor that writes to file
def file_logger_processor(logger, method_name, event_dict):
    """Write structured logs to file in clean format."""
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    level = method_name.upper()
    component = event_dict.get('component', logger if isinstance(logger, str) else 'unknown')
    event = event_dict.get('event', '')
    
    # Build extras (skip standard fields)
    skip_keys = {'component', 'event', 'logger', 'level', 'timestamp', '_logger', '_context'}
    extras = {k: v for k, v in event_dict.items() if k not in skip_keys}
    extras_str = ' '.join(f"{k}={v}" for k, v in extras.items())
    
    # Format log line
    line = f"{timestamp} [{level:8}] {component}: {event}"
    if extras_str:
        line += f"  {extras_str}"
    
    write_to_log(line)
    return event_dict

# Configure structlog - ensure WARNING and above are logged
structlog.configure(
    processors=[
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.stdlib.PositionalArgumentsFormatter(),
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.UnicodeDecoder(),
        file_logger_processor,  # Write clean logs to file
        structlog.dev.ConsoleRenderer(colors=True)  # Pretty console output
    ],
    wrapper_class=structlog.stdlib.BoundLogger,
    context_class=dict,
    logger_factory=structlog.stdlib.LoggerFactory(),
    cache_logger_on_first_use=True,
)

# Configure standard logging to also write to file
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)-8s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[logging.StreamHandler(sys.stdout)]
)

# Reduce noise
logging.getLogger("websockets").setLevel(logging.WARNING)
logging.getLogger("bittensor").setLevel(logging.WARNING)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
logging.getLogger("asyncio").setLevel(logging.WARNING)

logger = structlog.get_logger("runner")


async def main():
    from src.collector.core import DataCollector
    
    collector = DataCollector()
    
    try:
        logger.info("=" * 50, component="runner")
        logger.info("dTAO Data Collection System Starting", component="runner")
        logger.info("=" * 50, component="runner")
        
        logger.info("Initializing collector...", component="runner")
        await collector.initialize()
        logger.info("Collector initialized!", component="runner")
        
        logger.info("Starting collection loop (Ctrl+C to stop)", component="runner")
        await collector.run()
        
    except KeyboardInterrupt:
        logger.info("Interrupted by user", component="runner")
    except Exception as e:
        logger.error(f"Fatal error: {e}", component="runner", exc_info=True)
        raise
    finally:
        logger.info("Shutting down...", component="runner")
        await collector.shutdown()
        logger.info("Shutdown complete", component="runner")
        log_file_handle.close()


if __name__ == "__main__":
    print(f"\n{'='*50}")
    print(f"dTAO Data Collector")
    print(f"Started: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"Log: {LOG_FILE}")
    print(f"{'='*50}\n")
    
    write_to_log(f"\n{'='*50}")
    write_to_log(f"COLLECTOR STARTED - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    write_to_log(f"{'='*50}")
    
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nGoodbye!")
