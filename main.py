#!/usr/bin/env python3
"""
dTAO Data Collection System - Main Entry Point

A production-grade data collection system for Bittensor dTAO protocol,
designed for trading signal generation and backtesting.

Usage:
    python main.py              # Run collector
    python main.py --init-db    # Initialize database only
    python main.py --status     # Check system status

Environment Variables:
    BITTENSOR_NETWORK       Bittensor network (default: finney)
    QUESTDB_HOST           QuestDB host (default: localhost)
    QUESTDB_PORT           QuestDB port (default: 8812)
    REDIS_URL              Redis URL (default: redis://localhost:6379/0)
    MONITORED_SUBNETS      Comma-separated subnet IDs
    COLLECTION_INTERVAL    Collection interval in seconds (default: 60)

See config.py for all configuration options.
"""

import argparse
import asyncio
import logging
import signal
import sys
from datetime import datetime, timezone

import structlog


# Configure standard logging first
logging.basicConfig(
    format="%(message)s",
    stream=sys.stdout,
    level=logging.INFO,
)

# Configure structured logging
structlog.configure(
    processors=[
        structlog.stdlib.filter_by_level,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.stdlib.PositionalArgumentsFormatter(),
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.UnicodeDecoder(),
        structlog.dev.ConsoleRenderer(colors=True)
    ],
    wrapper_class=structlog.stdlib.BoundLogger,
    context_class=dict,
    logger_factory=structlog.stdlib.LoggerFactory(),
    cache_logger_on_first_use=True,
)

logger = structlog.get_logger(__name__)


async def init_database_only():
    """Initialize database schema without running collector."""
    from src.storage.questdb import QuestDBClient
    
    logger.info("Initializing database schema")
    
    client = QuestDBClient()
    try:
        await client.connect()
        await client.initialize_schema()
        
        # Verify tables
        if await client.health_check():
            logger.info("Database initialized successfully")
        else:
            logger.error("Database health check failed")
            return False
            
    finally:
        await client.close()
    
    return True


async def check_status():
    """Check system status (connections, cache, etc.)."""
    from src.storage.questdb import QuestDBClient
    from src.storage.redis_cache import RedisCache
    
    status = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "questdb": "unknown",
        "redis": "unknown",
    }
    
    # Check QuestDB
    try:
        db = QuestDBClient()
        await db.connect()
        if await db.health_check():
            status["questdb"] = "connected"
            
            # Get last collection time
            last_time = await db.get_last_collection_time()
            if last_time:
                status["last_collection"] = last_time.isoformat()
        else:
            status["questdb"] = "unhealthy"
        await db.close()
    except Exception as e:
        status["questdb"] = f"error: {str(e)}"
    
    # Check Redis
    try:
        cache = RedisCache()
        await cache.connect()
        if await cache.health_check():
            status["redis"] = "connected"
            cache_stats = await cache.get_cache_stats()
            status["cache_stats"] = cache_stats
        else:
            status["redis"] = "unhealthy"
        await cache.close()
    except Exception as e:
        status["redis"] = f"error: {str(e)}"
    
    # Print status
    print("\n=== dTAO Data Collection System Status ===\n")
    for key, value in status.items():
        if isinstance(value, dict):
            print(f"{key}:")
            for k, v in value.items():
                print(f"  {k}: {v}")
        else:
            print(f"{key}: {value}")
    print()
    
    return status


async def run_collector():
    """Run the main data collection loop."""
    from src.collector.core import DataCollector
    
    collector = DataCollector()
    
    # Signal handlers for graceful shutdown
    shutdown_event = asyncio.Event()
    
    def handle_signal(sig):
        logger.info(f"Received signal {sig.name}, initiating shutdown...")
        shutdown_event.set()
    
    # Register signal handlers
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, lambda s=sig: handle_signal(s))
    
    try:
        # Initialize
        logger.info("Starting dTAO Data Collection System")
        await collector.initialize()
        
        # Run collection in background
        collection_task = asyncio.create_task(collector.run())
        
        # Wait for shutdown signal
        await shutdown_event.wait()
        
        # Cancel collection task
        collection_task.cancel()
        try:
            await collection_task
        except asyncio.CancelledError:
            pass
        
    except Exception as e:
        logger.error("Fatal error", error=str(e), exc_info=True)
        raise
    
    finally:
        # Graceful shutdown
        await collector.shutdown()
        logger.info("Shutdown complete")


def parse_args():
    """Parse command line arguments."""
    parser = argparse.ArgumentParser(
        description="dTAO Data Collection System",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    
    parser.add_argument(
        "--init-db",
        action="store_true",
        help="Initialize database schema only (don't run collector)",
    )
    
    parser.add_argument(
        "--status",
        action="store_true",
        help="Check system status and exit",
    )
    
    parser.add_argument(
        "--version",
        action="version",
        version="dTAO Data Collection System v1.0.0",
    )
    
    return parser.parse_args()


def main():
    """Main entry point."""
    args = parse_args()
    
    if args.status:
        asyncio.run(check_status())
        return 0
    
    if args.init_db:
        success = asyncio.run(init_database_only())
        return 0 if success else 1
    
    # Run collector
    try:
        asyncio.run(run_collector())
        return 0
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
        return 130
    except Exception as e:
        logger.error("Fatal error", error=str(e))
        return 1


if __name__ == "__main__":
    sys.exit(main())

