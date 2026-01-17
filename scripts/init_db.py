#!/usr/bin/env python3
"""
Database Initialization Script for dTAO Data Collection System.

This script:
1. Connects to QuestDB
2. Creates all required tables
3. Verifies schema integrity
4. Optionally clears existing data (with --reset flag)

Usage:
    python scripts/init_db.py              # Initialize schema
    python scripts/init_db.py --reset      # Drop and recreate all tables
    python scripts/init_db.py --verify     # Only verify existing schema
"""

import argparse
import asyncio
import sys
from pathlib import Path

# Add project root to path
sys.path.insert(0, str(Path(__file__).parent.parent))

import structlog

from config import config
from src.storage.questdb import QuestDBClient
from src.storage.schemas import TABLE_NAMES, SCHEMA_SQL


# Configure logging
structlog.configure(
    processors=[
        structlog.stdlib.add_log_level,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.dev.ConsoleRenderer(colors=True)
    ],
    wrapper_class=structlog.stdlib.BoundLogger,
    context_class=dict,
    logger_factory=structlog.stdlib.LoggerFactory(),
)

logger = structlog.get_logger(__name__)


async def verify_tables(client: QuestDBClient) -> dict:
    """Verify all tables exist and are accessible."""
    results = {}
    
    async with client._pool.connection() as conn:
        for table_name in TABLE_NAMES:
            try:
                # Try to select from table
                result = await conn.execute(
                    f"SELECT count() FROM {table_name} LIMIT 1"
                )
                row = await result.fetchone()
                count = row[0] if row else 0
                results[table_name] = {"status": "ok", "row_count": count}
            except Exception as e:
                results[table_name] = {"status": "error", "error": str(e)}
    
    return results


async def drop_all_tables(client: QuestDBClient) -> None:
    """Drop all tables (use with caution!)."""
    logger.warning("Dropping all tables...")
    
    async with client._pool.connection() as conn:
        for table_name in TABLE_NAMES:
            try:
                await conn.execute(f"DROP TABLE IF EXISTS {table_name}")
                logger.info(f"Dropped table: {table_name}")
            except Exception as e:
                logger.warning(f"Could not drop {table_name}: {e}")


async def get_table_stats(client: QuestDBClient) -> dict:
    """Get statistics for all tables."""
    stats = {}
    
    async with client._pool.connection() as conn:
        for table_name in TABLE_NAMES:
            try:
                # Get row count
                result = await conn.execute(f"SELECT count() FROM {table_name}")
                row = await result.fetchone()
                count = row[0] if row else 0
                
                # Get date range
                min_ts = max_ts = None
                if count > 0:
                    result = await conn.execute(
                        f"SELECT min(timestamp), max(timestamp) FROM {table_name}"
                    )
                    row = await result.fetchone()
                    if row:
                        min_ts, max_ts = row
                
                stats[table_name] = {
                    "row_count": count,
                    "min_timestamp": str(min_ts) if min_ts else None,
                    "max_timestamp": str(max_ts) if max_ts else None,
                }
            except Exception as e:
                stats[table_name] = {"error": str(e)}
    
    return stats


async def init_database(reset: bool = False, verify_only: bool = False) -> bool:
    """Initialize or verify database schema."""
    client = QuestDBClient()
    
    try:
        logger.info(
            "Connecting to QuestDB",
            host=config.questdb.host,
            port=config.questdb.port,
        )
        await client.connect()
        
        if not await client.health_check():
            logger.error("QuestDB health check failed")
            return False
        
        logger.info("Connected to QuestDB successfully")
        
        if verify_only:
            logger.info("Verifying existing schema...")
            results = await verify_tables(client)
            
            ok_count = sum(1 for r in results.values() if r.get("status") == "ok")
            error_count = len(results) - ok_count
            
            print("\n=== Schema Verification Results ===\n")
            for table_name, result in results.items():
                status = result.get("status", "unknown")
                if status == "ok":
                    print(f"  ✓ {table_name}: {result.get('row_count', 0)} rows")
                else:
                    print(f"  ✗ {table_name}: {result.get('error', 'unknown error')}")
            
            print(f"\nTotal: {ok_count} OK, {error_count} errors")
            return error_count == 0
        
        if reset:
            confirm = input(
                "\n⚠️  WARNING: This will DELETE ALL DATA!\n"
                "Type 'DELETE ALL DATA' to confirm: "
            )
            if confirm != "DELETE ALL DATA":
                logger.info("Reset cancelled")
                return False
            
            await drop_all_tables(client)
        
        # Initialize schema
        logger.info("Creating tables...")
        await client.initialize_schema()
        
        # Verify creation
        results = await verify_tables(client)
        
        ok_count = sum(1 for r in results.values() if r.get("status") == "ok")
        error_count = len(results) - ok_count
        
        print("\n=== Schema Initialization Results ===\n")
        for table_name, result in results.items():
            status = result.get("status", "unknown")
            if status == "ok":
                print(f"  ✓ {table_name}")
            else:
                print(f"  ✗ {table_name}: {result.get('error', 'unknown error')}")
        
        print(f"\nTotal: {ok_count} tables created, {error_count} errors")
        print(f"\nExpected tables: {len(TABLE_NAMES)}")
        
        if error_count > 0:
            logger.error("Schema initialization completed with errors")
            return False
        
        logger.info("Schema initialization complete")
        return True
        
    except Exception as e:
        logger.error("Database initialization failed", error=str(e))
        return False
    
    finally:
        await client.close()


async def show_stats() -> None:
    """Show statistics for all tables."""
    client = QuestDBClient()
    
    try:
        await client.connect()
        stats = await get_table_stats(client)
        
        print("\n=== Table Statistics ===\n")
        
        total_rows = 0
        for table_name, stat in stats.items():
            if "error" in stat:
                print(f"  {table_name}: ERROR - {stat['error']}")
            else:
                count = stat.get("row_count", 0)
                total_rows += count
                
                if count > 0:
                    min_ts = stat.get("min_timestamp", "N/A")
                    max_ts = stat.get("max_timestamp", "N/A")
                    print(f"  {table_name}: {count:,} rows ({min_ts} to {max_ts})")
                else:
                    print(f"  {table_name}: empty")
        
        print(f"\nTotal rows across all tables: {total_rows:,}")
        
    finally:
        await client.close()


def main():
    parser = argparse.ArgumentParser(
        description="Initialize dTAO Data Collection database schema"
    )
    
    parser.add_argument(
        "--reset",
        action="store_true",
        help="Drop and recreate all tables (DESTRUCTIVE!)",
    )
    
    parser.add_argument(
        "--verify",
        action="store_true",
        help="Only verify existing schema",
    )
    
    parser.add_argument(
        "--stats",
        action="store_true",
        help="Show table statistics",
    )
    
    args = parser.parse_args()
    
    if args.stats:
        asyncio.run(show_stats())
        return 0
    
    success = asyncio.run(init_database(
        reset=args.reset,
        verify_only=args.verify,
    ))
    
    return 0 if success else 1


if __name__ == "__main__":
    sys.exit(main())





