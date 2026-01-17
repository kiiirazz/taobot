"""
Gap Recovery Handler for dTAO Data Collection System.

Handles collection gaps with explicit degradation:
- Minor gap (< 5 min): Normal operation
- Standard gap (5 min - 6 hours): Clear delta caches, 2 warmup cycles
- Extended gap (> 6 hours): Clear all state, 3-5 warmup cycles

During warmup:
- Events are SUPPRESSED (swap_events, alpha_stake_events, coordination)
- Snapshots are TAGGED with is_warmup=1
- Gap is LOGGED to data_gaps table

Principle: Correctness > Continuity
"""

from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
from typing import List, Optional, Tuple

import structlog

from config import config
from src.models.types import DataGap, GapTier
from src.storage.redis_cache import RedisCache
from src.storage.questdb import QuestDBClient
from src.storage.schemas import TABLE_NAMES


logger = structlog.get_logger(__name__)


@dataclass
class GapInfo:
    """Information about a detected gap."""
    gap_start: datetime
    gap_end: datetime
    duration_seconds: int
    tier: GapTier
    warmup_cycles: int
    recovery_action: str


class GapHandler:
    """
    Handles detection and recovery from collection gaps.
    
    Workflow:
    1. On startup, check last collection time
    2. If gap detected, determine tier and recovery action
    3. Clear appropriate caches based on tier
    4. Set warmup counter
    5. Log gap to database
    
    During operation:
    - Check if still in warmup
    - Decrement warmup counter each cycle
    - Return warmup status for event suppression
    """
    
    def __init__(self, cache: RedisCache, db: QuestDBClient):
        self.config = config.collection
        self._cache = cache
        self._db = db
        self._logger = logger.bind(component="gap_handler")
        self._current_gap: Optional[GapInfo] = None
    
    @property
    def minor_threshold(self) -> int:
        """Seconds threshold for minor gap."""
        return self.config.gap_minor_threshold
    
    @property
    def extended_threshold(self) -> int:
        """Seconds threshold for extended gap."""
        return self.config.gap_extended_threshold
    
    def classify_gap(self, duration_seconds: int) -> Tuple[GapTier, int, str]:
        """
        Classify gap severity and determine recovery action.
        
        Args:
            duration_seconds: Gap duration in seconds
        
        Returns:
            Tuple of (tier, warmup_cycles, recovery_action)
        """
        if duration_seconds < self.minor_threshold:
            return (GapTier.MINOR, 0, "normal_operation")
        
        if duration_seconds < self.extended_threshold:
            return (
                GapTier.STANDARD,
                self.config.warmup_cycles_standard,
                "clear_delta_caches"
            )
        
        return (
            GapTier.EXTENDED,
            self.config.warmup_cycles_extended,
            "clear_all_state"
        )
    
    async def check_and_handle_gap(self) -> Optional[GapInfo]:
        """
        Check for collection gap and initiate recovery if needed.
        
        Should be called on startup before collection begins.
        
        Returns:
            GapInfo if gap detected, None otherwise
        """
        now = datetime.now(timezone.utc)
        
        # Try cache first
        last_time = await self._cache.get_last_collection_time()
        
        # Fall back to database if cache is empty
        if last_time is None:
            self._logger.info("No cached last collection time, checking database")
            last_time = await self._db.get_last_collection_time()
        
        if last_time is None:
            self._logger.info("No previous collection found, starting fresh")
            # First run - no gap, but do one warmup cycle for safety
            await self._cache.set_warmup_remaining(1)
            return None
        
        # Ensure timezone aware
        if last_time.tzinfo is None:
            last_time = last_time.replace(tzinfo=timezone.utc)
        
        # Calculate gap duration
        gap_duration = int((now - last_time).total_seconds())
        
        self._logger.info(
            "Checking collection gap",
            last_collection=last_time.isoformat(),
            gap_seconds=gap_duration,
        )
        
        # Classify the gap
        tier, warmup_cycles, recovery_action = self.classify_gap(gap_duration)
        
        if tier == GapTier.MINOR:
            self._logger.info("Minor gap, normal operation")
            return None
        
        # Create gap info
        gap_info = GapInfo(
            gap_start=last_time,
            gap_end=now,
            duration_seconds=gap_duration,
            tier=tier,
            warmup_cycles=warmup_cycles,
            recovery_action=recovery_action,
        )
        self._current_gap = gap_info
        
        self._logger.warning(
            "Collection gap detected",
            tier=tier.name,
            duration_seconds=gap_duration,
            duration_hours=round(gap_duration / 3600, 2),
            warmup_cycles=warmup_cycles,
            recovery_action=recovery_action,
        )
        
        # Execute recovery action
        await self._execute_recovery(gap_info)
        
        # Set warmup counter
        await self._cache.set_warmup_remaining(warmup_cycles)
        
        # Log gap to database
        await self._log_gap(gap_info)
        
        return gap_info
    
    async def _execute_recovery(self, gap_info: GapInfo) -> None:
        """Execute recovery action based on gap tier."""
        if gap_info.recovery_action == "clear_delta_caches":
            cleared = await self._cache.clear_delta_caches()
            self._logger.info("Delta caches cleared", **cleared)
        
        elif gap_info.recovery_action == "clear_all_state":
            cleared = await self._cache.clear_all_caches()
            self._logger.info("All caches cleared", **cleared)
    
    async def _log_gap(self, gap_info: GapInfo) -> None:
        """Log gap to database for audit trail."""
        # Determine affected tables based on tier
        if gap_info.tier == GapTier.STANDARD:
            affected_tables = [
                "swap_events",
                "alpha_stake_events",
                "whale_coordination_events",
            ]
        else:  # EXTENDED
            affected_tables = TABLE_NAMES  # All tables affected
        
        data_gap = DataGap(
            timestamp=datetime.now(timezone.utc),
            gap_start=gap_info.gap_start,
            gap_end=gap_info.gap_end,
            gap_duration_seconds=gap_info.duration_seconds,
            gap_tier=gap_info.tier,
            warmup_cycles_required=gap_info.warmup_cycles,
            affected_tables=affected_tables,
            recovery_action=gap_info.recovery_action,
        )
        
        try:
            await self._db.insert_data_gap(data_gap)
            self._logger.info("Gap logged to database")
        except Exception as e:
            self._logger.error("Failed to log gap to database", error=str(e))
    
    async def is_warming_up(self) -> bool:
        """Check if currently in warmup period."""
        return await self._cache.is_warming_up()
    
    async def get_warmup_remaining(self) -> int:
        """Get remaining warmup cycles."""
        return await self._cache.get_warmup_remaining()
    
    async def complete_cycle(self) -> Tuple[bool, int]:
        """
        Complete a collection cycle.
        
        Returns:
            Tuple of (was_warmup, remaining_cycles)
        """
        was_warmup = await self.is_warming_up()
        remaining = 0
        
        if was_warmup:
            remaining = await self._cache.decrement_warmup()
            
            if remaining == 0:
                self._logger.info("Warmup complete, normal operation resumed")
                self._current_gap = None
            else:
                self._logger.debug("Warmup cycle complete", remaining=remaining)
        
        # Update last collection time
        await self._cache.set_last_collection_time(datetime.now(timezone.utc))
        
        return was_warmup, remaining
    
    async def force_warmup(self, cycles: int = 2) -> None:
        """
        Force a warmup period (e.g., after manual intervention).
        
        Args:
            cycles: Number of warmup cycles to enforce
        """
        self._logger.info("Forcing warmup period", cycles=cycles)
        await self._cache.set_warmup_remaining(cycles)
    
    def get_current_gap(self) -> Optional[GapInfo]:
        """Get current gap info if in recovery."""
        return self._current_gap
    
    async def get_status(self) -> dict:
        """Get current gap handler status."""
        is_warmup = await self.is_warming_up()
        remaining = await self.get_warmup_remaining()
        
        status = {
            "is_warming_up": is_warmup,
            "warmup_remaining": remaining,
            "current_gap": None,
        }
        
        if self._current_gap:
            status["current_gap"] = {
                "tier": self._current_gap.tier.name,
                "duration_seconds": self._current_gap.duration_seconds,
                "recovery_action": self._current_gap.recovery_action,
            }
        
        return status





