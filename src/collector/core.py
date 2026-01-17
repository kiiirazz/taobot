"""
Core Data Collector for dTAO Data Collection System.

ROBUST ARCHITECTURE (v2.0):
- Parallel subnet collection with per-subnet isolation
- Phase separation: COLLECT → VALIDATE → WRITE
- Per-subnet timeouts prevent cascade failures
- Circuit breaker for executor exhaustion
- Comprehensive cycle result tracking
- Heartbeat signaling for external supervision

Collection Cycle (60 seconds):
1. COLLECT PHASE: Parallel fetch of all subnet metagraphs
2. PROCESS PHASE: Event detection and data transformation
3. WRITE PHASE: Atomic batch writes to QuestDB
4. Extended collection on schedule (delegates, whale positions, metadata)
"""

import asyncio
import random
import time
import os
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Optional, Tuple, Any
import statistics

import structlog

from config import config
from src.models.types import (
    OfficialTaoflowEMA,
    PoolState,
    SubnetMetrics,
    ValidatorWeight,
    RewardTiming,
    NetworkState,
    TaoFlowEMA,
    DelegateSnapshot,
    DelegateSubnetStake,
    SubnetPerformanceMetrics,
    DividendDistribution,
    CachedPoolState,
    CachedValidatorStake,
    CachedSubnetMetrics,
    CachedVelocity,
    PriceHistoryEntry,
    FlowEMAState,
    ValidatorTier,
    SubnetCollectionResult,
    CycleResult,
)
from src.collector.sdk_client import (
    BittensorClient, 
    MetagraphData, 
    CallResult,
    ExecutorExhaustedError,
    RecoveryTriggeredError,
)
from src.collector.external import CoinGeckoClient
from src.storage.questdb import QuestDBClient
from src.storage.redis_cache import RedisCache
from src.detection.tiers import ValidatorTierClassifier
from src.detection.events import EventDetector
from src.detection.whale import WhaleCoordinationDetector
from src.recovery.gap_handler import GapHandler


logger = structlog.get_logger(__name__)

# Heartbeat file for external supervision
HEARTBEAT_FILE = "/tmp/tao_collector_heartbeat"


class DataCollector:
    """
    Main data collection orchestrator with robust parallel architecture.
    
    Key Features:
    - Parallel subnet collection with per-subnet timeout isolation
    - Phase-separated execution: collect → validate → write
    - Circuit breaker integration with SDK client
    - Comprehensive cycle result tracking
    - Heartbeat signaling for external watchdog
    """
    
    # Cycle configuration
    CYCLE_DEADLINE_SECONDS = 55.0  # Must complete before next 60s cycle
    SUBNET_TIMEOUT_SECONDS = 30.0  # Per-subnet metagraph fetch timeout
    
    def __init__(self):
        self.config = config.collection
        self._logger = logger.bind(component="collector")
        
        # Clients
        self._bt_client: Optional[BittensorClient] = None
        self._cg_client: Optional[CoinGeckoClient] = None
        self._db: Optional[QuestDBClient] = None
        self._cache: Optional[RedisCache] = None
        
        # Detection
        self._tier_classifier = ValidatorTierClassifier()
        self._event_detector: Optional[EventDetector] = None
        self._whale_detector = WhaleCoordinationDetector()
        
        # Recovery
        self._gap_handler: Optional[GapHandler] = None
        
        # State
        self._running = False
        self._cycle_count = 0
        self._last_delegate_fetch: Optional[datetime] = None
        self._last_whale_position_fetch: Optional[datetime] = None
        self._last_metadata_fetch: Optional[datetime] = None
        self._last_price_fetch: Optional[datetime] = None
        
        # Subnet ordering for fairness (rotates each cycle)
        self._subnet_order: List[int] = list(self.config.subnets)
        
        # Metrics for observability
        self._recent_cycle_results: List[CycleResult] = []
        self._max_recent_cycles = 100
    
    async def initialize(self) -> None:
        """Initialize all components."""
        self._logger.info("Initializing robust data collector v2.0")
        
        # Initialize clients
        self._bt_client = BittensorClient()
        self._cg_client = CoinGeckoClient()
        self._db = QuestDBClient()
        self._cache = RedisCache()
        
        # Connect all
        await asyncio.gather(
            self._bt_client.connect(),
            self._cg_client.connect(),
            self._db.connect(),
            self._cache.connect(),
        )
        
        # Initialize schema
        await self._db.initialize_schema()
        
        # Initialize detection
        self._event_detector = EventDetector(self._tier_classifier)
        
        # Initialize gap handler
        self._gap_handler = GapHandler(self._cache, self._db)
        
        # Check for gaps
        gap_info = await self._gap_handler.check_and_handle_gap()
        if gap_info:
            self._logger.warning(
                "Recovering from gap",
                tier=gap_info.tier.name,
                warmup_cycles=gap_info.warmup_cycles,
            )
        
        # Initial heartbeat
        self._write_heartbeat("initialized", 0, 0, 0)
        
        self._logger.info("Robust data collector v2.0 initialized")
    
    async def shutdown(self) -> None:
        """Graceful shutdown."""
        self._logger.info("Shutting down data collector")
        self._running = False
        
        # Final heartbeat
        self._write_heartbeat("shutdown", self._cycle_count, 0, 0)
        
        # Close all connections
        if self._bt_client:
            await self._bt_client.close()
        if self._cg_client:
            await self._cg_client.close()
        if self._db:
            await self._db.close()
        if self._cache:
            await self._cache.close()
        
        self._logger.info("Data collector shutdown complete")
    
    def _write_heartbeat(
        self, 
        phase: str, 
        cycle: int, 
        subnets_collected: int,
        subnets_failed: int,
    ) -> None:
        """Write heartbeat file for external watchdog."""
        try:
            now = datetime.now(timezone.utc)
            content = (
                f"timestamp={now.isoformat()}\n"
                f"phase={phase}\n"
                f"cycle={cycle}\n"
                f"subnets_collected={subnets_collected}\n"
                f"subnets_failed={subnets_failed}\n"
                f"pid={os.getpid()}\n"
            )
            with open(HEARTBEAT_FILE, 'w') as f:
                f.write(content)
        except Exception as e:
            self._logger.warning("Failed to write heartbeat", error=str(e))
    
    def _rotate_subnet_order(self) -> None:
        """Rotate subnet order to ensure fairness."""
        if len(self._subnet_order) > 1:
            # Rotate by 1 position
            self._subnet_order = self._subnet_order[1:] + self._subnet_order[:1]
            # Add small shuffle within each "generation" to prevent patterns
            if self._cycle_count % 10 == 0:
                random.shuffle(self._subnet_order)
    
    async def run(self) -> None:
        """Main collection loop with robust error handling and self-healing."""
        self._running = True
        self._logger.info(
            "Starting self-healing collection loop",
            interval=self.config.core_interval,
            subnets=self.config.subnets,
            cycle_deadline=self.CYCLE_DEADLINE_SECONDS,
            subnet_timeout=self.SUBNET_TIMEOUT_SECONDS,
        )
        
        # Track consecutive cycle failures for catastrophic recovery
        consecutive_cycle_failures = 0
        MAX_CONSECUTIVE_FAILURES = 10
        
        while self._running:
            cycle_start = datetime.now(timezone.utc)
            cycle_start_mono = time.monotonic()
            
            try:
                # Check if client has requested shutdown (only after failed recoveries)
                if self._bt_client.should_shutdown:
                    self._logger.critical(
                        "CLIENT SHUTDOWN REQUESTED - recovery failed repeatedly",
                        cycle=self._cycle_count,
                        recovery_count=self._bt_client.get_metrics().get("recovery_count", 0),
                    )
                    self._write_heartbeat("shutdown_requested", self._cycle_count, 0, 0)
                    # Exit process - supervisor will restart
                    self._running = False
                    break
                
                # Log health status periodically
                if self._cycle_count % 60 == 0:  # Every ~60 minutes
                    metrics = self._bt_client.get_metrics()
                    self._logger.info(
                        "Client health check",
                        cycle=self._cycle_count,
                        is_healthy=self._bt_client.is_healthy,
                        recovery_count=metrics.get("recovery_count", 0),
                        executor_generation=metrics.get("executor_generation", 0),
                        hung_threads=metrics.get("hung_threads", 0),
                    )
                
                # Run collection cycle
                cycle_result = await self._run_collection_cycle(cycle_start)
                
                # Store cycle result
                self._record_cycle_result(cycle_result)
                
                # Write to DB
                await self._db.insert_cycle_result(cycle_result)
                
                # Reset failure counter on successful cycle
                if cycle_result.phase in ("complete", "partial"):
                    consecutive_cycle_failures = 0
                else:
                    consecutive_cycle_failures += 1
                
                self._cycle_count += 1
                
                # Rotate subnet order for next cycle
                self._rotate_subnet_order()
                
            except ExecutorExhaustedError as e:
                # This only happens if recovery fails repeatedly
                self._logger.critical(
                    "Executor exhausted after failed recoveries - shutdown required",
                    error=str(e),
                    cycle=self._cycle_count,
                )
                self._write_heartbeat("executor_exhausted", self._cycle_count, 0, 0)
                self._running = False
                break
                
            except Exception as e:
                consecutive_cycle_failures += 1
                self._logger.error(
                    "Collection cycle failed",
                    cycle=self._cycle_count,
                    error=str(e),
                    consecutive_failures=consecutive_cycle_failures,
                    exc_info=True,
                )
                self._write_heartbeat("error", self._cycle_count, 0, 0)
                
                # Catastrophic failure - too many consecutive errors
                if consecutive_cycle_failures >= MAX_CONSECUTIVE_FAILURES:
                    self._logger.critical(
                        "Too many consecutive cycle failures - attempting full recovery",
                        consecutive_failures=consecutive_cycle_failures,
                    )
                    # Force a recovery attempt
                    try:
                        recovered = await self._bt_client._recover("catastrophic_cycle_failures")
                        if recovered:
                            consecutive_cycle_failures = 0
                            self._logger.info("Recovered from catastrophic failures")
                        else:
                            self._logger.critical("Catastrophic recovery failed - shutdown")
                            self._running = False
                            break
                    except Exception as recovery_error:
                        self._logger.critical(
                            "Catastrophic recovery exception - shutdown",
                            error=str(recovery_error),
                        )
                        self._running = False
                        break
            
            # Calculate sleep time
            elapsed = time.monotonic() - cycle_start_mono
            sleep_time = max(0, self.config.core_interval - elapsed)
            
            if sleep_time > 0:
                await asyncio.sleep(sleep_time)
            else:
                self._logger.warning(
                    "Cycle took longer than interval",
                    elapsed=elapsed,
                    interval=self.config.core_interval,
                )
    
    async def _run_collection_cycle(self, cycle_start: datetime) -> CycleResult:
        """
        Execute a single collection cycle with phase separation.
        
        Phases:
        1. COLLECT: Parallel fetch of all data (with per-subnet isolation)
        2. VALIDATE: Check data consistency
        3. WRITE: Atomic batch insert
        """
        now = cycle_start
        hour_utc = now.hour
        day_of_week = now.weekday()
        collect_start = time.monotonic()
        
        # Write heartbeat: starting
        self._write_heartbeat("collecting", self._cycle_count, 0, 0)
        
        # Check warmup status
        is_warmup = await self._gap_handler.is_warming_up()
        
        self._logger.debug(
            "Starting collection cycle",
            cycle=self._cycle_count,
            is_warmup=is_warmup,
            subnet_order=self._subnet_order[:5],  # First 5 for logging
        )
        
        # ====================================================================
        # PHASE 1: SEQUENTIAL COLLECTION (SDK websocket is NOT thread-safe)
        # ====================================================================
        # NOTE: Bittensor SDK uses a single websocket that cannot handle 
        # concurrent calls. We use sequential collection with per-call timeouts.
        
        # Get current block (with timeout)
        block_result, block_call = await self._bt_client.safe_get_current_block()
        if block_result is None:
            self._logger.error("Failed to get current block")
            return CycleResult(
                timestamp=now,
                cycle_number=self._cycle_count,
                block_number=0,
                total_subnets=len(self._subnet_order),
                successful_subnets=0,
                failed_subnets=len(self._subnet_order),
                cycle_duration_ms=0,
                collection_duration_ms=0,
                write_duration_ms=0,
                failed_subnet_list=self._subnet_order.copy(),
                error_summary="block_fetch_failed",
                phase="failed",
            )
        
        block_number = block_result
        
        # Collect network-wide data first
        network_result = await self._collect_network_wide_data(
            block_number, now, hour_utc, day_of_week
        )
        
        # Sequential subnet collection (with per-subnet timeout protection)
        subnet_results: List[SubnetCollectionResult] = []
        
        for netuid in self._subnet_order:
            result = await self._collect_subnet_isolated(
                netuid=netuid,
                block_number=block_number,
                timestamp=now,
                is_warmup=is_warmup,
                hour_utc=hour_utc,
                day_of_week=day_of_week,
            )
            subnet_results.append(result)
        
        collect_duration = (time.monotonic() - collect_start) * 1000
        
        # Categorize results
        successful = [r for r in subnet_results if r.success]
        failed = [r for r in subnet_results if not r.success]
        
        # Update heartbeat: writing
        self._write_heartbeat(
            "writing", 
            self._cycle_count, 
            len(successful), 
            len(failed),
        )
        
        # ====================================================================
        # PHASE 2: BATCH WRITE (atomic per table)
        # ====================================================================
        
        write_start = time.monotonic()
        
        try:
            # Write network data if successful
            if isinstance(network_result, dict) and network_result.get("success"):
                pass  # Already written in network task
            
            # Batch write pool states
            pool_states = [r.pool_state for r in successful if r.pool_state]
            if pool_states:
                await self._db.insert_pool_state_batch(pool_states)
            
            # Batch write subnet metrics
            subnet_metrics = [r.subnet_metrics for r in successful if r.subnet_metrics]
            if subnet_metrics:
                await self._db.insert_subnet_metrics_batch(subnet_metrics)
            
            # Collect and write alpha stake events
            all_alpha_events = []
            for r in successful:
                all_alpha_events.extend(r.alpha_stake_events)
            
            if all_alpha_events and not is_warmup:
                await self._db.insert_alpha_stake_event_batch(all_alpha_events)
                
                # Process whale coordination
                coord_events = self._whale_detector.process_stake_events(all_alpha_events)
                for event in coord_events:
                    await self._db.insert_whale_coordination_event(event)
            
            # Network state
            if pool_states and isinstance(network_result, dict):
                subnet_prices = network_result.get("subnet_prices", {})
                if subnet_prices:
                    await self._store_network_state(
                        pool_states=pool_states,
                        subnet_prices=subnet_prices,
                        block_number=block_number,
                        timestamp=now,
                        hour_utc=hour_utc,
                        day_of_week=day_of_week,
                    )
            
        except Exception as e:
            self._logger.error("Write phase failed", error=str(e), exc_info=True)
        
        write_duration = (time.monotonic() - write_start) * 1000
        
        # ====================================================================
        # PHASE 3: EXTENDED COLLECTION (lower priority)
        # ====================================================================
        
        try:
            # Delegates (every 15 min)
            if self._should_fetch_delegates(now):
                await self._collect_delegates(block_number, now)
                self._last_delegate_fetch = now
            
            # TAO/USD price (every 60 seconds)
            if self._should_fetch_price(now):
                await self._collect_tao_price()
                self._last_price_fetch = now
        except Exception as e:
            self._logger.warning("Extended collection failed", error=str(e))
        
        # ====================================================================
        # COMPLETE CYCLE
        # ====================================================================
        
        was_warmup, remaining = await self._gap_handler.complete_cycle()
        
        # Determine phase
        if len(failed) == 0:
            phase = "complete"
        elif len(successful) > 0:
            phase = "partial"
        else:
            phase = "failed"
        
        cycle_duration = (time.monotonic() - collect_start) * 1000
        
        # Build error summary
        error_types = {}
        for r in failed:
            error_key = r.error[:50] if r.error else "unknown"
            error_types[error_key] = error_types.get(error_key, 0) + 1
        error_summary = "; ".join(f"{k}:{v}" for k, v in error_types.items())
        
        self._logger.info(
            "Collection cycle complete",
            cycle=self._cycle_count,
            block=block_number,
            successful=len(successful),
            failed=len(failed),
            collect_ms=f"{collect_duration:.1f}",
            write_ms=f"{write_duration:.1f}",
            total_ms=f"{cycle_duration:.1f}",
            phase=phase,
            warmup_remaining=remaining,
        )
        
        # Final heartbeat
        self._write_heartbeat(
            "complete" if phase == "complete" else "partial",
            self._cycle_count,
            len(successful),
            len(failed),
        )
        
        return CycleResult(
            timestamp=now,
            cycle_number=self._cycle_count,
            block_number=block_number,
            total_subnets=len(self._subnet_order),
            successful_subnets=len(successful),
            failed_subnets=len(failed),
            cycle_duration_ms=cycle_duration,
            collection_duration_ms=collect_duration,
            write_duration_ms=write_duration,
            failed_subnet_list=[r.netuid for r in failed],
            error_summary=error_summary[:200],  # Truncate
            phase=phase,
        )
    
    async def _collect_network_wide_data(
        self,
        block_number: int,
        timestamp: datetime,
        hour_utc: int,
        day_of_week: int,
    ) -> Dict[str, Any]:
        """
        Collect network-wide data (Taoflow EMA, root metagraph, prices).
        
        Returns dict with success flag and collected data.
        """
        result = {"success": False, "subnet_prices": {}}
        
        try:
            # 1. Official Taoflow EMA
            await self._collect_taoflow_ema(block_number, timestamp, hour_utc, day_of_week)
            
            # 2. Root metagraph
            await self._collect_root_metagraph(block_number, timestamp, hour_utc, day_of_week)
            
            # 3. Subnet prices
            prices, _ = await self._bt_client.safe_get_subnet_prices()
            if prices:
                result["subnet_prices"] = prices
            
            result["success"] = True
            
        except Exception as e:
            self._logger.error("Network-wide collection failed", error=str(e))
        
        return result
    
    async def _collect_subnet_isolated(
        self,
        netuid: int,
        block_number: int,
        timestamp: datetime,
        is_warmup: bool,
        hour_utc: int,
        day_of_week: int,
    ) -> SubnetCollectionResult:
        """
        Collect data for a single subnet with full isolation.
        
        This method wraps all subnet collection in try/except to ensure
        one subnet's failure cannot affect others.
        
        Returns SubnetCollectionResult with success/failure info.
        """
        start_time = time.monotonic()
        
        try:
            # Fetch metagraph with timeout (handled by SDK client)
            metagraph, call_result = await self._bt_client.safe_get_metagraph_info(netuid)
            
            if metagraph is None:
                return SubnetCollectionResult(
                    netuid=netuid,
                    success=False,
                    timestamp=timestamp,
                    duration_ms=(time.monotonic() - start_time) * 1000,
                    error=call_result.error if call_result else "No metagraph data",
                    timed_out=call_result.timed_out if call_result else False,
                )
            
            # Process subnet data
            result = await self._process_subnet_data(
                netuid=netuid,
                metagraph=metagraph,
                block_number=block_number,
                timestamp=timestamp,
                is_warmup=is_warmup,
                hour_utc=hour_utc,
                day_of_week=day_of_week,
            )
            
            if result is None:
                return SubnetCollectionResult(
                    netuid=netuid,
                    success=False,
                    timestamp=timestamp,
                    duration_ms=(time.monotonic() - start_time) * 1000,
                    error="Processing failed",
                    timed_out=False,
                )
            
            pool_state, subnet_metrics, alpha_events = result
            
            return SubnetCollectionResult(
                netuid=netuid,
                success=True,
                timestamp=timestamp,
                duration_ms=(time.monotonic() - start_time) * 1000,
                error=None,
                timed_out=False,
                pool_state=pool_state,
                subnet_metrics=subnet_metrics,
                alpha_stake_events=alpha_events,
            )
            
        except asyncio.CancelledError:
            return SubnetCollectionResult(
                netuid=netuid,
                success=False,
                timestamp=timestamp,
                duration_ms=(time.monotonic() - start_time) * 1000,
                error="Cancelled",
                timed_out=True,
            )
        except Exception as e:
            return SubnetCollectionResult(
                netuid=netuid,
                success=False,
                timestamp=timestamp,
                duration_ms=(time.monotonic() - start_time) * 1000,
                error=str(e),
                timed_out=False,
            )
    
    def _record_cycle_result(self, result: CycleResult) -> None:
        """Record cycle result for metrics."""
        self._recent_cycle_results.append(result)
        if len(self._recent_cycle_results) > self._max_recent_cycles:
            self._recent_cycle_results.pop(0)
    
    def get_coverage_metrics(self) -> Dict[str, Any]:
        """Calculate rolling coverage metrics."""
        if not self._recent_cycle_results:
            return {"coverage_pct": 0, "total_cycles": 0}
        
        total = len(self._recent_cycle_results)
        complete = sum(1 for r in self._recent_cycle_results if r.phase == "complete")
        partial = sum(1 for r in self._recent_cycle_results if r.phase == "partial")
        failed = sum(1 for r in self._recent_cycle_results if r.phase == "failed")
        
        # Weighted coverage: complete=1.0, partial=0.5, failed=0.0
        weighted = complete + partial * 0.5
        coverage_pct = (weighted / total) * 100 if total > 0 else 0
        
        # Per-subnet success rates
        subnet_success: Dict[int, List[bool]] = {}
        for r in self._recent_cycle_results:
            all_netuids = set(range(1, 100))  # Assume all possible netuids
            for netuid in r.failed_subnet_list:
                if netuid not in subnet_success:
                    subnet_success[netuid] = []
                subnet_success[netuid].append(False)
        
        return {
            "coverage_pct": coverage_pct,
            "total_cycles": total,
            "complete_cycles": complete,
            "partial_cycles": partial,
            "failed_cycles": failed,
            "avg_collect_ms": statistics.mean(r.collection_duration_ms for r in self._recent_cycle_results),
            "avg_write_ms": statistics.mean(r.write_duration_ms for r in self._recent_cycle_results),
        }
    
    async def _collect_taoflow_ema(
        self,
        block_number: int,
        timestamp: datetime,
        hour_utc: int,
        day_of_week: int,
    ) -> None:
        """Collect official Taoflow EMA - GROUND TRUTH for emissions."""
        try:
            ema_data, call_result = await self._bt_client.safe_get_all_ema_tao_inflow()
            
            if not call_result.success or not ema_data:
                self._logger.warning("No Taoflow EMA data received", call_result=call_result)
                return
            
            # Calculate totals for emission share
            positive_emas = [d.ema_value for d in ema_data.values() if d.ema_value > 0]
            total_positive_ema = sum(positive_emas)
            active_subnets = len(ema_data)
            zero_emission_subnets = len([d for d in ema_data.values() if d.ema_value <= 0])
            
            # Sort by positive EMA for ranking
            sorted_emas = sorted(
                [(k, v) for k, v in ema_data.items() if v.ema_value > 0],
                key=lambda x: x[1].ema_value,
                reverse=True,
            )
            ranks = {netuid: idx + 1 for idx, (netuid, _) in enumerate(sorted_emas)}
            
            records = []
            for netuid, data in ema_data.items():
                is_zero = data.ema_value <= 0
                
                if is_zero or total_positive_ema == 0:
                    emission_share = 0.0
                else:
                    emission_share = (data.ema_value / total_positive_ema) * 100
                
                record = OfficialTaoflowEMA(
                    timestamp=timestamp,
                    netuid=netuid,
                    block_number=block_number,
                    official_ema_tao=data.ema_value,
                    is_zero_emission=is_zero,
                    ema_last_updated_block=data.last_updated_block,
                    emission_share_pct=emission_share,
                    emission_rank=ranks.get(netuid, 0),
                    total_positive_ema=total_positive_ema,
                    active_subnets=active_subnets,
                    zero_emission_subnets=zero_emission_subnets,
                    hour_utc=hour_utc,
                    day_of_week=day_of_week,
                )
                records.append(record)
            
            await self._db.insert_official_taoflow_ema_batch(records)
            self._logger.debug("Taoflow EMA collected", count=len(records))
            
        except Exception as e:
            self._logger.error("Failed to collect Taoflow EMA", error=str(e))
    
    async def _collect_root_metagraph(
        self,
        block_number: int,
        timestamp: datetime,
        hour_utc: int,
        day_of_week: int,
    ) -> None:
        """Collect root metagraph for validator weights and tier classification."""
        try:
            root_data, call_result = await self._bt_client.safe_get_root_metagraph()
            
            if not call_result.success or not root_data:
                self._logger.warning("No root metagraph data received")
                return
            
            # Update tier classifications
            validators = self._tier_classifier.update_from_root_metagraph(root_data)
            
            # Cache validator info
            await self._cache.set_root_validator_info(
                self._tier_classifier.get_cache_data()
            )
            
            # Store validator weights for monitored subnets
            weight_records = []
            for hotkey, validator in validators.items():
                for netuid, weight in validator.weights.items():
                    if netuid in self.config.subnets and weight > 0:
                        record = ValidatorWeight(
                            timestamp=timestamp,
                            netuid=netuid,
                            validator_hotkey=hotkey,
                            weight=weight,
                            stake=validator.stake,
                            stake_share_pct=validator.stake_share_pct,
                            block_number=block_number,
                            validator_tier=validator.tier,
                            hour_utc=hour_utc,
                            day_of_week=day_of_week,
                        )
                        weight_records.append(record)
                
                # Update cached weights
                await self._cache.set_root_weights(hotkey, validator.weights)
            
            if weight_records:
                await self._db.insert_validator_weight_batch(weight_records)
            
            self._logger.debug(
                "Root metagraph collected",
                validators=len(validators),
                weight_records=len(weight_records),
            )
            
        except Exception as e:
            self._logger.error("Failed to collect root metagraph", error=str(e))
    
    async def _process_subnet_data(
        self,
        netuid: int,
        metagraph: MetagraphData,
        block_number: int,
        timestamp: datetime,
        is_warmup: bool,
        hour_utc: int,
        day_of_week: int,
    ) -> Optional[tuple]:
        """
        Process subnet data from a pre-fetched metagraph.
        
        Returns:
            Tuple of (PoolState, SubnetMetrics, List[AlphaStakeEvent]) or None
        """
        # Get cached state
        cached_pool = await self._cache.get_pool_state(netuid)
        cached_stakes = await self._cache.get_all_alpha_stakes(netuid)
        cached_metrics = await self._cache.get_subnet_stake(netuid)
        cached_velocity = await self._cache.get_velocity(netuid)
        price_history = await self._cache.get_price_history(netuid)
        
        # Calculate current values
        alpha_price = self._event_detector.calculate_price(
            metagraph.tao_in, metagraph.alpha_in
        )
        liquidity_depth = self._event_detector.calculate_liquidity_depth(
            metagraph.tao_in, metagraph.alpha_in
        )
        
        # Pool ratio
        pool_ratio = metagraph.tao_in / metagraph.alpha_in if metagraph.alpha_in > 0 else 0
        pool_ratio_delta = 0.0
        if cached_pool:
            old_ratio = cached_pool.tao_reserve / cached_pool.alpha_reserve if cached_pool.alpha_reserve > 0 else 0
            pool_ratio_delta = pool_ratio - old_ratio
        
        # Outstanding ratio
        total_alpha = metagraph.alpha_in + metagraph.alpha_out
        outstanding_ratio = metagraph.alpha_out / total_alpha if total_alpha > 0 else 0
        
        # Calculate total ROOT stake
        total_stake = sum(metagraph.tao_stake)
        
        # Stake delta and velocity
        stake_delta = 0.0
        stake_velocity = None
        stake_acceleration = None
        
        if cached_metrics:
            stake_delta = total_stake - cached_metrics.total_stake
            
            time_diff = (timestamp - cached_metrics.timestamp).total_seconds()
            if time_diff > 0 and time_diff < 300:
                velocity = (stake_delta / time_diff) * 3600
                
                if abs(velocity) < self.config.max_velocity_tao_per_hour:
                    stake_velocity = velocity
                    
                    if cached_velocity:
                        accel_time_diff = (timestamp - cached_velocity.timestamp).total_seconds()
                        if accel_time_diff > 0:
                            stake_acceleration = (velocity - cached_velocity.velocity) / (accel_time_diff / 3600)
        
        # HHI concentration
        hhi = self._calculate_hhi(metagraph.tao_stake)
        
        # Top validator share
        top_stake_pct = 0.0
        if total_stake > 0 and metagraph.tao_stake:
            top_stake_pct = (max(metagraph.tao_stake) / total_stake) * 100
        
        # Validator/miner counts
        validator_count = sum(1 for a in metagraph.active if a)
        miner_count = len(metagraph.hotkeys) - validator_count
        
        # === EVENT DETECTION ===
        detection_result = self._event_detector.detect_all(
            netuid=netuid,
            current=metagraph,
            cached_pool=cached_pool,
            cached_stakes=cached_stakes,
            price_history=price_history,
            block_number=block_number,
            timestamp=timestamp,
            is_warmup=is_warmup,
        )
        
        # Store events (if not warmup) - done during write phase
        if detection_result.swap_event and not is_warmup:
            await self._db.insert_swap_event(detection_result.swap_event)
        
        if detection_result.price_momentum:
            await self._db.insert_price_momentum(detection_result.price_momentum)
        
        # === CALCULATE TAO DELTA ===
        tao_delta = 0.0
        if cached_pool:
            tao_delta = metagraph.tao_in - cached_pool.tao_reserve
        
        # === GET 24H CALCULATED VOLUME ===
        volume_24h_calculated = await self._db.get_24h_volume_calculated(netuid)
        
        # === CREATE SNAPSHOT RECORDS ===
        
        pool_state = PoolState(
            timestamp=timestamp,
            netuid=netuid,
            block_number=block_number,
            tao_reserve=metagraph.tao_in,
            alpha_reserve=metagraph.alpha_in,
            alpha_price_tao=alpha_price,
            liquidity_depth=liquidity_depth,
            volume_24h_tao=metagraph.subnet_volume,
            pool_ratio=pool_ratio,
            pool_ratio_delta=pool_ratio_delta,
            alpha_outstanding=metagraph.alpha_out,
            outstanding_ratio=outstanding_ratio,
            emission_share_pct=0.0,
            network_total_price=0.0,
            emission_rank=0,
            is_warmup=is_warmup,
            tao_delta=tao_delta,
            volume_24h_calculated=volume_24h_calculated + abs(tao_delta),
        )
        
        subnet_metrics = SubnetMetrics(
            timestamp=timestamp,
            netuid=netuid,
            block_number=block_number,
            total_stake=total_stake,
            stake_delta=stake_delta,
            stake_velocity=stake_velocity,
            stake_acceleration=stake_acceleration,
            validator_count=validator_count,
            top_validator_stake_pct=top_stake_pct,
            hhi=hhi,
            miner_count=miner_count,
            emission_per_block=0.0,
            is_warmup=is_warmup,
        )
        
        # Store reward timing
        blocks_until_next = metagraph.tempo - metagraph.blocks_since_last_step
        estimated_next = timestamp + timedelta(seconds=blocks_until_next * 12)
        last_step_block = block_number - metagraph.blocks_since_last_step
        
        reward_timing = RewardTiming(
            timestamp=timestamp,
            netuid=netuid,
            block_number=block_number,
            tempo=metagraph.tempo,
            blocks_since_last_step=metagraph.blocks_since_last_step,
            blocks_until_next_step=blocks_until_next,
            estimated_next_step_time=estimated_next,
            last_step_block=last_step_block,
        )
        await self._db.insert_reward_timing(reward_timing)
        
        # Store performance metrics
        await self._store_performance_metrics(metagraph, block_number, timestamp)
        
        # === UPDATE CACHE ===
        
        await self._cache.set_pool_state(netuid, CachedPoolState(
            netuid=netuid,
            tao_reserve=metagraph.tao_in,
            alpha_reserve=metagraph.alpha_in,
            alpha_price=alpha_price,
            alpha_outstanding=metagraph.alpha_out,
            timestamp=timestamp,
            block_number=block_number,
        ))
        
        await self._cache.set_subnet_stake(netuid, CachedSubnetMetrics(
            netuid=netuid,
            total_stake=total_stake,
            timestamp=timestamp,
            block_number=block_number,
        ))
        
        if stake_velocity is not None:
            await self._cache.set_velocity(netuid, CachedVelocity(
                netuid=netuid,
                velocity=stake_velocity,
                timestamp=timestamp,
            ))
        
        # Cache validator stakes
        for idx, hotkey in enumerate(metagraph.hotkeys):
            if idx < len(metagraph.alpha_stake):
                tier = self._tier_classifier.get_tier(hotkey)
                await self._cache.set_alpha_stake(
                    netuid, hotkey,
                    CachedValidatorStake(
                        hotkey=hotkey,
                        netuid=netuid,
                        tao_stake=metagraph.tao_stake[idx] if idx < len(metagraph.tao_stake) else 0,
                        alpha_stake=metagraph.alpha_stake[idx],
                        tier=tier,
                        timestamp=timestamp,
                    )
                )
        
        # Push price to history
        await self._cache.push_price(netuid, PriceHistoryEntry(
            price=alpha_price,
            timestamp=timestamp,
            block_number=block_number,
        ))
        
        return pool_state, subnet_metrics, detection_result.alpha_stake_events
    
    def _calculate_hhi(self, stakes: List[float]) -> float:
        """Calculate Herfindahl-Hirschman Index for concentration."""
        total = sum(stakes)
        if total == 0:
            return 0.0
        
        shares = [s / total for s in stakes]
        return sum(s ** 2 for s in shares)
    
    async def _store_performance_metrics(
        self,
        metagraph: MetagraphData,
        block_number: int,
        timestamp: datetime,
    ) -> None:
        """Store subnet performance metrics."""
        try:
            avg_incentive = statistics.mean(metagraph.incentives) if metagraph.incentives else 0
            avg_trust = statistics.mean(metagraph.trust) if metagraph.trust else 0
            avg_consensus = statistics.mean(metagraph.consensus) if metagraph.consensus else 0
            avg_dividends = statistics.mean(metagraph.dividends) if metagraph.dividends else 0
            
            active_count = sum(1 for a in metagraph.active if a)
            active_pct = (active_count / len(metagraph.active) * 100) if metagraph.active else 0
            
            total_stake = sum(metagraph.tao_stake)
            emission_efficiency = avg_dividends / total_stake if total_stake > 0 else 0
            
            metrics = SubnetPerformanceMetrics(
                timestamp=timestamp,
                netuid=metagraph.netuid,
                block_number=block_number,
                average_incentive=avg_incentive,
                average_trust=avg_trust,
                average_consensus=avg_consensus,
                active_validator_pct=active_pct,
                average_dividends=avg_dividends,
                emission_efficiency=emission_efficiency,
            )
            
            await self._db.insert_subnet_performance_metrics(metrics)
            
        except Exception as e:
            self._logger.warning("Failed to store performance metrics", error=str(e))
    
    async def _store_network_state(
        self,
        pool_states: List[PoolState],
        subnet_prices: Dict[int, float],
        block_number: int,
        timestamp: datetime,
        hour_utc: int,
        day_of_week: int,
    ) -> None:
        """Store network-wide aggregate state."""
        try:
            prices = list(subnet_prices.values())
            
            total_pool_tao = sum(p.tao_reserve for p in pool_states)
            total_stake = sum(p.tao_reserve for p in pool_states)
            
            network_state = NetworkState(
                timestamp=timestamp,
                block_number=block_number,
                total_subnets=len(subnet_prices),
                active_subnets=len([p for p in prices if p > 0]),
                total_stake=total_stake,
                total_emission=0.0,
                average_alpha_price=statistics.mean(prices) if prices else 0,
                median_alpha_price=statistics.median(prices) if prices else 0,
                total_pool_tao=total_pool_tao,
                hour_utc=hour_utc,
                day_of_week=day_of_week,
            )
            
            await self._db.insert_network_state(network_state)
            
        except Exception as e:
            self._logger.warning("Failed to store network state", error=str(e))
    
    def _should_fetch_delegates(self, now: datetime) -> bool:
        """Check if delegates should be fetched (every 15 min)."""
        if self._last_delegate_fetch is None:
            return True
        elapsed = (now - self._last_delegate_fetch).total_seconds()
        return elapsed >= self.config.delegate_interval
    
    def _should_fetch_price(self, now: datetime) -> bool:
        """Check if TAO/USD price should be fetched."""
        if self._last_price_fetch is None:
            return True
        elapsed = (now - self._last_price_fetch).total_seconds()
        return elapsed >= 60
    
    async def _collect_delegates(
        self,
        block_number: int,
        timestamp: datetime,
    ) -> None:
        """Collect delegate (validator) information."""
        try:
            delegates, call_result = await self._bt_client.safe_get_delegates()
            
            if not call_result.success or not delegates:
                self._logger.warning("Failed to fetch delegates")
                return
            
            records = []
            for delegate in delegates:
                record = DelegateSnapshot(
                    timestamp=timestamp,
                    validator_hotkey=delegate.hotkey,
                    validator_coldkey=delegate.coldkey,
                    total_stake=delegate.total_stake,
                    nominator_count=len(delegate.nominators),
                    take_rate=delegate.take,
                    validator_permit=delegate.validator_permit,
                    return_per_1000=delegate.return_per_1000,
                    registrations=delegate.registrations,
                    block_number=block_number,
                )
                records.append(record)
            
            await self._db.insert_delegate_snapshot_batch(records)
            
            # Update whale watchlist
            sorted_delegates = sorted(delegates, key=lambda d: d.total_stake, reverse=True)
            top_coldkeys = [d.coldkey for d in sorted_delegates[:50]]
            await self._cache.set_whale_watchlist(top_coldkeys)
            
            self._logger.debug("Delegates collected", count=len(records))
            
        except Exception as e:
            self._logger.error("Failed to collect delegates", error=str(e))
    
    async def _collect_tao_price(self) -> None:
        """Collect TAO/USD price from CoinGecko."""
        try:
            price_data = await self._cg_client.get_tao_price()
            
            if price_data:
                await self._db.insert_tao_usd_price(price_data)
                self._logger.debug(
                    "TAO price collected",
                    price_usd=price_data.price_usd,
                )
            
        except Exception as e:
            self._logger.warning("Failed to collect TAO price", error=str(e))
    
    async def get_status(self) -> Dict:
        """Get collector status for monitoring."""
        gap_status = await self._gap_handler.get_status() if self._gap_handler else {}
        cache_stats = await self._cache.get_cache_stats() if self._cache else {}
        coverage = self.get_coverage_metrics()
        
        sdk_metrics = self._bt_client.get_metrics() if self._bt_client else {}
        
        return {
            "running": self._running,
            "cycle_count": self._cycle_count,
            "monitored_subnets": self.config.subnets,
            "subnet_order": self._subnet_order[:5],  # First 5
            "gap_handler": gap_status,
            "cache": cache_stats,
            "coverage": coverage,
            "sdk_metrics": sdk_metrics,
            "tier_classifier": {
                "total_validators": len(self._tier_classifier._validators),
                "total_stake": self._tier_classifier.total_stake,
                "whales": len(self._tier_classifier.get_whales()),
            },
        }
