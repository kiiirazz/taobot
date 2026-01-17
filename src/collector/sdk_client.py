"""
Bittensor SDK Client for dTAO Data Collection System.

SELF-HEALING ARCHITECTURE (v3.0):
- TRUE timeout protection using asyncio.wait_for()
- Self-healing executor: rotates to fresh executor on hung threads
- Connection recovery: recreates subtensor on network issues
- Proactive recovery: triggers before full exhaustion
- Circuit breaker with recovery (not shutdown)

Key Principle: The collector must run 24/7 without manual intervention.

Thread Hang Recovery Strategy:
1. Python ThreadPoolExecutor threads cannot be killed
2. Instead, we ABANDON hung threads and create a fresh executor
3. We also recreate the subtensor connection (fresh websocket)
4. Old threads will eventually complete or stay hung (no impact)
"""

import asyncio
import time
import gc
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from typing import Any, Callable, Dict, List, Optional, Tuple, TypeVar
from dataclasses import dataclass, field
from collections import defaultdict

import structlog

from config import config


logger = structlog.get_logger(__name__)

T = TypeVar('T')


@dataclass
class CallResult:
    """Result of an RPC call with metadata."""
    success: bool
    duration_ms: float
    error: Optional[str] = None
    retry_count: int = 0
    timed_out: bool = False
    recovered: bool = False  # True if this call triggered a recovery


@dataclass
class MetagraphData:
    """Structured metagraph info data."""
    netuid: int
    block_number: int
    
    # Pool data
    tao_in: float               # TAO in pool reserve
    alpha_in: float             # Alpha in pool reserve
    alpha_out: float            # Alpha outstanding
    subnet_volume: float        # 24h volume
    
    # Timing
    tempo: int
    blocks_since_last_step: int
    
    # Per-UID arrays
    hotkeys: List[str]
    tao_stake: List[float]      # ROOT stake per validator
    alpha_stake: List[float]    # Alpha stake per validator (subnet-specific)
    dividends: List[float]
    incentives: List[float]
    consensus: List[float]
    trust: List[float]
    active: List[bool]
    
    # Dividend breakdowns
    tao_dividends_per_hotkey: List[float]
    alpha_dividends_per_hotkey: List[float]


@dataclass
class RootMetagraphData:
    """Structured root metagraph (netuid=0) data with weight matrix."""
    block_number: int
    hotkeys: List[str]
    stakes: List[float]         # ROOT stakes
    W: List[List[float]]        # Weight matrix: W[validator_idx][subnet_idx]
    active: List[bool]
    netuids: List[int]          # Column indices for W matrix


@dataclass
class DelegateInfo:
    """Structured delegate information."""
    hotkey: str
    coldkey: str
    total_stake: float
    nominators: List[Tuple[str, float]]  # (coldkey, stake)
    take: float                 # Commission rate (0-1)
    validator_permit: bool
    return_per_1000: float
    registrations: List[int]    # Registered netuids


@dataclass
class SubnetInfo:
    """Structured subnet info."""
    netuid: int
    emission_value: float
    burn: float
    owner: str
    tempo: int


@dataclass
class TaoflowEMAData:
    """Official Taoflow EMA data from chain."""
    netuid: int
    last_updated_block: int
    ema_value: float            # Can be negative!


class ExecutorExhaustedError(Exception):
    """Raised when executor threads are exhausted due to hung calls."""
    pass


class RecoveryTriggeredError(Exception):
    """Raised when recovery was triggered (non-fatal, informational)."""
    pass


class BittensorClient:
    """
    SELF-HEALING Bittensor SDK client.
    
    Architecture:
    - ThreadPoolExecutor for running sync SDK calls
    - asyncio.wait_for() for timeout protection
    - Self-healing: rotates executor + reconnects on hung threads
    - Proactive recovery before full exhaustion
    
    Recovery Strategy:
    When threads hang (timeout), we can't kill them. Instead:
    1. Abandon the old ThreadPoolExecutor (let hung threads run in background)
    2. Create a fresh ThreadPoolExecutor with new threads
    3. Recreate the subtensor connection (fresh websocket)
    4. Reset counters and continue operation
    
    The abandoned threads will either:
    - Eventually complete when network responds
    - Stay hung forever (they're daemon threads, no impact on process)
    """
    
    # Default timeouts by call type (seconds)
    TIMEOUT_BLOCK = 10.0
    TIMEOUT_EMA = 30.0
    TIMEOUT_METAGRAPH = 30.0
    TIMEOUT_ROOT_METAGRAPH = 45.0
    TIMEOUT_PRICES = 15.0
    TIMEOUT_DELEGATES = 60.0
    
    def __init__(self, max_workers: int = None):
        self.config = config.bittensor
        
        # Use config values or defaults
        self._max_workers = max_workers or self.config.max_workers
        
        # Recovery thresholds from config
        self.MAX_CONSECUTIVE_TIMEOUTS = self.config.max_consecutive_timeouts
        self.MAX_HUNG_THREADS_BEFORE_RECOVERY = self.config.max_hung_threads_before_recovery
        self.MAX_RECOVERY_ATTEMPTS = self.config.max_recoveries_per_hour
        self.RECOVERY_COOLDOWN_SECONDS = self.config.recovery_cooldown_seconds
        
        self._subtensor = None
        self._executor = ThreadPoolExecutor(max_workers=self._max_workers)
        self._logger = logger.bind(component="bittensor_client")
        self._loop = None
        
        # Track executor generation for debugging
        self._executor_generation = 0
        self._abandoned_executors: List[ThreadPoolExecutor] = []
        
        # Circuit breaker state (recovery-based, not shutdown-based)
        self._hung_thread_count = 0
        self._request_shutdown = False  # Only true if recovery fails repeatedly
        
        # Consecutive timeout tracking per call type
        self._consecutive_timeouts: Dict[str, int] = defaultdict(int)
        
        # Recovery tracking
        self._recovery_count = 0
        self._last_recovery_time: Optional[datetime] = None
        self._recovery_timestamps: List[datetime] = []  # Last hour's recoveries
        
        # Metrics
        self._call_counts: Dict[str, int] = {}
        self._timeout_counts: Dict[str, int] = {}
        self._total_call_time_ms: Dict[str, float] = {}
        self._recovery_history: List[Dict[str, Any]] = []
    
    @property
    def should_shutdown(self) -> bool:
        """Check if shutdown has been requested due to unrecoverable failures."""
        return self._request_shutdown
    
    @property
    def is_healthy(self) -> bool:
        """Check if the client is in a healthy state."""
        return (
            not self._request_shutdown and 
            self._hung_thread_count < self._max_workers and
            self._subtensor is not None
        )
    
    def get_metrics(self) -> Dict[str, Any]:
        """Get client metrics for observability."""
        return {
            "hung_threads": self._hung_thread_count,
            "max_workers": self._max_workers,
            "executor_generation": self._executor_generation,
            "abandoned_executors": len(self._abandoned_executors),
            "recovery_count": self._recovery_count,
            "consecutive_timeouts": dict(self._consecutive_timeouts),
            "call_counts": self._call_counts.copy(),
            "timeout_counts": self._timeout_counts.copy(),
            "total_call_time_ms": self._total_call_time_ms.copy(),
            "is_healthy": self.is_healthy,
        }
    
    async def connect(self) -> None:
        """Initialize Bittensor subtensor connection."""
        self._loop = asyncio.get_event_loop()
        self._logger.info("Connecting to Bittensor network", network=self.config.network)
        
        await self._create_subtensor_connection()
        
        # Get current block to verify connection
        block, _ = await self.safe_get_current_block()
        if block is None:
            raise ConnectionError("Connected but failed to get current block")
        
        self._logger.info(
            "Connected to Bittensor", 
            block=block,
            executor_generation=self._executor_generation,
        )
    
    async def _create_subtensor_connection(self) -> None:
        """Create subtensor connection with timeout protection."""
        import bittensor as bt
        
        def _create_subtensor():
            return bt.Subtensor(network=self.config.network)
        
        result, call_result = await self._run_sync_with_timeout(
            _create_subtensor,
            timeout=60.0,
            call_name="connect"
        )
        
        if not call_result.success:
            raise ConnectionError(f"Failed to connect to Bittensor: {call_result.error}")
        
        self._subtensor = result
    
    async def _recover(self, reason: str) -> bool:
        """
        Execute self-healing recovery sequence.
        
        Steps:
        1. Check if recovery is allowed (cooldown, max attempts)
        2. Abandon old executor (let hung threads run in background)
        3. Create fresh executor
        4. Recreate subtensor connection
        5. Reset counters
        
        Returns True if recovery succeeded, False if we should shutdown.
        """
        now = datetime.now(timezone.utc)
        
        # Prune old recovery timestamps (keep last hour)
        hour_ago = now - timedelta(hours=1)
        self._recovery_timestamps = [t for t in self._recovery_timestamps if t > hour_ago]
        
        # Check rate limiting
        if len(self._recovery_timestamps) >= self.MAX_RECOVERY_ATTEMPTS:
            self._logger.critical(
                "Too many recoveries in the last hour - triggering shutdown",
                recoveries_last_hour=len(self._recovery_timestamps),
                max_allowed=self.MAX_RECOVERY_ATTEMPTS,
                reason=reason,
            )
            self._request_shutdown = True
            return False
        
        # Check cooldown
        if self._last_recovery_time:
            elapsed = (now - self._last_recovery_time).total_seconds()
            if elapsed < self.RECOVERY_COOLDOWN_SECONDS:
                self._logger.warning(
                    "Recovery in cooldown period",
                    elapsed_seconds=elapsed,
                    cooldown_seconds=self.RECOVERY_COOLDOWN_SECONDS,
                )
                # Wait for cooldown to finish
                await asyncio.sleep(self.RECOVERY_COOLDOWN_SECONDS - elapsed)
        
        self._logger.warning(
            "RECOVERY: Initiating self-healing sequence",
            reason=reason,
            hung_threads=self._hung_thread_count,
            executor_generation=self._executor_generation,
            recovery_count=self._recovery_count,
        )
        
        try:
            # Step 1: Abandon old executor (don't wait for hung threads)
            old_executor = self._executor
            self._abandoned_executors.append(old_executor)
            
            # Try to shutdown old executor (won't stop hung threads)
            try:
                old_executor.shutdown(wait=False, cancel_futures=True)
            except Exception as e:
                self._logger.debug("Error shutting down old executor", error=str(e))
            
            # Step 2: Create fresh executor
            self._executor = ThreadPoolExecutor(max_workers=self._max_workers)
            self._executor_generation += 1
            
            # Step 3: Close old subtensor if possible
            if self._subtensor:
                try:
                    # Subtensor doesn't have a close method, but we can try
                    if hasattr(self._subtensor, 'substrate') and self._subtensor.substrate:
                        if hasattr(self._subtensor.substrate, 'close'):
                            self._subtensor.substrate.close()
                except Exception as e:
                    self._logger.debug("Error closing old subtensor", error=str(e))
                self._subtensor = None
            
            # Step 4: Recreate subtensor connection
            await self._create_subtensor_connection()
            
            # Verify new connection works
            block, call_result = await self.safe_get_current_block()
            if block is None:
                raise ConnectionError("Recovery failed: could not get block after reconnect")
            
            # Step 5: Reset state
            self._hung_thread_count = 0
            self._consecutive_timeouts.clear()
            self._last_recovery_time = now
            self._recovery_timestamps.append(now)
            self._recovery_count += 1
            
            # Record recovery event
            self._recovery_history.append({
                "timestamp": now.isoformat(),
                "reason": reason,
                "executor_generation": self._executor_generation,
                "abandoned_executors": len(self._abandoned_executors),
            })
            
            # Keep only last 100 recovery events
            if len(self._recovery_history) > 100:
                self._recovery_history = self._recovery_history[-100:]
            
            # Force garbage collection to clean up any orphaned resources
            gc.collect()
            
            self._logger.info(
                "RECOVERY: Self-healing complete",
                executor_generation=self._executor_generation,
                new_block=block,
                recovery_count=self._recovery_count,
            )
            
            return True
            
        except Exception as e:
            self._logger.error(
                "RECOVERY: Self-healing failed",
                error=str(e),
                exc_info=True,
            )
            # One more attempt with fresh executor only (no connection)
            try:
                self._executor = ThreadPoolExecutor(max_workers=self._max_workers)
                self._executor_generation += 1
                self._hung_thread_count = 0
                await self._create_subtensor_connection()
                return True
            except Exception as e2:
                self._logger.critical(
                    "RECOVERY: All attempts failed - requesting shutdown",
                    error=str(e2),
                )
                self._request_shutdown = True
                return False
    
    async def close(self) -> None:
        """Close connections and cleanup."""
        # Shutdown main executor
        if self._executor:
            self._executor.shutdown(wait=False, cancel_futures=True)
        
        # Shutdown any abandoned executors
        for ex in self._abandoned_executors:
            try:
                ex.shutdown(wait=False, cancel_futures=True)
            except Exception:
                pass
        
        self._logger.info(
            "Bittensor client closed",
            hung_threads=self._hung_thread_count,
            recovery_count=self._recovery_count,
            abandoned_executors=len(self._abandoned_executors),
            metrics=self.get_metrics()
        )
    
    async def _run_sync_with_timeout(
        self,
        func: Callable[..., T],
        timeout: float,
        call_name: str,
        *args,
        **kwargs
    ) -> Tuple[Optional[T], CallResult]:
        """
        Run synchronous SDK function with timeout protection and self-healing.
        
        Uses asyncio.wait_for around run_in_executor. If timeout occurs:
        1. Tracks the hung thread
        2. Increments consecutive timeout counter
        3. Triggers proactive recovery if thresholds exceeded
        
        Recovery triggers (whichever comes first):
        - MAX_CONSECUTIVE_TIMEOUTS consecutive timeouts on same call type
        - MAX_HUNG_THREADS_BEFORE_RECOVERY threads hung
        
        IMPORTANT: SDK calls must be sequential due to websocket limitations.
        """
        if self._loop is None:
            self._loop = asyncio.get_event_loop()
        
        # Check if we should shutdown
        if self._request_shutdown:
            return None, CallResult(
                success=False,
                duration_ms=0,
                error="Client shutdown requested",
                timed_out=False
            )
        
        start_time = time.monotonic()
        
        # Track call
        base_call_name = call_name.split("_attempt")[0]  # Strip retry suffix
        self._call_counts[base_call_name] = self._call_counts.get(base_call_name, 0) + 1
        
        try:
            # Run in executor with timeout
            result = await asyncio.wait_for(
                self._loop.run_in_executor(
                    self._executor,
                    lambda: func(*args, **kwargs)
                ),
                timeout=timeout
            )
            
            duration_ms = (time.monotonic() - start_time) * 1000
            self._total_call_time_ms[base_call_name] = (
                self._total_call_time_ms.get(base_call_name, 0) + duration_ms
            )
            
            # Success - reset consecutive timeout counter for this call type
            self._consecutive_timeouts[base_call_name] = 0
            
            return result, CallResult(
                success=True,
                duration_ms=duration_ms,
                error=None,
                timed_out=False
            )
            
        except asyncio.TimeoutError:
            # The thread is still running - track it
            self._hung_thread_count += 1
            self._timeout_counts[base_call_name] = self._timeout_counts.get(base_call_name, 0) + 1
            self._consecutive_timeouts[base_call_name] += 1
            
            duration_ms = (time.monotonic() - start_time) * 1000
            
            consecutive = self._consecutive_timeouts[base_call_name]
            
            self._logger.warning(
                "RPC call timed out",
                call=call_name,
                timeout=timeout,
                hung_threads=self._hung_thread_count,
                max_threads=self._max_workers,
                consecutive_timeouts=consecutive,
                executor_generation=self._executor_generation,
            )
            
            # CRITICAL: Any timeout corrupts the websocket state because the hung 
            # thread still holds a reference. We MUST recover immediately to prevent
            # cascade failures ("cannot call recv while another thread is already running").
            # The recovery threshold checks are kept for rate limiting only.
            
            # Check rate limiting for recovery
            should_recover = True  # Always recover on timeout - websocket is now corrupted
            recovery_reason = f"timeout_websocket_corrupted_{base_call_name}"
            
            # Rate limit check - if we've hit too many recoveries, we need to fail
            now = datetime.now(timezone.utc)
            hour_ago = now - timedelta(hours=1)
            recent_recoveries = len([t for t in self._recovery_timestamps if t > hour_ago])
            
            if recent_recoveries >= self.MAX_RECOVERY_ATTEMPTS:
                self._logger.critical(
                    "Rate limit reached for recoveries - cannot recover",
                    recoveries_last_hour=recent_recoveries,
                    max_allowed=self.MAX_RECOVERY_ATTEMPTS,
                )
                self._request_shutdown = True
                raise ExecutorExhaustedError(
                    f"Recovery rate limit exceeded: {recent_recoveries} recoveries in last hour"
                )
            
            self._logger.warning(
                "IMMEDIATE RECOVERY: Websocket corrupted by timeout",
                reason=recovery_reason,
                hung_threads=self._hung_thread_count,
                consecutive_timeouts=consecutive,
            )
            
            # Attempt recovery
            recovered = await self._recover(recovery_reason)
            
            if not recovered:
                # Recovery failed - this is fatal
                raise ExecutorExhaustedError(
                    f"Recovery failed after {recovery_reason}"
                )
            
            # Recovery succeeded - return failure for this call but client is healthy
            return None, CallResult(
                success=False,
                duration_ms=duration_ms,
                error=f"Timeout after {timeout}s (recovered)",
                timed_out=True,
                recovered=True
            )
            
        except ExecutorExhaustedError:
            raise  # Re-raise fatal errors
        except asyncio.CancelledError:
            raise  # Don't catch cancellation
        except Exception as e:
            duration_ms = (time.monotonic() - start_time) * 1000
            
            # Reset consecutive timeouts on non-timeout errors
            # (network error is different from hung call)
            self._consecutive_timeouts[base_call_name] = 0
            
            self._logger.error(
                "RPC call failed",
                call=call_name,
                error=str(e),
                duration_ms=duration_ms
            )
            return None, CallResult(
                success=False,
                duration_ms=duration_ms,
                error=str(e),
                timed_out=False
            )
    
    async def _run_with_retry(
        self,
        func: Callable[..., T],
        timeout: float,
        call_name: str,
        retries: int = 1,
        backoff_base: float = 2.0,
        *args,
        **kwargs
    ) -> Tuple[Optional[T], CallResult]:
        """
        Run function with timeout and optional retry.
        
        Retries use exponential backoff: 2^attempt seconds (capped at 10s).
        """
        last_result = None
        
        for attempt in range(retries + 1):
            result, call_result = await self._run_sync_with_timeout(
                func, timeout, f"{call_name}_attempt{attempt}", *args, **kwargs
            )
            
            if call_result.success:
                call_result.retry_count = attempt
                return result, call_result
            
            last_result = call_result
            
            if attempt < retries:
                backoff = min(backoff_base ** attempt, 10.0)
                self._logger.debug(
                    "Retrying RPC call",
                    call=call_name,
                    attempt=attempt + 1,
                    backoff=backoff
                )
                await asyncio.sleep(backoff)
        
        if last_result:
            last_result.retry_count = retries
        return None, last_result or CallResult(
            success=False,
            duration_ms=0,
            error="No attempts made"
        )
    
    # =========================================================================
    # SAFE SDK METHODS (with timeout protection)
    # =========================================================================
    
    async def safe_get_current_block(self) -> Tuple[Optional[int], CallResult]:
        """Get current block number with timeout and retry."""
        return await self._run_with_retry(
            self._subtensor.get_current_block,
            timeout=self.TIMEOUT_BLOCK,
            call_name="get_current_block",
            retries=2
        )
    
    async def safe_get_all_ema_tao_inflow(self) -> Tuple[Optional[Dict[int, TaoflowEMAData]], CallResult]:
        """Get official Taoflow EMA with timeout."""
        raw_data, call_result = await self._run_with_retry(
            self._subtensor.get_all_ema_tao_inflow,
            timeout=self.TIMEOUT_EMA,
            call_name="get_all_ema_tao_inflow",
            retries=1
        )
        
        if not call_result.success or raw_data is None:
            return None, call_result
        
        # Parse the data
        result = {}
        try:
            for netuid, (last_block, balance) in raw_data.items():
                ema_value = float(balance.tao) if hasattr(balance, 'tao') else float(balance)
                result[int(netuid)] = TaoflowEMAData(
                    netuid=int(netuid),
                    last_updated_block=int(last_block),
                    ema_value=ema_value,
                )
        except Exception as e:
            self._logger.error("Failed to parse EMA data", error=str(e))
            return None, CallResult(
                success=False,
                duration_ms=call_result.duration_ms,
                error=f"Parse error: {e}"
            )
        
        return result, call_result
    
    async def safe_get_metagraph_info(self, netuid: int) -> Tuple[Optional[MetagraphData], CallResult]:
        """Get subnet metagraph info with timeout."""
        
        def _fetch():
            return self._subtensor.get_metagraph_info(netuid)
        
        raw, call_result = await self._run_with_retry(
            _fetch,
            timeout=self.TIMEOUT_METAGRAPH,
            call_name=f"get_metagraph_info_{netuid}",
            retries=1,
            backoff_base=2.0,
        )
        
        if not call_result.success or raw is None:
            return None, call_result
        
        # Parse the data
        try:
            return self._parse_metagraph_data(netuid, raw), call_result
        except Exception as e:
            self._logger.error("Failed to parse metagraph data", netuid=netuid, error=str(e))
            return None, CallResult(
                success=False,
                duration_ms=call_result.duration_ms,
                error=f"Parse error: {e}"
            )
    
    def _parse_metagraph_data(self, netuid: int, raw: Any) -> MetagraphData:
        """Parse raw metagraph data into structured format."""
        def _to_float(val):
            if val is None:
                return 0.0
            if hasattr(val, 'tao'):
                return float(val.tao)
            if isinstance(val, (tuple, list)):
                if len(val) >= 2 and hasattr(val[1], 'tao'):
                    return float(val[1].tao)
                return 0.0
            try:
                return float(val)
            except (TypeError, ValueError):
                return 0.0
        
        def _to_float_list(vals):
            if vals is None:
                return []
            return [_to_float(v) for v in vals]
        
        def _to_bool_list(vals):
            if vals is None:
                return []
            return [bool(v) if v is not None else False for v in vals]
        
        trust_raw = getattr(raw, 'trust', []) or []
        trust_list = [_to_float(v) if v is not None else 0.0 for v in trust_raw]
        
        return MetagraphData(
            netuid=netuid,
            block_number=int(raw.block) if hasattr(raw, 'block') else 0,
            tao_in=_to_float(getattr(raw, 'tao_in', 0)),
            alpha_in=_to_float(getattr(raw, 'alpha_in', 0)),
            alpha_out=_to_float(getattr(raw, 'alpha_out', 0)),
            subnet_volume=_to_float(getattr(raw, 'subnet_volume', 0)),
            tempo=int(getattr(raw, 'tempo', 360)),
            blocks_since_last_step=int(getattr(raw, 'blocks_since_last_step', 0)),
            hotkeys=[str(h) for h in (getattr(raw, 'hotkeys', []) or [])],
            tao_stake=_to_float_list(getattr(raw, 'tao_stake', [])),
            alpha_stake=_to_float_list(getattr(raw, 'alpha_stake', [])),
            dividends=_to_float_list(getattr(raw, 'dividends', [])),
            incentives=_to_float_list(getattr(raw, 'incentives', [])),
            consensus=_to_float_list(getattr(raw, 'consensus', [])),
            trust=trust_list,
            active=_to_bool_list(getattr(raw, 'active', [])),
            tao_dividends_per_hotkey=_to_float_list(getattr(raw, 'tao_dividends_per_hotkey', [])),
            alpha_dividends_per_hotkey=_to_float_list(getattr(raw, 'alpha_dividends_per_hotkey', [])),
        )
    
    async def safe_get_root_metagraph(self) -> Tuple[Optional[RootMetagraphData], CallResult]:
        """Get root metagraph with timeout."""
        import bittensor as bt
        
        def _fetch_root():
            return bt.Metagraph(netuid=0, network=self.config.network, lite=False)
        
        raw, call_result = await self._run_with_retry(
            _fetch_root,
            timeout=self.TIMEOUT_ROOT_METAGRAPH,
            call_name="get_root_metagraph",
            retries=1
        )
        
        if not call_result.success or raw is None:
            return None, call_result
        
        try:
            netuids = list(range(raw.W.shape[1])) if hasattr(raw, 'W') and raw.W is not None else []
            W = []
            if hasattr(raw, 'W') and raw.W is not None:
                W = raw.W.tolist() if hasattr(raw.W, 'tolist') else list(raw.W)
            
            def _to_float(val):
                if val is None:
                    return 0.0
                if hasattr(val, 'tao'):
                    return float(val.tao)
                return float(val)
            
            return RootMetagraphData(
                block_number=int(raw.block) if hasattr(raw, 'block') else 0,
                hotkeys=[str(h) for h in raw.hotkeys],
                stakes=[_to_float(s) for s in raw.S],
                W=W,
                active=[bool(a) for a in raw.active],
                netuids=netuids,
            ), call_result
        except Exception as e:
            self._logger.error("Failed to parse root metagraph", error=str(e))
            return None, CallResult(
                success=False,
                duration_ms=call_result.duration_ms,
                error=f"Parse error: {e}"
            )
    
    async def safe_get_subnet_prices(self) -> Tuple[Optional[Dict[int, float]], CallResult]:
        """Get subnet prices with timeout."""
        raw, call_result = await self._run_with_retry(
            self._subtensor.get_subnet_prices,
            timeout=self.TIMEOUT_PRICES,
            call_name="get_subnet_prices",
            retries=1
        )
        
        if not call_result.success or raw is None:
            return None, call_result
        
        try:
            result = {}
            for netuid, price in raw.items():
                if hasattr(price, 'tao'):
                    result[int(netuid)] = float(price.tao)
                else:
                    result[int(netuid)] = float(price)
            return result, call_result
        except Exception as e:
            return None, CallResult(
                success=False,
                duration_ms=call_result.duration_ms,
                error=f"Parse error: {e}"
            )
    
    async def safe_get_delegates(self) -> Tuple[Optional[List[DelegateInfo]], CallResult]:
        """Get delegates with timeout (no retry - expensive call)."""
        raw, call_result = await self._run_sync_with_timeout(
            self._subtensor.get_delegates,
            timeout=self.TIMEOUT_DELEGATES,
            call_name="get_delegates"
        )
        
        if not call_result.success or raw is None:
            return None, call_result
        
        try:
            result = []
            for delegate in raw:
                def _to_float(val):
                    if val is None:
                        return 0.0
                    if hasattr(val, 'tao'):
                        return float(val.tao)
                    try:
                        return float(val)
                    except (TypeError, ValueError):
                        return 0.0
                
                def _sum_stake_dict(stake_dict) -> float:
                    if not stake_dict or not isinstance(stake_dict, dict):
                        return 0.0
                    total = 0.0
                    for netuid, bal in stake_dict.items():
                        total += _to_float(bal)
                    return total
                
                total_stake_dict = getattr(delegate, 'total_stake', {})
                total_stake = _sum_stake_dict(total_stake_dict)
                
                nominators = []
                raw_nominators = getattr(delegate, 'nominators', {})
                if raw_nominators and isinstance(raw_nominators, dict):
                    for coldkey, stakes_dict in raw_nominators.items():
                        nominator_stake = _sum_stake_dict(stakes_dict)
                        if nominator_stake > 0:
                            nominators.append((str(coldkey), nominator_stake))
                
                validator_permits = getattr(delegate, 'validator_permits', [])
                has_permit = bool(validator_permits) and len(validator_permits) > 0
                
                result.append(DelegateInfo(
                    hotkey=str(delegate.hotkey_ss58) if hasattr(delegate, 'hotkey_ss58') else str(getattr(delegate, 'hotkey', '')),
                    coldkey=str(delegate.owner_ss58) if hasattr(delegate, 'owner_ss58') else str(getattr(delegate, 'coldkey', '')),
                    total_stake=total_stake,
                    nominators=nominators,
                    take=float(getattr(delegate, 'take', 0)),
                    validator_permit=has_permit,
                    return_per_1000=_to_float(getattr(delegate, 'return_per_1000', 0)),
                    registrations=list(getattr(delegate, 'registrations', [])),
                ))
            
            return result, call_result
        except Exception as e:
            return None, CallResult(
                success=False,
                duration_ms=call_result.duration_ms,
                error=f"Parse error: {e}"
            )
    
    # =========================================================================
    # LEGACY METHODS (for backward compatibility - wrap safe versions)
    # =========================================================================
    
    async def get_current_block(self) -> int:
        """Legacy: Get current block number."""
        result, _ = await self.safe_get_current_block()
        return result or 0
    
    async def get_all_ema_tao_inflow(self) -> Dict[int, TaoflowEMAData]:
        """Legacy: Get official Taoflow EMA."""
        result, _ = await self.safe_get_all_ema_tao_inflow()
        return result or {}
    
    async def get_metagraph_info(self, netuid: int) -> Optional[MetagraphData]:
        """Legacy: Get subnet metagraph info."""
        result, _ = await self.safe_get_metagraph_info(netuid)
        return result
    
    async def get_root_metagraph(self) -> Optional[RootMetagraphData]:
        """Legacy: Get root metagraph."""
        result, _ = await self.safe_get_root_metagraph()
        return result
    
    async def get_subnet_prices(self) -> Dict[int, float]:
        """Legacy: Get subnet prices."""
        result, _ = await self.safe_get_subnet_prices()
        return result or {}
    
    async def get_delegates(self) -> List[DelegateInfo]:
        """Legacy: Get delegates."""
        result, _ = await self.safe_get_delegates()
        return result or []
