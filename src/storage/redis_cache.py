"""
Redis Cache Manager for dTAO Data Collection System.

Handles all caching needs:
- Pool state for delta calculations
- Validator stake for event detection
- Price history for momentum calculation
- Flow EMA state persistence
- Whale watchlist management

Cache keys follow pattern: {prefix}:{identifier}
All values have configurable TTL (default 1 hour).
"""

import json
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set
from dataclasses import asdict

import redis.asyncio as redis
import structlog

from config import config
from src.models.types import (
    CachedPoolState,
    CachedValidatorStake,
    CachedSubnetMetrics,
    CachedVelocity,
    PriceHistoryEntry,
    FlowEMAState,
    ValidatorTier,
)


logger = structlog.get_logger(__name__)


class RedisCache:
    """
    Async Redis cache manager with type-safe operations.
    
    Key Patterns:
    - pool_state:{netuid} - Pool state for delta/swap detection
    - subnet_stake:{netuid} - Total stake for velocity calculation
    - stake_velocity:{netuid} - Previous velocity for acceleration
    - alpha_stake:{netuid}:{hotkey} - Per-validator stake history
    - root_weights:{hotkey} - Validator root weights
    - price_history:{netuid} - Ring buffer for momentum
    - flow_ema:{netuid} - EMA state persistence
    - root_validator_info - Cached tier classifications
    - whale_watchlist - Top staker coldkeys
    - last_collection_time - Gap detection
    - warmup_remaining - Warmup cycle counter
    - collection_state - Overall state metadata
    """
    
    # Key prefixes
    PREFIX_POOL_STATE = "pool_state"
    PREFIX_SUBNET_STAKE = "subnet_stake"
    PREFIX_STAKE_VELOCITY = "stake_velocity"
    PREFIX_ALPHA_STAKE = "alpha_stake"
    PREFIX_ROOT_WEIGHTS = "root_weights"
    PREFIX_PRICE_HISTORY = "price_history"
    PREFIX_FLOW_EMA = "flow_ema"
    KEY_ROOT_VALIDATORS = "root_validator_info"
    KEY_WHALE_WATCHLIST = "whale_watchlist"
    KEY_LAST_COLLECTION = "last_collection_time"
    KEY_WARMUP_REMAINING = "warmup_remaining"
    KEY_COLLECTION_STATE = "collection_state"
    
    # Price history buffer size (1 hour at 60s intervals)
    PRICE_HISTORY_SIZE = 60
    
    def __init__(self):
        self.config = config.redis
        self._client: Optional[redis.Redis] = None
        self._logger = logger.bind(component="redis_cache")
        self._ttl = self.config.cache_ttl_seconds
    
    async def connect(self) -> None:
        """Initialize Redis connection."""
        self._logger.info("Connecting to Redis", url=self.config.url)
        self._client = redis.from_url(
            self.config.url,
            encoding="utf-8",
            decode_responses=True,
        )
        # Test connection
        await self._client.ping()
        self._logger.info("Redis connection established")
    
    async def close(self) -> None:
        """Close Redis connection."""
        if self._client:
            await self._client.close()
            self._logger.info("Redis connection closed")
    
    async def health_check(self) -> bool:
        """Check Redis connectivity."""
        try:
            await self._client.ping()
            return True
        except Exception as e:
            self._logger.error("Redis health check failed", error=str(e))
            return False
    
    # =========================================================================
    # SERIALIZATION HELPERS
    # =========================================================================
    
    def _serialize(self, obj: Any) -> str:
        """Serialize object to JSON string."""
        if hasattr(obj, '__dict__'):
            data = {k: v for k, v in obj.__dict__.items() if not k.startswith('_')}
            # Handle datetime
            for key, value in data.items():
                if isinstance(value, datetime):
                    data[key] = value.isoformat()
                elif isinstance(value, ValidatorTier):
                    data[key] = value.value
            return json.dumps(data)
        return json.dumps(obj)
    
    def _deserialize_datetime(self, value: str) -> datetime:
        """Deserialize ISO datetime string."""
        return datetime.fromisoformat(value)
    
    # =========================================================================
    # POOL STATE CACHE
    # =========================================================================
    
    async def set_pool_state(self, netuid: int, state: CachedPoolState) -> None:
        """Cache pool state for a subnet."""
        key = f"{self.PREFIX_POOL_STATE}:{netuid}"
        await self._client.setex(key, self._ttl, self._serialize(state))
    
    async def get_pool_state(self, netuid: int) -> Optional[CachedPoolState]:
        """Get cached pool state for a subnet."""
        key = f"{self.PREFIX_POOL_STATE}:{netuid}"
        data = await self._client.get(key)
        if not data:
            return None
        
        parsed = json.loads(data)
        return CachedPoolState(
            netuid=parsed["netuid"],
            tao_reserve=parsed["tao_reserve"],
            alpha_reserve=parsed["alpha_reserve"],
            alpha_price=parsed["alpha_price"],
            alpha_outstanding=parsed["alpha_outstanding"],
            timestamp=self._deserialize_datetime(parsed["timestamp"]),
            block_number=parsed["block_number"],
        )
    
    async def clear_pool_states(self) -> int:
        """Clear all pool state cache. Returns count of cleared keys."""
        pattern = f"{self.PREFIX_POOL_STATE}:*"
        keys = []
        async for key in self._client.scan_iter(match=pattern):
            keys.append(key)
        if keys:
            await self._client.delete(*keys)
        return len(keys)
    
    # =========================================================================
    # SUBNET STAKE CACHE (for velocity calculation)
    # =========================================================================
    
    async def set_subnet_stake(self, netuid: int, metrics: CachedSubnetMetrics) -> None:
        """Cache subnet stake metrics."""
        key = f"{self.PREFIX_SUBNET_STAKE}:{netuid}"
        await self._client.setex(key, self._ttl, self._serialize(metrics))
    
    async def get_subnet_stake(self, netuid: int) -> Optional[CachedSubnetMetrics]:
        """Get cached subnet stake metrics."""
        key = f"{self.PREFIX_SUBNET_STAKE}:{netuid}"
        data = await self._client.get(key)
        if not data:
            return None
        
        parsed = json.loads(data)
        return CachedSubnetMetrics(
            netuid=parsed["netuid"],
            total_stake=parsed["total_stake"],
            timestamp=self._deserialize_datetime(parsed["timestamp"]),
            block_number=parsed["block_number"],
        )
    
    async def clear_subnet_stakes(self) -> int:
        """Clear all subnet stake cache."""
        pattern = f"{self.PREFIX_SUBNET_STAKE}:*"
        keys = []
        async for key in self._client.scan_iter(match=pattern):
            keys.append(key)
        if keys:
            await self._client.delete(*keys)
        return len(keys)
    
    # =========================================================================
    # VELOCITY CACHE (for acceleration calculation)
    # =========================================================================
    
    async def set_velocity(self, netuid: int, velocity: CachedVelocity) -> None:
        """Cache velocity for a subnet."""
        key = f"{self.PREFIX_STAKE_VELOCITY}:{netuid}"
        await self._client.setex(key, self._ttl, self._serialize(velocity))
    
    async def get_velocity(self, netuid: int) -> Optional[CachedVelocity]:
        """Get cached velocity for a subnet."""
        key = f"{self.PREFIX_STAKE_VELOCITY}:{netuid}"
        data = await self._client.get(key)
        if not data:
            return None
        
        parsed = json.loads(data)
        return CachedVelocity(
            netuid=parsed["netuid"],
            velocity=parsed["velocity"],
            timestamp=self._deserialize_datetime(parsed["timestamp"]),
        )
    
    async def clear_velocities(self) -> int:
        """Clear all velocity cache."""
        pattern = f"{self.PREFIX_STAKE_VELOCITY}:*"
        keys = []
        async for key in self._client.scan_iter(match=pattern):
            keys.append(key)
        if keys:
            await self._client.delete(*keys)
        return len(keys)
    
    # =========================================================================
    # ALPHA STAKE CACHE (per validator, per subnet)
    # =========================================================================
    
    async def set_alpha_stake(self, netuid: int, hotkey: str, stake: CachedValidatorStake) -> None:
        """Cache alpha stake for a validator in a subnet."""
        key = f"{self.PREFIX_ALPHA_STAKE}:{netuid}:{hotkey}"
        await self._client.setex(key, self._ttl, self._serialize(stake))
    
    async def get_alpha_stake(self, netuid: int, hotkey: str) -> Optional[CachedValidatorStake]:
        """Get cached alpha stake for a validator."""
        key = f"{self.PREFIX_ALPHA_STAKE}:{netuid}:{hotkey}"
        data = await self._client.get(key)
        if not data:
            return None
        
        parsed = json.loads(data)
        return CachedValidatorStake(
            hotkey=parsed["hotkey"],
            netuid=parsed["netuid"],
            tao_stake=parsed["tao_stake"],
            alpha_stake=parsed["alpha_stake"],
            tier=ValidatorTier(parsed["tier"]),
            timestamp=self._deserialize_datetime(parsed["timestamp"]),
        )
    
    async def get_all_alpha_stakes(self, netuid: int) -> Dict[str, CachedValidatorStake]:
        """Get all cached alpha stakes for a subnet."""
        pattern = f"{self.PREFIX_ALPHA_STAKE}:{netuid}:*"
        result = {}
        async for key in self._client.scan_iter(match=pattern):
            data = await self._client.get(key)
            if data:
                parsed = json.loads(data)
                hotkey = parsed["hotkey"]
                result[hotkey] = CachedValidatorStake(
                    hotkey=hotkey,
                    netuid=parsed["netuid"],
                    tao_stake=parsed["tao_stake"],
                    alpha_stake=parsed["alpha_stake"],
                    tier=ValidatorTier(parsed["tier"]),
                    timestamp=self._deserialize_datetime(parsed["timestamp"]),
                )
        return result
    
    async def clear_alpha_stakes(self, netuid: Optional[int] = None) -> int:
        """Clear alpha stake cache. If netuid specified, only for that subnet."""
        if netuid is not None:
            pattern = f"{self.PREFIX_ALPHA_STAKE}:{netuid}:*"
        else:
            pattern = f"{self.PREFIX_ALPHA_STAKE}:*"
        
        keys = []
        async for key in self._client.scan_iter(match=pattern):
            keys.append(key)
        if keys:
            await self._client.delete(*keys)
        return len(keys)
    
    # =========================================================================
    # ROOT WEIGHTS CACHE
    # =========================================================================
    
    async def set_root_weights(self, hotkey: str, weights: Dict[int, float]) -> None:
        """Cache root validator weights (netuid -> weight mapping)."""
        key = f"{self.PREFIX_ROOT_WEIGHTS}:{hotkey}"
        await self._client.setex(key, self._ttl, json.dumps(weights))
    
    async def get_root_weights(self, hotkey: str) -> Optional[Dict[int, float]]:
        """Get cached root weights for a validator."""
        key = f"{self.PREFIX_ROOT_WEIGHTS}:{hotkey}"
        data = await self._client.get(key)
        if not data:
            return None
        return {int(k): v for k, v in json.loads(data).items()}
    
    async def clear_root_weights(self) -> int:
        """Clear all root weight cache."""
        pattern = f"{self.PREFIX_ROOT_WEIGHTS}:*"
        keys = []
        async for key in self._client.scan_iter(match=pattern):
            keys.append(key)
        if keys:
            await self._client.delete(*keys)
        return len(keys)
    
    # =========================================================================
    # PRICE HISTORY CACHE (ring buffer for momentum)
    # =========================================================================
    
    async def push_price(self, netuid: int, entry: PriceHistoryEntry) -> None:
        """Push price to history (ring buffer)."""
        key = f"{self.PREFIX_PRICE_HISTORY}:{netuid}"
        
        # Use list as ring buffer
        await self._client.lpush(key, self._serialize(entry))
        await self._client.ltrim(key, 0, self.PRICE_HISTORY_SIZE - 1)
        await self._client.expire(key, self._ttl * 2)  # Longer TTL for history
    
    async def get_price_history(self, netuid: int, count: int = None) -> List[PriceHistoryEntry]:
        """Get price history (newest first)."""
        key = f"{self.PREFIX_PRICE_HISTORY}:{netuid}"
        count = count or self.PRICE_HISTORY_SIZE
        
        data = await self._client.lrange(key, 0, count - 1)
        result = []
        for item in data:
            parsed = json.loads(item)
            result.append(PriceHistoryEntry(
                price=parsed["price"],
                timestamp=self._deserialize_datetime(parsed["timestamp"]),
                block_number=parsed["block_number"],
            ))
        return result
    
    async def get_price_at_offset(self, netuid: int, minutes_ago: int) -> Optional[float]:
        """Get price from N minutes ago (approximate based on 60s intervals)."""
        history = await self.get_price_history(netuid, minutes_ago + 1)
        if len(history) > minutes_ago:
            return history[minutes_ago].price
        return None
    
    async def clear_price_history(self, netuid: Optional[int] = None) -> int:
        """Clear price history cache."""
        if netuid is not None:
            keys = [f"{self.PREFIX_PRICE_HISTORY}:{netuid}"]
        else:
            keys = []
            async for key in self._client.scan_iter(match=f"{self.PREFIX_PRICE_HISTORY}:*"):
                keys.append(key)
        
        if keys:
            await self._client.delete(*keys)
        return len(keys)
    
    # =========================================================================
    # FLOW EMA STATE CACHE
    # =========================================================================
    
    async def set_flow_ema_state(self, netuid: int, state: FlowEMAState) -> None:
        """Persist flow EMA state."""
        key = f"{self.PREFIX_FLOW_EMA}:{netuid}"
        # Longer TTL for EMA state (48 hours)
        await self._client.setex(key, 48 * 3600, self._serialize(state))
    
    async def get_flow_ema_state(self, netuid: int) -> Optional[FlowEMAState]:
        """Get persisted flow EMA state."""
        key = f"{self.PREFIX_FLOW_EMA}:{netuid}"
        data = await self._client.get(key)
        if not data:
            return None
        
        parsed = json.loads(data)
        return FlowEMAState(
            netuid=parsed["netuid"],
            ema_value=parsed["ema_value"],
            daily_cumulative=parsed["daily_cumulative"],
            cumulative_7d=parsed["cumulative_7d"],
            data_days=parsed["data_days"],
            last_update=self._deserialize_datetime(parsed["last_update"]),
        )
    
    async def clear_flow_ema_states(self) -> int:
        """Clear all flow EMA state cache."""
        pattern = f"{self.PREFIX_FLOW_EMA}:*"
        keys = []
        async for key in self._client.scan_iter(match=pattern):
            keys.append(key)
        if keys:
            await self._client.delete(*keys)
        return len(keys)
    
    # =========================================================================
    # ROOT VALIDATOR INFO CACHE
    # =========================================================================
    
    async def set_root_validator_info(self, validators: Dict[str, Dict]) -> None:
        """Cache root validator tier classifications.
        
        Args:
            validators: Dict of {hotkey: {stake, stake_share_pct, tier}}
        """
        await self._client.setex(
            self.KEY_ROOT_VALIDATORS,
            self._ttl,
            json.dumps(validators)
        )
    
    async def get_root_validator_info(self) -> Optional[Dict[str, Dict]]:
        """Get cached root validator info."""
        data = await self._client.get(self.KEY_ROOT_VALIDATORS)
        if not data:
            return None
        return json.loads(data)
    
    async def get_validator_tier(self, hotkey: str) -> Optional[ValidatorTier]:
        """Get tier for a specific validator."""
        info = await self.get_root_validator_info()
        if not info or hotkey not in info:
            return None
        return ValidatorTier(info[hotkey]["tier"])
    
    # =========================================================================
    # WHALE WATCHLIST CACHE
    # =========================================================================
    
    async def set_whale_watchlist(self, coldkeys: List[str]) -> None:
        """Cache whale watchlist (top staker coldkeys)."""
        await self._client.setex(
            self.KEY_WHALE_WATCHLIST,
            self._ttl * 2,  # Longer TTL
            json.dumps(coldkeys)
        )
    
    async def get_whale_watchlist(self) -> List[str]:
        """Get whale watchlist."""
        data = await self._client.get(self.KEY_WHALE_WATCHLIST)
        if not data:
            return []
        return json.loads(data)
    
    # =========================================================================
    # COLLECTION STATE MANAGEMENT
    # =========================================================================
    
    async def set_last_collection_time(self, timestamp: datetime) -> None:
        """Record last successful collection time."""
        await self._client.set(
            self.KEY_LAST_COLLECTION,
            timestamp.isoformat()
        )
    
    async def get_last_collection_time(self) -> Optional[datetime]:
        """Get last collection time for gap detection."""
        data = await self._client.get(self.KEY_LAST_COLLECTION)
        if not data:
            return None
        return self._deserialize_datetime(data)
    
    async def set_warmup_remaining(self, cycles: int) -> None:
        """Set remaining warmup cycles."""
        if cycles > 0:
            await self._client.set(self.KEY_WARMUP_REMAINING, str(cycles))
        else:
            await self._client.delete(self.KEY_WARMUP_REMAINING)
    
    async def get_warmup_remaining(self) -> int:
        """Get remaining warmup cycles."""
        data = await self._client.get(self.KEY_WARMUP_REMAINING)
        if not data:
            return 0
        return int(data)
    
    async def decrement_warmup(self) -> int:
        """Decrement warmup counter. Returns new value."""
        remaining = await self.get_warmup_remaining()
        if remaining > 0:
            remaining -= 1
            await self.set_warmup_remaining(remaining)
        return remaining
    
    async def is_warming_up(self) -> bool:
        """Check if currently in warmup period."""
        return await self.get_warmup_remaining() > 0
    
    async def set_collection_state(self, state: Dict[str, Any]) -> None:
        """Set overall collection state metadata."""
        state_with_time = {**state, "updated_at": datetime.utcnow().isoformat()}
        await self._client.set(self.KEY_COLLECTION_STATE, json.dumps(state_with_time))
    
    async def get_collection_state(self) -> Optional[Dict[str, Any]]:
        """Get collection state metadata."""
        data = await self._client.get(self.KEY_COLLECTION_STATE)
        if not data:
            return None
        return json.loads(data)
    
    # =========================================================================
    # BULK OPERATIONS
    # =========================================================================
    
    async def clear_delta_caches(self) -> Dict[str, int]:
        """Clear all delta-related caches (for gap recovery).
        
        Returns dict of {cache_type: count_cleared}.
        """
        result = {}
        result["pool_states"] = await self.clear_pool_states()
        result["subnet_stakes"] = await self.clear_subnet_stakes()
        result["velocities"] = await self.clear_velocities()
        result["alpha_stakes"] = await self.clear_alpha_stakes()
        self._logger.info("Delta caches cleared", **result)
        return result
    
    async def clear_all_caches(self) -> Dict[str, int]:
        """Clear ALL caches (for extended gap recovery).
        
        Returns dict of {cache_type: count_cleared}.
        """
        result = await self.clear_delta_caches()
        result["root_weights"] = await self.clear_root_weights()
        result["price_history"] = await self.clear_price_history()
        result["flow_ema_states"] = await self.clear_flow_ema_states()
        
        # Clear single keys
        await self._client.delete(
            self.KEY_ROOT_VALIDATORS,
            self.KEY_WHALE_WATCHLIST,
            self.KEY_COLLECTION_STATE,
        )
        result["metadata_keys"] = 3
        
        self._logger.info("All caches cleared", **result)
        return result
    
    async def get_cache_stats(self) -> Dict[str, Any]:
        """Get cache statistics for monitoring."""
        stats = {
            "warmup_remaining": await self.get_warmup_remaining(),
            "last_collection": None,
            "pool_state_count": 0,
            "alpha_stake_count": 0,
            "price_history_subnets": 0,
        }
        
        last_time = await self.get_last_collection_time()
        if last_time:
            stats["last_collection"] = last_time.isoformat()
        
        # Count cached items
        async for _ in self._client.scan_iter(match=f"{self.PREFIX_POOL_STATE}:*"):
            stats["pool_state_count"] += 1
        
        async for _ in self._client.scan_iter(match=f"{self.PREFIX_ALPHA_STAKE}:*"):
            stats["alpha_stake_count"] += 1
        
        async for _ in self._client.scan_iter(match=f"{self.PREFIX_PRICE_HISTORY}:*"):
            stats["price_history_subnets"] += 1
        
        return stats





