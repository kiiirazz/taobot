"""
Configuration management for dTAO Data Collection System.

All settings are configurable via environment variables with sensible defaults.
"""

import os
from dataclasses import dataclass, field
from typing import List
from dotenv import load_dotenv

load_dotenv()


def _parse_int_list(value: str) -> List[int]:
    """Parse comma-separated integers."""
    if not value:
        return []
    return [int(x.strip()) for x in value.split(",") if x.strip()]


@dataclass(frozen=True)
class BittensorConfig:
    """Bittensor network configuration with self-healing settings."""
    network: str = field(default_factory=lambda: os.getenv("BITTENSOR_NETWORK", "finney"))
    
    # ThreadPoolExecutor settings
    # Increased from 4 to 6 to handle more concurrent hangs
    max_workers: int = field(default_factory=lambda: int(os.getenv("BT_MAX_WORKERS", "6")))
    
    # Self-healing recovery thresholds
    # Increased thresholds to be more tolerant of finney network instability
    max_consecutive_timeouts: int = field(default_factory=lambda: int(os.getenv("BT_MAX_CONSECUTIVE_TIMEOUTS", "5")))  # Was 3
    max_hung_threads_before_recovery: int = field(default_factory=lambda: int(os.getenv("BT_MAX_HUNG_BEFORE_RECOVERY", "4")))  # Was 2 (now ~67%)
    max_recoveries_per_hour: int = field(default_factory=lambda: int(os.getenv("BT_MAX_RECOVERIES_HOUR", "10")))  # Was 5
    recovery_cooldown_seconds: int = field(default_factory=lambda: int(os.getenv("BT_RECOVERY_COOLDOWN", "30")))  # Was 60
    

@dataclass(frozen=True)
class QuestDBConfig:
    """QuestDB connection configuration."""
    host: str = field(default_factory=lambda: os.getenv("QUESTDB_HOST", "localhost"))
    port: int = field(default_factory=lambda: int(os.getenv("QUESTDB_PORT", "8812")))
    user: str = field(default_factory=lambda: os.getenv("QUESTDB_USER", "admin"))
    password: str = field(default_factory=lambda: os.getenv("QUESTDB_PASSWORD", "quest"))
    database: str = field(default_factory=lambda: os.getenv("QUESTDB_DATABASE", "qdb"))
    min_pool_size: int = field(default_factory=lambda: int(os.getenv("QUESTDB_MIN_POOL", "2")))
    max_pool_size: int = field(default_factory=lambda: int(os.getenv("QUESTDB_MAX_POOL", "10")))
    
    @property
    def connection_string(self) -> str:
        return f"postgresql://{self.user}:{self.password}@{self.host}:{self.port}/{self.database}"


@dataclass(frozen=True)
class RedisConfig:
    """Redis connection configuration."""
    url: str = field(default_factory=lambda: os.getenv("REDIS_URL", "redis://localhost:6379/0"))
    cache_ttl_seconds: int = field(default_factory=lambda: int(os.getenv("REDIS_CACHE_TTL", "3600")))  # 1 hour
    

@dataclass(frozen=True)
class CollectionConfig:
    """Data collection configuration."""
    # Monitored subnets
    subnets: List[int] = field(default_factory=lambda: _parse_int_list(
        os.getenv("MONITORED_SUBNETS", "64,51,62,8,4,120,3,56,44,75,34,5,17,41,29,50,19")
    ))
    
    # Collection intervals (seconds)
    core_interval: int = field(default_factory=lambda: int(os.getenv("COLLECTION_INTERVAL", "60")))
    whale_position_interval: int = field(default_factory=lambda: int(os.getenv("WHALE_POSITION_INTERVAL", "300")))  # 5 min
    delegate_interval: int = field(default_factory=lambda: int(os.getenv("DELEGATE_INTERVAL", "900")))  # 15 min
    metadata_interval: int = field(default_factory=lambda: int(os.getenv("METADATA_INTERVAL", "3600")))  # 60 min
    
    # Event detection thresholds
    swap_threshold_tao: float = field(default_factory=lambda: float(os.getenv("SWAP_THRESHOLD_TAO", "50.0")))
    min_alpha_stake_delta: float = field(default_factory=lambda: float(os.getenv("MIN_ALPHA_STAKE_DELTA", "1.0")))
    
    # Validator tier thresholds (% of total ROOT stake)
    tier_1_threshold_pct: float = field(default_factory=lambda: float(os.getenv("TIER_1_THRESHOLD_PCT", "0.5")))
    tier_2_threshold_pct: float = field(default_factory=lambda: float(os.getenv("TIER_2_THRESHOLD_PCT", "0.05")))
    
    # Velocity filtering
    max_velocity_tao_per_hour: float = field(default_factory=lambda: float(os.getenv("MAX_VELOCITY", "10000.0")))
    
    # Gap recovery thresholds (seconds)
    gap_minor_threshold: int = field(default_factory=lambda: int(os.getenv("GAP_MINOR_THRESHOLD", "300")))  # 5 min
    gap_extended_threshold: int = field(default_factory=lambda: int(os.getenv("GAP_EXTENDED_THRESHOLD", "21600")))  # 6 hours
    
    # Warmup cycles
    warmup_cycles_standard: int = 2
    warmup_cycles_extended: int = 5
    

@dataclass(frozen=True)
class TaoflowConfig:
    """Taoflow EMA configuration for internal sentiment tracking."""
    ema_period_days: int = 30
    
    @property
    def ema_alpha(self) -> float:
        """Daily EMA alpha: 2 / (period + 1)"""
        return 2.0 / (self.ema_period_days + 1)


@dataclass(frozen=True)
class ExternalConfig:
    """External API configuration."""
    coingecko_api_url: str = "https://api.coingecko.com/api/v3"
    price_fetch_interval: int = field(default_factory=lambda: int(os.getenv("PRICE_FETCH_INTERVAL", "60")))
    request_timeout: int = field(default_factory=lambda: int(os.getenv("REQUEST_TIMEOUT", "30")))


@dataclass(frozen=True)
class Config:
    """Root configuration object."""
    bittensor: BittensorConfig = field(default_factory=BittensorConfig)
    questdb: QuestDBConfig = field(default_factory=QuestDBConfig)
    redis: RedisConfig = field(default_factory=RedisConfig)
    collection: CollectionConfig = field(default_factory=CollectionConfig)
    taoflow: TaoflowConfig = field(default_factory=TaoflowConfig)
    external: ExternalConfig = field(default_factory=ExternalConfig)


# Global config instance
config = Config()





