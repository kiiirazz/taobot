"""
Data type definitions for dTAO Data Collection System.

All entities are immutable dataclasses designed for:
- Type safety
- Serialization to QuestDB
- Cache storage in Redis
"""

from dataclasses import dataclass, field
from datetime import datetime
from enum import IntEnum, Enum
from typing import Optional, List, Dict, TYPE_CHECKING
import hashlib

if TYPE_CHECKING:
    from typing import Any


class ValidatorTier(IntEnum):
    """Validator classification by ROOT stake share."""
    WHALE = 1        # >= 0.5% of total ROOT stake
    SIGNIFICANT = 2  # >= 0.05% of total ROOT stake
    MINOR = 3        # < 0.05% of total ROOT stake


class SwapDirection(str, Enum):
    """Direction of pool swap."""
    BUY_ALPHA = "buy_alpha"    # TAO -> Alpha
    SELL_ALPHA = "sell_alpha"  # Alpha -> TAO


class GapTier(IntEnum):
    """Collection gap severity."""
    MINOR = 1      # < 5 minutes
    STANDARD = 2   # 5 min - 6 hours
    EXTENDED = 3   # > 6 hours


# =============================================================================
# CORE TABLES - Ground Truth & Primary Signals
# =============================================================================

@dataclass(frozen=True)
class OfficialTaoflowEMA:
    """
    Official on-chain Taoflow EMA - GROUND TRUTH for emissions.
    
    This is the actual chain value that determines emission allocation.
    Post-Nov 2025, emissions are based on flow EMA, not price.
    """
    timestamp: datetime
    netuid: int
    block_number: int
    official_ema_tao: float          # The ACTUAL on-chain EMA value
    is_zero_emission: bool           # True if negative EMA = ZERO emissions
    ema_last_updated_block: int
    emission_share_pct: float        # max(0, ema_i) / Σ(positive) × 100
    emission_rank: int               # Rank by positive EMA
    total_positive_ema: float        # Network denominator
    active_subnets: int
    zero_emission_subnets: int
    hour_utc: int
    day_of_week: int


@dataclass(frozen=True)
class PoolState:
    """
    AMM pool state snapshot - PRIMARY price discovery mechanism.
    
    Each subnet has a constant-product AMM (Uniswap V2 style).
    Price = TAO_reserve / Alpha_reserve
    """
    timestamp: datetime
    netuid: int
    block_number: int
    tao_reserve: float
    alpha_reserve: float
    alpha_price_tao: float           # Calculated: tao_reserve / alpha_reserve
    liquidity_depth: float           # sqrt(tao * alpha)
    volume_24h_tao: float            # SDK subnet_volume (raw, see volume_24h_calculated)
    pool_ratio: float                # TAO/Alpha ratio
    pool_ratio_delta: float          # Change from previous
    alpha_outstanding: float         # Alpha held outside pool
    outstanding_ratio: float         # alpha_out / total_alpha
    emission_share_pct: float        # DEPRECATED: price-based (pre-Taoflow)
    network_total_price: float
    emission_rank: int
    is_warmup: bool                  # Gap recovery flag
    tao_delta: float                 # TAO reserve change from previous snapshot
    volume_24h_calculated: float     # Rolling 24h sum of abs(tao_delta) - ACCURATE volume


@dataclass(frozen=True)
class SubnetMetrics:
    """
    Aggregate subnet metrics snapshot.
    
    Note: total_stake is sum of validator ROOT stakes, NOT pool TAO.
    """
    timestamp: datetime
    netuid: int
    block_number: int
    total_stake: float               # Sum of validator ROOT stakes
    stake_delta: float
    stake_velocity: Optional[float]  # TAO/hour (None during warmup)
    stake_acceleration: Optional[float]
    validator_count: int
    top_validator_stake_pct: float
    hhi: float                       # Herfindahl-Hirschman concentration index
    miner_count: int
    emission_per_block: float
    is_warmup: bool


@dataclass(frozen=True)
class ValidatorWeight:
    """
    Root weight allocation snapshot.
    
    Only from netuid=0 metagraph. These are validator preferences
    for subnet emissions (legacy mechanism, ~18% influence).
    """
    timestamp: datetime
    netuid: int
    validator_hotkey: str
    weight: float                    # Weight to this subnet (0-1)
    stake: float                     # Validator's ROOT stake
    stake_share_pct: float
    block_number: int
    validator_tier: ValidatorTier
    hour_utc: int
    day_of_week: int


@dataclass(frozen=True)
class RewardTiming:
    """
    Tempo and reward timing tracking.
    
    Default tempo is 360 blocks (~60 min). Track for entry/exit optimization.
    """
    timestamp: datetime
    netuid: int
    block_number: int
    tempo: int                       # Blocks between rewards
    blocks_since_last_step: int
    blocks_until_next_step: int
    estimated_next_step_time: datetime
    last_step_block: int


@dataclass(frozen=True)
class NetworkState:
    """Network-wide aggregate state."""
    timestamp: datetime
    block_number: int
    total_subnets: int
    active_subnets: int
    total_stake: float
    total_emission: float
    average_alpha_price: float
    median_alpha_price: float
    total_pool_tao: float
    hour_utc: int
    day_of_week: int


@dataclass(frozen=True)
class PriceMomentum:
    """Price momentum indicators for trend analysis."""
    timestamp: datetime
    netuid: int
    block_number: int
    price_current: float
    price_5m_ago: float
    price_15m_ago: float
    price_1h_ago: float
    momentum_5m: float               # (current - 5m) / 5m
    momentum_15m: float
    momentum_1h: float
    trend_direction: int             # 1 = up, 0 = flat, -1 = down


@dataclass(frozen=True)
class TaoUsdPrice:
    """External TAO/USD price from CoinGecko."""
    timestamp: datetime
    price_usd: float
    volume_24h_usd: float
    market_cap_usd: float
    price_change_24h_pct: float


# =============================================================================
# EVENT TABLES - Discrete Occurrences
# =============================================================================

@dataclass(frozen=True)
class SwapEvent:
    """
    Large pool swap event (>= 50 TAO).
    
    Events are SUPPRESSED during warmup to prevent false signals.
    """
    timestamp: datetime
    netuid: int
    block_number: int
    tao_delta: float
    alpha_delta: float
    swap_tao_amount: float           # Absolute TAO swapped
    swap_direction: SwapDirection
    price_before: float
    price_after: float
    price_impact_pct: float
    theoretical_impact_pct: float    # AMM-calculated expected impact
    pool_tao_before: float
    pool_tao_after: float
    pool_alpha_before: float
    pool_alpha_after: float
    swap_pct_of_pool: float
    
    @property
    def event_id(self) -> str:
        """Unique event identifier."""
        data = f"{self.block_number}_{self.netuid}_{self.tao_delta}"
        return hashlib.sha256(data.encode()).hexdigest()[:16]


@dataclass(frozen=True)
class AlphaStakeEvent:
    """
    Alpha stake change event - PRIMARY trading signal (~82% influence).
    
    Tracks per-validator stake movements in specific subnets.
    Events are SUPPRESSED during warmup.
    """
    timestamp: datetime
    validator_hotkey: str
    validator_tier: ValidatorTier
    validator_root_stake: float
    validator_root_stake_share_pct: float
    netuid: int
    prev_tao_stake: float
    prev_alpha_stake: float
    new_tao_stake: float
    new_alpha_stake: float
    tao_stake_delta: float
    alpha_stake_delta: float
    tao_stake_delta_pct: float
    block_number: int
    pool_tao_reserve: float          # Context at event time
    pool_alpha_price: float
    hour_utc: int
    day_of_week: int
    
    @property
    def event_id(self) -> str:
        """Unique event identifier."""
        data = f"{self.block_number}_{self.validator_hotkey}_{self.netuid}"
        return hashlib.sha256(data.encode()).hexdigest()[:16]


@dataclass(frozen=True)
class WhaleCoordinationEvent:
    """
    Multi-whale coordination signal.
    
    Detected when multiple tier-1 validators move in same direction.
    """
    timestamp: datetime
    netuid: int
    block_number: int
    coordination_type: str           # 'accumulate' or 'distribute'
    whale_count: int
    total_stake_moved: float
    average_move_pct: float
    whale_hotkeys: List[str]
    confidence_score: float          # 0-1 based on alignment
    hour_utc: int
    day_of_week: int
    
    @property
    def event_id(self) -> str:
        data = f"{self.block_number}_{self.netuid}_{self.coordination_type}"
        return hashlib.sha256(data.encode()).hexdigest()[:16]


@dataclass(frozen=True)
class DataGap:
    """
    Data gap audit record.
    
    Logged when collection restarts after interruption.
    """
    timestamp: datetime
    gap_start: datetime
    gap_end: datetime
    gap_duration_seconds: int
    gap_tier: GapTier
    warmup_cycles_required: int
    affected_tables: List[str]
    recovery_action: str


# =============================================================================
# FLOW TRACKING - Sentiment Analysis
# =============================================================================

@dataclass(frozen=True)
class TaoFlowEMA:
    """
    Validator commitment flow EMA - for sentiment analysis.
    
    NOTE: This is NOT the official emission EMA. This tracks ROOT stake
    movements for sentiment, not emission allocation.
    """
    timestamp: datetime
    netuid: int
    block_number: int
    net_tao_flow: float              # ROOT stake delta this cycle
    daily_cumulative: float
    cumulative_flow_7d: float        # Short-term sentiment
    flow_ema_30d: float              # Long-term EMA
    flow_ema_30d_prev: float
    flow_trend: float
    data_days: int                   # Days of collection
    confidence_pct: float            # min(100, data_days/30×100)
    ema_warning: bool                # Only if EMA < 0 AND confidence >= 80%
    hour_utc: int
    day_of_week: int
    is_warmup: bool


# =============================================================================
# EXTENDED TABLES - Whale Attribution & Performance
# =============================================================================

@dataclass(frozen=True)
class DelegateSnapshot:
    """Validator delegate information snapshot."""
    timestamp: datetime
    validator_hotkey: str
    validator_coldkey: str
    total_stake: float
    nominator_count: int
    take_rate: float                 # Commission rate (0-1)
    validator_permit: bool
    return_per_1000: float
    registrations: List[int]         # Subnet netuids registered on
    block_number: int


@dataclass(frozen=True)
class DelegateSubnetStake:
    """Per-subnet stake breakdown for delegates."""
    timestamp: datetime
    validator_hotkey: str
    netuid: int
    tao_stake: float                 # ROOT stake (same across all subnets!)
    alpha_stake: float               # Subnet-specific alpha stake
    combined_stake_weight: float     # tao_stake + alpha_stake
    block_number: int


@dataclass(frozen=True)
class WhalePosition:
    """Cross-subnet position snapshot for whale coldkeys."""
    timestamp: datetime
    coldkey: str
    total_staked_tao: float
    subnet_count: int
    largest_position_netuid: int
    largest_position_tao: float
    concentration_hhi: float         # Position concentration
    block_number: int


@dataclass(frozen=True)
class WhalePositionChange:
    """Whale position change event."""
    timestamp: datetime
    coldkey: str
    netuid: int
    prev_stake: float
    new_stake: float
    stake_delta: float
    stake_delta_pct: float
    action: str                      # 'increase', 'decrease', 'exit', 'enter'
    block_number: int


@dataclass(frozen=True)
class SubnetPerformanceMetrics:
    """Subnet health and performance metrics."""
    timestamp: datetime
    netuid: int
    block_number: int
    average_incentive: float
    average_trust: float
    average_consensus: float
    active_validator_pct: float
    average_dividends: float
    emission_efficiency: float       # dividends / stake


@dataclass(frozen=True)
class DividendDistribution:
    """Dividend distribution tracking."""
    timestamp: datetime
    netuid: int
    block_number: int
    total_tao_dividends: float
    total_alpha_dividends: float
    top_validator_share: float
    gini_coefficient: float          # Distribution inequality


@dataclass(frozen=True)
class ValidatorMetadata:
    """Validator metadata for multi-hotkey detection."""
    timestamp: datetime
    validator_hotkey: str
    validator_coldkey: str
    registered_subnets: List[int]
    child_hotkeys: List[str]
    parent_hotkeys: List[str]
    is_multi_hotkey_operation: bool  # Same coldkey, multiple hotkeys
    block_number: int


# =============================================================================
# CACHE MODELS - For Redis Storage
# =============================================================================

@dataclass
class CachedPoolState:
    """Mutable pool state for cache comparison."""
    netuid: int
    tao_reserve: float
    alpha_reserve: float
    alpha_price: float
    alpha_outstanding: float
    timestamp: datetime
    block_number: int


@dataclass
class CachedValidatorStake:
    """Mutable validator stake for cache comparison."""
    hotkey: str
    netuid: int
    tao_stake: float
    alpha_stake: float
    tier: ValidatorTier
    timestamp: datetime


@dataclass
class CachedSubnetMetrics:
    """Mutable subnet metrics for velocity calculation."""
    netuid: int
    total_stake: float
    timestamp: datetime
    block_number: int


@dataclass 
class CachedVelocity:
    """Cached velocity for acceleration calculation."""
    netuid: int
    velocity: float
    timestamp: datetime


@dataclass
class PriceHistoryEntry:
    """Single price history entry for momentum calculation."""
    price: float
    timestamp: datetime
    block_number: int


@dataclass
class FlowEMAState:
    """EMA state for flow tracking persistence."""
    netuid: int
    ema_value: float
    daily_cumulative: float
    cumulative_7d: float
    data_days: int
    last_update: datetime


# =============================================================================
# COLLECTION RESULT MODELS - For Robust Collection
# =============================================================================

@dataclass
class SubnetCollectionResult:
    """Result of collecting data for a single subnet."""
    netuid: int
    success: bool
    timestamp: datetime
    duration_ms: float
    error: Optional[str] = None
    timed_out: bool = False
    
    # Data payloads (None if failed)
    pool_state: Optional['PoolState'] = None
    subnet_metrics: Optional['SubnetMetrics'] = None
    alpha_stake_events: List['AlphaStakeEvent'] = field(default_factory=list)


@dataclass(frozen=True)
class CycleResult:
    """
    Cycle outcome record for observability and gap detection.
    
    Every collection cycle writes one CycleResult to track:
    - What was collected
    - What failed
    - Duration metrics
    """
    timestamp: datetime
    cycle_number: int
    block_number: int
    total_subnets: int
    successful_subnets: int
    failed_subnets: int
    cycle_duration_ms: float
    collection_duration_ms: float  # Time for data collection phase
    write_duration_ms: float       # Time for DB write phase
    failed_subnet_list: List[int]
    error_summary: str             # Aggregated error types
    phase: str                     # 'complete', 'partial', 'failed'


@dataclass
class CoverageMetrics:
    """Rolling coverage statistics."""
    window_size: int
    total_cycles: int
    successful_cycles: int        # All subnets collected
    partial_cycles: int           # Some subnets failed
    failed_cycles: int            # No data collected
    coverage_pct: float           # (successful + partial*weight) / total
    subnet_success_rates: Dict[int, float] = field(default_factory=dict)





