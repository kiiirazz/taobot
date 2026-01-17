"""
Event Detection for dTAO Data Collection System.

Detects:
1. Swap Events: Large pool swaps (>= 50 TAO)
2. Alpha Stake Events: Per-validator stake changes (>= 1.0 TAO equivalent)

Events are SUPPRESSED during warmup to prevent false signals from
stale cache comparisons.
"""

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple
import math

import structlog

from config import config
from src.models.types import (
    SwapEvent,
    AlphaStakeEvent,
    SwapDirection,
    ValidatorTier,
    CachedPoolState,
    CachedValidatorStake,
    PriceMomentum,
    PriceHistoryEntry,
)
from src.collector.sdk_client import MetagraphData
from src.detection.tiers import ValidatorTierClassifier


logger = structlog.get_logger(__name__)


@dataclass
class DetectionResult:
    """Result of event detection for a single subnet."""
    netuid: int
    swap_event: Optional[SwapEvent]
    alpha_stake_events: List[AlphaStakeEvent]
    price_momentum: Optional[PriceMomentum]


class EventDetector:
    """
    Detects trading-relevant events by comparing current state to cached state.
    
    Key principles:
    1. Events are discrete occurrences, not continuous snapshots
    2. Events are suppressed during warmup periods
    3. Price is ALWAYS calculated from reserves, never from moving_price
    4. Validator tiers are used for signal prioritization
    """
    
    def __init__(self, tier_classifier: ValidatorTierClassifier):
        self.config = config.collection
        self.tier_classifier = tier_classifier
        self._logger = logger.bind(component="event_detector")
    
    @property
    def swap_threshold(self) -> float:
        """Minimum TAO amount for swap detection."""
        return self.config.swap_threshold_tao
    
    @property
    def stake_delta_threshold(self) -> float:
        """Minimum alpha stake delta for event detection."""
        return self.config.min_alpha_stake_delta
    
    def calculate_price(self, tao_reserve: float, alpha_reserve: float) -> float:
        """
        Calculate alpha price from reserves.
        
        ALWAYS use this, never SDK's moving_price which is lagging.
        """
        if alpha_reserve <= 0:
            return 0.0
        return tao_reserve / alpha_reserve
    
    def calculate_liquidity_depth(self, tao_reserve: float, alpha_reserve: float) -> float:
        """Calculate liquidity depth as sqrt(TAO * Alpha)."""
        if tao_reserve <= 0 or alpha_reserve <= 0:
            return 0.0
        return math.sqrt(tao_reserve * alpha_reserve)
    
    def calculate_theoretical_impact(self, swap_amount: float, pool_reserve: float) -> float:
        """
        Calculate theoretical price impact for AMM swap.
        
        For constant-product AMM: impact ≈ 2 × (swap_amount / pool_reserve)
        """
        if pool_reserve <= 0:
            return 0.0
        return 2.0 * (abs(swap_amount) / pool_reserve) * 100  # Return as percentage
    
    def detect_swap_event(
        self,
        netuid: int,
        current: MetagraphData,
        cached: CachedPoolState,
        block_number: int,
        timestamp: datetime,
    ) -> Optional[SwapEvent]:
        """
        Detect large pool swap from reserve changes.
        
        Args:
            netuid: Subnet ID
            current: Current metagraph data
            cached: Previously cached pool state
            block_number: Current block number
            timestamp: Event timestamp
        
        Returns:
            SwapEvent if detected, None otherwise
        """
        tao_delta = current.tao_in - cached.tao_reserve
        alpha_delta = current.alpha_in - cached.alpha_reserve
        
        # Check if swap is large enough
        if abs(tao_delta) < self.swap_threshold:
            return None
        
        # Determine swap direction
        if tao_delta > 0:
            direction = SwapDirection.BUY_ALPHA
        else:
            direction = SwapDirection.SELL_ALPHA
        
        # Calculate prices
        price_before = self.calculate_price(cached.tao_reserve, cached.alpha_reserve)
        price_after = self.calculate_price(current.tao_in, current.alpha_in)
        
        # Calculate price impact
        if price_before > 0:
            price_impact_pct = ((price_after - price_before) / price_before) * 100
        else:
            price_impact_pct = 0.0
        
        # Calculate theoretical impact
        theoretical_impact = self.calculate_theoretical_impact(tao_delta, cached.tao_reserve)
        
        # Calculate swap as percentage of pool
        if cached.tao_reserve > 0:
            swap_pct_of_pool = (abs(tao_delta) / cached.tao_reserve) * 100
        else:
            swap_pct_of_pool = 0.0
        
        event = SwapEvent(
            timestamp=timestamp,
            netuid=netuid,
            block_number=block_number,
            tao_delta=tao_delta,
            alpha_delta=alpha_delta,
            swap_tao_amount=abs(tao_delta),
            swap_direction=direction,
            price_before=price_before,
            price_after=price_after,
            price_impact_pct=price_impact_pct,
            theoretical_impact_pct=theoretical_impact,
            pool_tao_before=cached.tao_reserve,
            pool_tao_after=current.tao_in,
            pool_alpha_before=cached.alpha_reserve,
            pool_alpha_after=current.alpha_in,
            swap_pct_of_pool=swap_pct_of_pool,
        )
        
        self._logger.info(
            "Swap event detected",
            netuid=netuid,
            direction=direction.value,
            tao_amount=abs(tao_delta),
            price_impact=price_impact_pct,
        )
        
        return event
    
    def detect_alpha_stake_events(
        self,
        netuid: int,
        current: MetagraphData,
        cached_stakes: Dict[str, CachedValidatorStake],
        block_number: int,
        timestamp: datetime,
        pool_tao_reserve: float,
        pool_alpha_price: float,
    ) -> List[AlphaStakeEvent]:
        """
        Detect alpha stake change events for validators.
        
        Args:
            netuid: Subnet ID
            current: Current metagraph data
            cached_stakes: Previously cached stakes by hotkey
            block_number: Current block number
            timestamp: Event timestamp
            pool_tao_reserve: Current pool TAO reserve (for context)
            pool_alpha_price: Current alpha price (for context)
        
        Returns:
            List of detected AlphaStakeEvent objects
        """
        events = []
        hour_utc = timestamp.hour
        day_of_week = timestamp.weekday()
        
        for idx, hotkey in enumerate(current.hotkeys):
            if idx >= len(current.alpha_stake):
                continue
            
            new_alpha_stake = current.alpha_stake[idx]
            new_tao_stake = current.tao_stake[idx] if idx < len(current.tao_stake) else 0.0
            
            # Get cached stake
            cached = cached_stakes.get(hotkey)
            if cached is None:
                # New validator on this subnet, skip (no delta to calculate)
                continue
            
            # Calculate delta
            alpha_delta = new_alpha_stake - cached.alpha_stake
            tao_delta = new_tao_stake - cached.tao_stake
            
            # Check if change is significant
            if abs(alpha_delta) < self.stake_delta_threshold:
                continue
            
            # Get validator tier info
            validator_info = self.tier_classifier.get_validator(hotkey)
            if validator_info:
                tier = validator_info.tier
                root_stake = validator_info.stake
                stake_share = validator_info.stake_share_pct
            else:
                tier = ValidatorTier.MINOR
                root_stake = new_tao_stake
                stake_share = 0.0
            
            # Calculate percentage change
            if cached.alpha_stake > 0:
                tao_stake_delta_pct = (alpha_delta / cached.alpha_stake) * 100
            else:
                tao_stake_delta_pct = 100.0 if alpha_delta > 0 else 0.0
            
            event = AlphaStakeEvent(
                timestamp=timestamp,
                validator_hotkey=hotkey,
                validator_tier=tier,
                validator_root_stake=root_stake,
                validator_root_stake_share_pct=stake_share,
                netuid=netuid,
                prev_tao_stake=cached.tao_stake,
                prev_alpha_stake=cached.alpha_stake,
                new_tao_stake=new_tao_stake,
                new_alpha_stake=new_alpha_stake,
                tao_stake_delta=tao_delta,
                alpha_stake_delta=alpha_delta,
                tao_stake_delta_pct=tao_stake_delta_pct,
                block_number=block_number,
                pool_tao_reserve=pool_tao_reserve,
                pool_alpha_price=pool_alpha_price,
                hour_utc=hour_utc,
                day_of_week=day_of_week,
            )
            events.append(event)
            
            self._logger.debug(
                "Alpha stake event detected",
                netuid=netuid,
                hotkey=hotkey[:16] + "...",
                tier=tier.name,
                delta=alpha_delta,
            )
        
        if events:
            tier_breakdown = {}
            for e in events:
                tier_name = e.validator_tier.name
                tier_breakdown[tier_name] = tier_breakdown.get(tier_name, 0) + 1
            
            self._logger.info(
                "Alpha stake events detected",
                netuid=netuid,
                count=len(events),
                **tier_breakdown,
            )
        
        return events
    
    def calculate_price_momentum(
        self,
        netuid: int,
        current_price: float,
        price_history: List[PriceHistoryEntry],
        block_number: int,
        timestamp: datetime,
    ) -> Optional[PriceMomentum]:
        """
        Calculate price momentum from history.
        
        Args:
            netuid: Subnet ID
            current_price: Current alpha price
            price_history: Historical prices (newest first)
            block_number: Current block number
            timestamp: Calculation timestamp
        
        Returns:
            PriceMomentum object or None if insufficient history
        """
        # Need at least 60 minutes of history for 1h momentum
        if len(price_history) < 60:
            return None
        
        # Get historical prices (assuming 60s intervals)
        price_5m = price_history[4].price if len(price_history) > 4 else current_price
        price_15m = price_history[14].price if len(price_history) > 14 else current_price
        price_1h = price_history[59].price if len(price_history) > 59 else current_price
        
        # Calculate momentum (percentage change)
        def calc_momentum(old_price: float, new_price: float) -> float:
            if old_price <= 0:
                return 0.0
            return ((new_price - old_price) / old_price) * 100
        
        momentum_5m = calc_momentum(price_5m, current_price)
        momentum_15m = calc_momentum(price_15m, current_price)
        momentum_1h = calc_momentum(price_1h, current_price)
        
        # Determine trend direction
        if momentum_1h > 1.0:
            trend = 1  # Up
        elif momentum_1h < -1.0:
            trend = -1  # Down
        else:
            trend = 0  # Flat
        
        return PriceMomentum(
            timestamp=timestamp,
            netuid=netuid,
            block_number=block_number,
            price_current=current_price,
            price_5m_ago=price_5m,
            price_15m_ago=price_15m,
            price_1h_ago=price_1h,
            momentum_5m=momentum_5m,
            momentum_15m=momentum_15m,
            momentum_1h=momentum_1h,
            trend_direction=trend,
        )
    
    def detect_all(
        self,
        netuid: int,
        current: MetagraphData,
        cached_pool: Optional[CachedPoolState],
        cached_stakes: Dict[str, CachedValidatorStake],
        price_history: List[PriceHistoryEntry],
        block_number: int,
        timestamp: datetime,
        is_warmup: bool = False,
    ) -> DetectionResult:
        """
        Run all event detection for a subnet.
        
        Args:
            netuid: Subnet ID
            current: Current metagraph data
            cached_pool: Previously cached pool state
            cached_stakes: Previously cached validator stakes
            price_history: Historical prices for momentum
            block_number: Current block number
            timestamp: Detection timestamp
            is_warmup: If True, suppress all events
        
        Returns:
            DetectionResult with all detected events and momentum
        """
        result = DetectionResult(
            netuid=netuid,
            swap_event=None,
            alpha_stake_events=[],
            price_momentum=None,
        )
        
        current_price = self.calculate_price(current.tao_in, current.alpha_in)
        
        # Calculate price momentum (always, even during warmup)
        if price_history:
            result.price_momentum = self.calculate_price_momentum(
                netuid=netuid,
                current_price=current_price,
                price_history=price_history,
                block_number=block_number,
                timestamp=timestamp,
            )
        
        # Suppress events during warmup
        if is_warmup:
            self._logger.debug(
                "Event detection suppressed during warmup",
                netuid=netuid,
            )
            return result
        
        # Detect swap event
        if cached_pool is not None:
            result.swap_event = self.detect_swap_event(
                netuid=netuid,
                current=current,
                cached=cached_pool,
                block_number=block_number,
                timestamp=timestamp,
            )
        
        # Detect alpha stake events
        if cached_stakes:
            result.alpha_stake_events = self.detect_alpha_stake_events(
                netuid=netuid,
                current=current,
                cached_stakes=cached_stakes,
                block_number=block_number,
                timestamp=timestamp,
                pool_tao_reserve=current.tao_in,
                pool_alpha_price=current_price,
            )
        
        return result





