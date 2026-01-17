"""
Validator Tier Classification for dTAO Data Collection System.

Classifies validators based on their ROOT stake share:
- Tier 1 (Whale): >= 0.5% of total ROOT stake
- Tier 2 (Significant): >= 0.05% of total ROOT stake
- Tier 3 (Minor): < 0.05% of total ROOT stake

Thresholds are relative, not absolute, to adapt to network growth.
"""

from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

import structlog

from config import config
from src.models.types import ValidatorTier
from src.collector.sdk_client import RootMetagraphData


logger = structlog.get_logger(__name__)


@dataclass
class ValidatorInfo:
    """Classified validator information."""
    hotkey: str
    stake: float
    stake_share_pct: float
    tier: ValidatorTier
    weights: Dict[int, float]  # netuid -> weight


class ValidatorTierClassifier:
    """
    Classifies validators by their ROOT stake share.
    
    This classifier:
    - Uses relative thresholds (% of total stake)
    - Caches classifications for quick lookups
    - Provides tier-filtered lists for event prioritization
    """
    
    def __init__(self):
        self.config = config.collection
        self._logger = logger.bind(component="tier_classifier")
        self._validators: Dict[str, ValidatorInfo] = {}
        self._total_stake: float = 0.0
        self._last_update_block: int = 0
    
    @property
    def tier_1_threshold(self) -> float:
        """Whale threshold (% of total stake)."""
        return self.config.tier_1_threshold_pct
    
    @property
    def tier_2_threshold(self) -> float:
        """Significant threshold (% of total stake)."""
        return self.config.tier_2_threshold_pct
    
    def classify_stake_share(self, stake_share_pct: float) -> ValidatorTier:
        """
        Classify a validator based on stake share percentage.
        
        Args:
            stake_share_pct: Validator's share of total ROOT stake (0-100)
        
        Returns:
            ValidatorTier enum value
        """
        if stake_share_pct >= self.tier_1_threshold:
            return ValidatorTier.WHALE
        elif stake_share_pct >= self.tier_2_threshold:
            return ValidatorTier.SIGNIFICANT
        else:
            return ValidatorTier.MINOR
    
    def update_from_root_metagraph(self, root_data: RootMetagraphData) -> Dict[str, ValidatorInfo]:
        """
        Update classifications from root metagraph data.
        
        Args:
            root_data: Root metagraph with stakes and W matrix
        
        Returns:
            Dict of {hotkey: ValidatorInfo}
        """
        self._total_stake = sum(root_data.stakes)
        self._last_update_block = root_data.block_number
        self._validators.clear()
        
        if self._total_stake == 0:
            self._logger.warning("Total stake is zero, cannot classify validators")
            return {}
        
        tier_counts = {ValidatorTier.WHALE: 0, ValidatorTier.SIGNIFICANT: 0, ValidatorTier.MINOR: 0}
        
        for idx, (hotkey, stake) in enumerate(zip(root_data.hotkeys, root_data.stakes)):
            stake_share_pct = (stake / self._total_stake) * 100
            tier = self.classify_stake_share(stake_share_pct)
            tier_counts[tier] += 1
            
            # Extract weights for this validator
            weights = {}
            if root_data.W and idx < len(root_data.W):
                validator_weights = root_data.W[idx]
                for subnet_idx, weight in enumerate(validator_weights):
                    if weight > 0 and subnet_idx < len(root_data.netuids):
                        netuid = root_data.netuids[subnet_idx]
                        weights[netuid] = float(weight)
            
            self._validators[hotkey] = ValidatorInfo(
                hotkey=hotkey,
                stake=stake,
                stake_share_pct=stake_share_pct,
                tier=tier,
                weights=weights,
            )
        
        self._logger.info(
            "Validators classified",
            total=len(self._validators),
            whales=tier_counts[ValidatorTier.WHALE],
            significant=tier_counts[ValidatorTier.SIGNIFICANT],
            minor=tier_counts[ValidatorTier.MINOR],
            total_stake=self._total_stake,
        )
        
        return self._validators
    
    def get_validator(self, hotkey: str) -> Optional[ValidatorInfo]:
        """Get validator info by hotkey."""
        return self._validators.get(hotkey)
    
    def get_tier(self, hotkey: str) -> ValidatorTier:
        """Get tier for a validator (returns MINOR if unknown)."""
        validator = self._validators.get(hotkey)
        return validator.tier if validator else ValidatorTier.MINOR
    
    def get_stake_share(self, hotkey: str) -> float:
        """Get stake share for a validator (returns 0 if unknown)."""
        validator = self._validators.get(hotkey)
        return validator.stake_share_pct if validator else 0.0
    
    def get_validators_by_tier(self, tier: ValidatorTier) -> List[ValidatorInfo]:
        """Get all validators of a specific tier."""
        return [v for v in self._validators.values() if v.tier == tier]
    
    def get_whales(self) -> List[ValidatorInfo]:
        """Get all tier-1 (whale) validators."""
        return self.get_validators_by_tier(ValidatorTier.WHALE)
    
    def get_significant(self) -> List[ValidatorInfo]:
        """Get all tier-2 (significant) validators."""
        return self.get_validators_by_tier(ValidatorTier.SIGNIFICANT)
    
    def get_weights_for_subnet(self, netuid: int) -> Dict[str, Tuple[float, ValidatorTier]]:
        """
        Get all validators with weight on a specific subnet.
        
        Returns:
            Dict of {hotkey: (weight, tier)}
        """
        result = {}
        for hotkey, validator in self._validators.items():
            weight = validator.weights.get(netuid, 0)
            if weight > 0:
                result[hotkey] = (weight, validator.tier)
        return result
    
    def get_cache_data(self) -> Dict[str, Dict]:
        """
        Get data suitable for caching in Redis.
        
        Returns:
            Dict of {hotkey: {stake, stake_share_pct, tier}}
        """
        return {
            hotkey: {
                "stake": v.stake,
                "stake_share_pct": v.stake_share_pct,
                "tier": v.tier.value,
            }
            for hotkey, v in self._validators.items()
        }
    
    @property
    def total_stake(self) -> float:
        """Total ROOT stake in the network."""
        return self._total_stake
    
    @property
    def last_update_block(self) -> int:
        """Block number of last classification update."""
        return self._last_update_block





