"""
Whale Coordination Detection for dTAO Data Collection System.

Detects when multiple tier-1 validators move in the same direction
within a short time window, which may indicate coordinated activity.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Dict, List, Optional
import hashlib

import structlog

from src.models.types import (
    AlphaStakeEvent,
    WhaleCoordinationEvent,
    ValidatorTier,
)


logger = structlog.get_logger(__name__)


@dataclass
class RecentWhaleMove:
    """Tracks a recent whale movement for coordination detection."""
    hotkey: str
    netuid: int
    timestamp: datetime
    delta: float
    delta_pct: float
    direction: str  # 'accumulate' or 'distribute'


class WhaleCoordinationDetector:
    """
    Detects coordinated whale activity.
    
    A coordination event is triggered when:
    - Multiple tier-1 validators (whales) move in same direction
    - Movements occur within a configurable time window
    - Confidence score based on alignment strength
    """
    
    # Configuration
    MIN_WHALES_FOR_COORDINATION = 2
    COORDINATION_WINDOW_MINUTES = 30
    MIN_CONFIDENCE_SCORE = 0.6
    
    def __init__(self):
        self._logger = logger.bind(component="whale_coordination")
        # Track recent whale moves by netuid
        self._recent_moves: Dict[int, List[RecentWhaleMove]] = {}
    
    def _get_direction(self, delta: float) -> str:
        """Determine movement direction from delta."""
        return "accumulate" if delta > 0 else "distribute"
    
    def _cleanup_old_moves(self, netuid: int, current_time: datetime) -> None:
        """Remove moves older than the coordination window."""
        if netuid not in self._recent_moves:
            return
        
        cutoff = current_time - timedelta(minutes=self.COORDINATION_WINDOW_MINUTES)
        self._recent_moves[netuid] = [
            m for m in self._recent_moves[netuid]
            if m.timestamp >= cutoff
        ]
    
    def _calculate_confidence(self, moves: List[RecentWhaleMove]) -> float:
        """
        Calculate confidence score for coordination.
        
        Factors:
        - Number of whales (more = higher confidence)
        - Alignment of direction (all same = 1.0)
        - Magnitude of moves
        """
        if not moves:
            return 0.0
        
        # Direction alignment
        directions = [m.direction for m in moves]
        dominant_direction = max(set(directions), key=directions.count)
        alignment = directions.count(dominant_direction) / len(directions)
        
        # Number factor (2 whales = 0.6, 3 = 0.8, 4+ = 1.0)
        num_factor = min(1.0, 0.4 + (len(moves) - 1) * 0.2)
        
        # Combine factors
        confidence = alignment * num_factor
        
        return round(confidence, 3)
    
    def process_stake_event(
        self,
        event: AlphaStakeEvent,
    ) -> Optional[WhaleCoordinationEvent]:
        """
        Process an alpha stake event and check for coordination.
        
        Args:
            event: The alpha stake event to process
        
        Returns:
            WhaleCoordinationEvent if coordination detected, None otherwise
        """
        # Only track whale movements
        if event.validator_tier != ValidatorTier.WHALE:
            return None
        
        netuid = event.netuid
        
        # Initialize tracking for this subnet
        if netuid not in self._recent_moves:
            self._recent_moves[netuid] = []
        
        # Cleanup old moves
        self._cleanup_old_moves(netuid, event.timestamp)
        
        # Create move record
        move = RecentWhaleMove(
            hotkey=event.validator_hotkey,
            netuid=netuid,
            timestamp=event.timestamp,
            delta=event.alpha_stake_delta,
            delta_pct=event.tao_stake_delta_pct,
            direction=self._get_direction(event.alpha_stake_delta),
        )
        
        # Add to tracking (avoid duplicates from same hotkey)
        self._recent_moves[netuid] = [
            m for m in self._recent_moves[netuid]
            if m.hotkey != move.hotkey
        ]
        self._recent_moves[netuid].append(move)
        
        # Check for coordination
        moves = self._recent_moves[netuid]
        
        # Need minimum whales
        if len(moves) < self.MIN_WHALES_FOR_COORDINATION:
            return None
        
        # Group by direction
        accumulate_moves = [m for m in moves if m.direction == "accumulate"]
        distribute_moves = [m for m in moves if m.direction == "distribute"]
        
        # Check if either direction has enough coordination
        coord_moves = None
        coord_type = None
        
        if len(accumulate_moves) >= self.MIN_WHALES_FOR_COORDINATION:
            coord_moves = accumulate_moves
            coord_type = "accumulate"
        elif len(distribute_moves) >= self.MIN_WHALES_FOR_COORDINATION:
            coord_moves = distribute_moves
            coord_type = "distribute"
        
        if not coord_moves:
            return None
        
        # Calculate confidence
        confidence = self._calculate_confidence(coord_moves)
        
        if confidence < self.MIN_CONFIDENCE_SCORE:
            return None
        
        # Calculate aggregate metrics
        total_stake_moved = sum(abs(m.delta) for m in coord_moves)
        average_move_pct = sum(abs(m.delta_pct) for m in coord_moves) / len(coord_moves)
        whale_hotkeys = [m.hotkey for m in coord_moves]
        
        coordination_event = WhaleCoordinationEvent(
            timestamp=event.timestamp,
            netuid=netuid,
            block_number=event.block_number,
            coordination_type=coord_type,
            whale_count=len(coord_moves),
            total_stake_moved=total_stake_moved,
            average_move_pct=average_move_pct,
            whale_hotkeys=whale_hotkeys,
            confidence_score=confidence,
            hour_utc=event.hour_utc,
            day_of_week=event.day_of_week,
        )
        
        self._logger.info(
            "Whale coordination detected",
            netuid=netuid,
            type=coord_type,
            whale_count=len(coord_moves),
            confidence=confidence,
            total_moved=total_stake_moved,
        )
        
        # Clear the coordination to avoid duplicate events
        if coord_type == "accumulate":
            self._recent_moves[netuid] = distribute_moves
        else:
            self._recent_moves[netuid] = accumulate_moves
        
        return coordination_event
    
    def process_stake_events(
        self,
        events: List[AlphaStakeEvent],
    ) -> List[WhaleCoordinationEvent]:
        """
        Process multiple stake events and detect coordinations.
        
        Args:
            events: List of alpha stake events to process
        
        Returns:
            List of detected coordination events
        """
        coordination_events = []
        
        for event in events:
            coord_event = self.process_stake_event(event)
            if coord_event:
                coordination_events.append(coord_event)
        
        return coordination_events
    
    def get_recent_whale_activity(self, netuid: int) -> List[RecentWhaleMove]:
        """Get recent whale moves for a subnet (for monitoring)."""
        return self._recent_moves.get(netuid, [])
    
    def clear_subnet(self, netuid: int) -> None:
        """Clear tracking for a subnet (for gap recovery)."""
        if netuid in self._recent_moves:
            del self._recent_moves[netuid]
    
    def clear_all(self) -> None:
        """Clear all tracking (for extended gap recovery)."""
        self._recent_moves.clear()





