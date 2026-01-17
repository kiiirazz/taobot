"""Detection modules for event and signal identification."""

from .tiers import ValidatorTierClassifier
from .events import EventDetector
from .whale import WhaleCoordinationDetector

__all__ = [
    "ValidatorTierClassifier",
    "EventDetector",
    "WhaleCoordinationDetector",
]





