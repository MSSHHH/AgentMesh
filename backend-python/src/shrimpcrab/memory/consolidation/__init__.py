"""Claude Code style auto-dream memory consolidation."""

from shrimpcrab.memory.consolidation.dream import DreamRunner
from shrimpcrab.memory.consolidation.planner import DreamPlanner
from shrimpcrab.memory.consolidation.repository import (
    ConsolidationRepository,
)

__all__ = [
    "ConsolidationRepository",
    "DreamPlanner",
    "DreamRunner",
]
