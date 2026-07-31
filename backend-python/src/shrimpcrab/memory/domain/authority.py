"""Authority thresholds for automatic memory activation."""

from shrimpcrab.memory.domain.models import MemoryType

ACTIVATION_THRESHOLD: dict[MemoryType, int] = {
    "semantic": 60,
    "episodic": 90,
    "procedural": 80,
}


def activation_threshold(memory_type: MemoryType) -> int:
    return ACTIVATION_THRESHOLD[memory_type]
