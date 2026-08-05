"""Authority thresholds for automatic memory activation."""

from shrimpcrab.memory.domain.models import MemoryType

ACTIVATION_THRESHOLD: dict[MemoryType, int] = {
    "user": 80,
    "project": 60,
    "reference": 70,
    "feedback": 85,
}


def activation_threshold(memory_type: MemoryType) -> int:
    return ACTIVATION_THRESHOLD[memory_type]
