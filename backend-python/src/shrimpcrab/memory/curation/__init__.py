"""Evidence-grounded extraction adapters used by the Curator worker."""

from shrimpcrab.memory.curation.embedding import (
    DeterministicEmbeddingProvider,
    EmbeddingProvider,
    OpenAICompatibleEmbeddingProvider,
)
from shrimpcrab.memory.curation.extractor import CandidateExtractor
from shrimpcrab.memory.curation.langmem_adapter import LangMemCandidateExtractor
from shrimpcrab.memory.curation.source_client import SourceClient, SourceContent

__all__ = [
    "CandidateExtractor",
    "DeterministicEmbeddingProvider",
    "EmbeddingProvider",
    "LangMemCandidateExtractor",
    "OpenAICompatibleEmbeddingProvider",
    "SourceClient",
    "SourceContent",
]
