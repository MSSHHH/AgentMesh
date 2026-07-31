from __future__ import annotations

import pytest

from shrimpcrab.memory.embedding_indexes import (
    GenerationIndexMetadata,
    generation_index_matches,
)


@pytest.mark.parametrize(
    "metadata",
    [
        GenerationIndexMetadata(
            access_method="hnsw",
            expression="embedding::vector(3)",
            predicate=(
                "generation = 2 AND model = 'foobar'::text "
                "AND dimension = 3"
            ),
            operator_class="vector_cosine_ops",
        ),
        GenerationIndexMetadata(
            access_method="hnsw",
            expression="embedding::halfvec(3)",
            predicate=(
                "generation = 2 AND model = 'foo'::text "
                "AND dimension = 3"
            ),
            operator_class="halfvec_cosine_ops",
        ),
        GenerationIndexMetadata(
            access_method="hnsw",
            expression="embedding::vector(4)",
            predicate=(
                "generation = 2 AND model = 'foo'::text "
                "AND dimension = 4"
            ),
            operator_class="vector_cosine_ops",
        ),
        GenerationIndexMetadata(
            access_method="hnsw",
            expression="embedding::vector(3)",
            predicate=(
                "generation = 3 AND model = 'foo'::text "
                "AND dimension = 3"
            ),
            operator_class="vector_cosine_ops",
        ),
        GenerationIndexMetadata(
            access_method="hnsw",
            expression="embedding::vector(3)",
            predicate=(
                "generation = 2 AND model = 'foo'::text "
                "AND dimension = 3"
            ),
            operator_class="vector_l2_ops",
        ),
    ],
)
def test_generation_index_match_rejects_every_metadata_mutation(
    metadata: GenerationIndexMetadata,
) -> None:
    assert not generation_index_matches(
        metadata,
        generation=2,
        model="foo",
        dimension=3,
    )


def test_generation_index_match_accepts_exact_vector_metadata() -> None:
    metadata = GenerationIndexMetadata(
        access_method="hnsw",
        expression="embedding::vector(3)",
        predicate=(
            "generation = 2 AND model = 'foo'::text AND dimension = 3"
        ),
        operator_class="vector_cosine_ops",
    )

    assert generation_index_matches(
        metadata,
        generation=2,
        model="foo",
        dimension=3,
    )


def test_generation_index_match_accepts_exact_halfvec_metadata() -> None:
    metadata = GenerationIndexMetadata(
        access_method="hnsw",
        expression="embedding::halfvec(3000)",
        predicate=(
            "generation = 7 AND model = 'large'::text "
            "AND dimension = 3000"
        ),
        operator_class="halfvec_cosine_ops",
    )

    assert generation_index_matches(
        metadata,
        generation=7,
        model="large",
        dimension=3_000,
    )
