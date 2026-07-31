"""Structured pg_catalog validation for generation-specific ANN indexes."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class GenerationIndexMetadata:
    access_method: str
    expression: str
    predicate: str
    operator_class: str


def load_generation_index_metadata(
    connection: Any, generation: int
) -> GenerationIndexMetadata | None:
    row = connection.execute(
        """
        SELECT access_method.amname AS access_method,
               pg_get_expr(indexes.indexprs, indexes.indrelid, true)
                 AS expression,
               pg_get_expr(indexes.indpred, indexes.indrelid, true)
                 AS predicate,
               operator_class.opcname AS operator_class
        FROM pg_index AS indexes
        JOIN pg_class AS index_relation
          ON index_relation.oid = indexes.indexrelid
        JOIN pg_class AS table_relation
          ON table_relation.oid = indexes.indrelid
        JOIN pg_namespace AS table_namespace
          ON table_namespace.oid = table_relation.relnamespace
        JOIN pg_namespace AS index_namespace
          ON index_namespace.oid = index_relation.relnamespace
        JOIN pg_am AS access_method
          ON access_method.oid = index_relation.relam
        JOIN pg_opclass AS operator_class
          ON operator_class.oid = indexes.indclass[0]
        WHERE table_relation.relname = 'memory_embeddings'
          AND table_namespace.nspname = current_schema()
          AND index_namespace.nspname = current_schema()
          AND index_relation.relname = %s
        """,
        (f"idx_memory_embeddings_g{generation}_hnsw",),
    ).fetchone()
    if row is None:
        return None
    return GenerationIndexMetadata(
        access_method=row[0],
        expression=_normalize_catalog_expression(row[1]),
        predicate=_normalize_catalog_expression(row[2]),
        operator_class=row[3],
    )


def generation_index_matches(
    metadata: GenerationIndexMetadata,
    *,
    generation: int,
    model: str,
    dimension: int,
) -> bool:
    vector_type = "vector" if dimension <= 2_000 else "halfvec"
    operator_class = (
        "vector_cosine_ops"
        if dimension <= 2_000
        else "halfvec_cosine_ops"
    )
    model_literal = model.replace("'", "''")
    expected_predicate = (
        f"generation = {generation} AND model = '{model_literal}'::text "
        f"AND dimension = {dimension}"
    )
    return metadata == GenerationIndexMetadata(
        access_method="hnsw",
        expression=f"embedding::{vector_type}({dimension})",
        predicate=expected_predicate,
        operator_class=operator_class,
    )


def _normalize_catalog_expression(value: str) -> str:
    return " ".join(value.split())
