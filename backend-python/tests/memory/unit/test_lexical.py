from shrimpcrab.memory.retrieval.lexical import (
    normalize_lexical_text,
    normalize_lexical_tokens,
)


def test_lexical_tokens_preserve_exact_terms_and_chinese_bigrams() -> None:
    tokens = normalize_lexical_tokens("PostgreSQL 报错 E_CONN_RESET")

    assert "postgresql" in tokens
    assert "e_conn_reset" in tokens
    assert "报错" in tokens


def test_lexical_tokens_are_stable_unique_and_overlap_chinese_runs() -> None:
    tokens = normalize_lexical_tokens(
        "Cache cache 数据库连接 E_TIMEOUT E_TIMEOUT"
    )

    assert tokens == (
        "cache",
        "数据",
        "据库",
        "库连",
        "连接",
        "e_timeout",
    )
    assert normalize_lexical_text("Cache cache 数据库连接") == (
        "cache 数据 据库 库连 连接"
    )
