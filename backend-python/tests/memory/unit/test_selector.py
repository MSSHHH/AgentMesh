from __future__ import annotations

import asyncio

import pytest

from shrimpcrab.memory.retrieval.selector import (
    LLMRelevanceSelector,
    SelectorCandidate,
    _extract_json_object,
    _parse_selected_ids,
    selector_from_settings,
)


class FakeModel:
    def __init__(self, response: object, *, error: Exception | None = None) -> None:
        self.response = response
        self.error = error

    async def ainvoke(self, messages):
        if self.error is not None:
            raise self.error
        return _Message(self.response)


class _Message:
    def __init__(self, content: object) -> None:
        self.content = content


def make_selector(response: object, *, error: Exception | None = None):
    selector = LLMRelevanceSelector(
        model="test-model",
        base_url="https://llm.invalid/v1",
        api_key="test-key",
        timeout_seconds=1.0,
    )
    selector._model = FakeModel(response, error=error)
    return selector


CANDIDATES = (
    SelectorCandidate(
        version_id="v1",
        type="project",
        topic_key="database.engine",
        description="the project uses PostgreSQL",
    ),
    SelectorCandidate(
        version_id="v2",
        type="reference",
        topic_key="external.api",
        description="external payments API",
    ),
)


def test_selector_requires_model_and_credentials() -> None:
    with pytest.raises(ValueError):
        LLMRelevanceSelector(
            model="",
            base_url="https://llm.invalid/v1",
            api_key="key",
        )


def test_selector_from_settings_disabled_returns_none() -> None:
    class SettingsStub:
        selector_enabled = False

    assert selector_from_settings(SettingsStub()) is None


def test_selector_from_settings_falls_back_to_curator_credentials() -> None:
    class SettingsStub:
        selector_enabled = True
        selector_model = ""
        selector_base_url = ""
        selector_api_key = ""
        selector_timeout_seconds = 2.0
        curator_model = "deepseek-chat"
        curator_base_url = "https://api.deepseek.com"
        curator_api_key = "sk-test"

        def selector_runtime(self):
            return (
                self.selector_model or self.curator_model,
                self.selector_base_url or self.curator_base_url,
                self.selector_api_key or self.curator_api_key,
            )

    selector = selector_from_settings(SettingsStub())

    assert selector is not None
    assert selector._model.model_name == "deepseek-chat"


@pytest.mark.asyncio
async def test_selector_returns_validated_selected_ids() -> None:
    selector = make_selector(
        '{"selectedVersionIds": ["v1", "not-a-candidate"]}'
    )

    selected = await selector.select(
        query="which database is used?",
        candidates=CANDIDATES,
        max_selected=5,
    )

    assert selected == ("v1",)


@pytest.mark.asyncio
async def test_selector_fails_open_to_all_candidates() -> None:
    selector = make_selector(None, error=RuntimeError("provider down"))

    selected = await selector.select(
        query="which database is used?",
        candidates=CANDIDATES,
        max_selected=5,
    )

    assert selected == ("v1", "v2")


@pytest.mark.asyncio
async def test_selector_empty_response_selects_nothing() -> None:
    selector = make_selector("not json at all")

    selected = await selector.select(
        query="which database is used?",
        candidates=CANDIDATES,
        max_selected=5,
    )

    assert selected == ()


def test_extract_json_object_handles_code_fence() -> None:
    payload = _extract_json_object(
        '```json\n{"selectedVersionIds": ["v1"]}\n```'
    )
    assert payload == {"selectedVersionIds": ["v1"]}


def test_parse_selected_ids_accepts_plural_shapes() -> None:
    assert _parse_selected_ids('{"selected_version_ids": ["v1"]}') == ["v1"]
    assert _parse_selected_ids('["v1", "v2"]') == ["v1", "v2"]
    assert _parse_selected_ids("{}") == []


def test_selector_timeout_bounds_fail_open() -> None:
    selector = make_selector("slow")

    async def slow_select() -> tuple[str, ...]:
        async def never() -> None:
            await asyncio.sleep(10)

        original = selector._model

        class SlowModel:
            async def ainvoke(self, messages):
                await never()

        selector._model = SlowModel()
        try:
            return await selector.select(
                query="q",
                candidates=CANDIDATES,
                max_selected=5,
            )
        finally:
            selector._model = original

    selected = asyncio.run(slow_select())
    assert selected == ("v1", "v2")
