from types import SimpleNamespace
from typing import Any

from dxkuma_agent.runner import side_llm


def test_only_anthropic_requires_key() -> None:
    assert side_llm.provider_needs_key("anthropic")
    assert not side_llm.provider_needs_key("ollama")
    assert not side_llm.provider_needs_key("openai")


def completion(content: str, tokens: int = 7) -> Any:
    class Fake:
        kwargs: dict[str, Any]

        async def __call__(self, **kwargs: Any) -> Any:
            self.kwargs = kwargs
            return SimpleNamespace(
                choices=[SimpleNamespace(message=SimpleNamespace(content=content))],
                usage=SimpleNamespace(total_tokens=tokens),
            )

    return Fake()


async def test_embed_reports_usage(monkeypatch) -> None:
    from dxkuma_agent.memory.embedding import embed_meter

    async def fake(**kwargs: Any) -> Any:
        return SimpleNamespace(
            data=[SimpleNamespace(embedding=[1.0])],
            usage=SimpleNamespace(prompt_tokens=9),
        )

    monkeypatch.setattr(side_llm, "aembedding", fake)
    emb = side_llm.AnyLlmEmbedder(
        provider="openai", model="m", api_base=None, api_key="k"
    )
    with embed_meter() as meter:
        await emb.embed(["a", "b"])
    assert meter[0] == 9


async def test_analyze_image_builds_blocks(monkeypatch) -> None:
    fake = completion("一张图")
    monkeypatch.setattr(side_llm, "acompletion", fake)
    side = side_llm.AnyLlmSide(
        provider="anthropic", model="m", api_base=None, api_key="k"
    )
    raw = await side.analyze_image("看", "http://x/a.png")
    assert str(raw) == "一张图" and raw.tokens == 7
    content = fake.kwargs["messages"][1]["content"]
    assert content[1] == {"type": "image_url", "image_url": {"url": "http://x/a.png"}}


async def test_describe_passes_model(monkeypatch) -> None:
    fake = completion("描述")
    monkeypatch.setattr(side_llm, "acompletion", fake)
    side = side_llm.AnyLlmSide(
        provider="anthropic", model="base", api_base=None, api_key="k"
    )
    await side.describe("override", url="http://x/a.png")
    assert fake.kwargs["model"] == "override"


async def test_describe_base64_builds_data_uri(monkeypatch) -> None:
    fake = completion("描述")
    monkeypatch.setattr(side_llm, "acompletion", fake)
    side = side_llm.AnyLlmSide(
        provider="anthropic", model="base", api_base=None, api_key="k"
    )
    await side.describe("m", data_base64="AAAA", mime_type="image/jpeg")
    content = fake.kwargs["messages"][1]["content"]
    assert content[1]["image_url"]["url"] == "data:image/jpeg;base64,AAAA"


async def test_embed(monkeypatch) -> None:
    async def fake(**kwargs):
        return SimpleNamespace(data=[SimpleNamespace(embedding=[0.1, 0.2])])

    monkeypatch.setattr(side_llm, "aembedding", fake)
    emb = side_llm.AnyLlmEmbedder(
        provider="openai", model="m", api_base=None, api_key="k"
    )
    assert await emb.embed(["x"]) == [[0.1, 0.2]]


async def test_embed_accepts_plain_list_response(monkeypatch) -> None:
    # 有的 provider（llama.cpp 等）直接返回列表而不是带 .data 的响应对象。
    async def fake(**kwargs):
        return [SimpleNamespace(embedding=[0.3])]

    monkeypatch.setattr(side_llm, "aembedding", fake)
    emb = side_llm.AnyLlmEmbedder(
        provider="openai", model="m", api_base=None, api_key="k"
    )
    assert await emb.embed(["x"]) == [[0.3]]


async def test_embed_normalizes_base_url_to_v1(monkeypatch) -> None:
    calls: list[dict[str, Any]] = []

    async def fake(**kwargs):
        calls.append(kwargs)
        return SimpleNamespace(data=[SimpleNamespace(embedding=[0.1])])

    monkeypatch.setattr(side_llm, "aembedding", fake)
    emb = side_llm.AnyLlmEmbedder(
        provider="openai", model="m", api_base="http://host:8080", api_key="k"
    )
    await emb.embed(["x"])
    assert calls[-1]["api_base"] == "http://host:8080/v1"
    kept = side_llm.AnyLlmEmbedder(
        provider="openai", model="m", api_base="http://host:8080/api/v1", api_key="k"
    )
    await kept.embed(["x"])
    assert calls[-1]["api_base"] == "http://host:8080/api/v1"


async def test_side_normalizes_base_url_to_v1(monkeypatch) -> None:
    fake = completion("ok")
    monkeypatch.setattr(side_llm, "acompletion", fake)
    side = side_llm.AnyLlmSide(
        provider="openai", model="m", api_base="http://host:8080/", api_key="k"
    )
    await side.analyze("x")
    assert fake.kwargs["api_base"] == "http://host:8080/v1"
