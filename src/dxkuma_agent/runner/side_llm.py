"""无上下文/记忆的旁路 LLM 与 embedding（any-llm 直连 provider）。"""

from __future__ import annotations

from typing import Any, cast
from urllib.parse import urlsplit

from any_llm import acompletion, aembedding
from any_llm.types.completion import ChatCompletion

from dxkuma_agent.memory.embedding import report_tokens
from dxkuma_agent.runner.sdk_text import RunText

SIDE_SYSTEM = "你是离线批处理器，只按用户要求输出。"


def provider_needs_key(provider: str) -> bool:
    """Anthropic 必须显式给 key；本地/自带环境凭据的 provider 可为空。"""
    return provider == "anthropic"


def _normalize_api_base(provider: str, api_base: str | None) -> str | None:
    """OpenAI 兼容 provider 的 base_url 缺路径时补 ``/v1``。

    端点写成 ``http://host:8080`` 时 SDK 会请求 ``/embeddings``；llama.cpp 在该路径
    返回原生列表，openai SDK 解析时抛 AttributeError。用户显式给了路径则不动。
    """
    if not api_base or provider.lower() not in {"openai", "llamacpp"}:
        return api_base
    if urlsplit(api_base).path in ("", "/"):
        return api_base.rstrip("/") + "/v1"
    return api_base


class AnyLlmSide:
    """一次调用、无工具、无记忆；主回合仍由 Claude Agent SDK 驱动。"""

    def __init__(
        self,
        *,
        provider: str,
        model: str,
        api_base: str | None,
        api_key: str | None,
        timeout: float = 90.0,
        max_tokens: int = 1024,
    ) -> None:
        self._provider = provider
        self._model = model
        self._api_base = _normalize_api_base(provider, api_base)
        self._api_key = api_key
        self._timeout = timeout
        self._max_tokens = max_tokens

    async def _ask(
        self, content: str | list[dict[str, Any]], model: str | None = None
    ) -> RunText:
        response = cast(
            "ChatCompletion",
            await acompletion(
                model=model or self._model,
                provider=self._provider,
                api_base=self._api_base,
                api_key=self._api_key,
                messages=[
                    {"role": "system", "content": SIDE_SYSTEM},
                    {"role": "user", "content": content},
                ],
                max_tokens=self._max_tokens,
                timeout=self._timeout,
                stream=False,
            ),
        )
        text = response.choices[0].message.content or ""
        usage = response.usage
        tokens = getattr(usage, "total_tokens", 0) if usage else 0
        return RunText(str(text), int(tokens or 0))

    async def analyze(self, prompt: str) -> RunText:
        return await self._ask(prompt)

    async def judge(self, prompt: str) -> RunText:
        return await self._ask(prompt)

    async def analyze_image(
        self,
        prompt: str,
        url: str | None = None,
        *,
        data_base64: str | None = None,
        mime_type: str | None = None,
    ) -> RunText:
        ref = _image_ref(url, data_base64, mime_type)
        return await self._ask(_image_blocks(prompt, ref))

    async def describe(
        self,
        model: str,
        *,
        url: str | None = None,
        data_base64: str | None = None,
        mime_type: str | None = None,
    ) -> RunText:
        prompt = "客观描述下面这张图，一两句中文，不要寒暄。"
        ref = _image_ref(url, data_base64, mime_type)
        return await self._ask(_image_blocks(prompt, ref), model=model)


def _image_ref(url: str | None, data_base64: str | None, mime_type: str | None) -> str:
    if data_base64:
        return f"data:{mime_type or 'image/png'};base64,{data_base64}"
    if url:
        return url
    raise ValueError("图片需要 url 或 data_base64")


def _image_blocks(prompt: str, url: str) -> list[dict[str, Any]]:
    return [
        {"type": "text", "text": prompt},
        {"type": "image_url", "image_url": {"url": url}},
    ]


class AnyLlmEmbedder:
    def __init__(
        self,
        *,
        provider: str,
        model: str,
        api_base: str | None,
        api_key: str | None,
    ) -> None:
        self._provider = provider
        self._model = model
        self._api_base = _normalize_api_base(provider, api_base)
        self._api_key = api_key

    async def embed(self, texts: list[str]) -> list[list[float]]:
        response = await aembedding(
            model=self._model,
            provider=self._provider,
            api_base=self._api_base,
            api_key=self._api_key,
            inputs=texts,
        )
        usage = getattr(response, "usage", None)
        tokens = getattr(usage, "prompt_tokens", 0) or getattr(usage, "total_tokens", 0)
        if isinstance(tokens, int):
            report_tokens(tokens)
        # 各 provider 返回形状不一：可能是带 .data 的响应，也可能直接是列表。
        data: Any = getattr(response, "data", response)
        vectors: list[list[float]] = []
        for item in data:
            vector: Any = getattr(item, "embedding", item)
            vectors.append(list(vector))
        return vectors
