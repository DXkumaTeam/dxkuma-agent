"""成本摘要渲染。"""

from __future__ import annotations

from dxkuma_agent.storage.cost import POOLS

LABELS = {
    "reply": "回复",
    "proactive": "主动",
    "reflection": "反思",
    "multimodal": "多模态",
    "embedding": "向量",
    "delegate": "委托",
    "tts": "语音",
}


def render(
    summary: dict[str, float],
    caps: dict[str, int],
    month: dict[str, float] | None = None,
    tokens: dict[str, int] | None = None,
    cache: tuple[int, int, int] | None = None,
    delegate_generations: list[dict[str, object]] | None = None,
) -> str:
    tokens = tokens or {}
    lines = ["今日各池用量（次 / tokens）："]
    for pool in POOLS:
        used = int(summary.get(pool, 0))
        cap = caps.get(pool, 0)
        suffix = f" / 上限 {cap}" if cap > 0 else "（无上限）"
        lines.append(
            f"- {LABELS[pool]}：{used} / {int(tokens.get(pool, 0))} tokens{suffix}"
        )
    if cache is not None:
        uncached, read, creation = cache
        prompt = uncached + read + creation
        ratio = read / prompt if prompt else 0.0
        lines.append(
            f"今日 prompt cache：读 {read} / 写 {creation} / 未缓存 {uncached}，"
            f"命中率 {ratio:.1%}"
        )
    if month is not None:
        lines.append("近 30 天各池用量（次）：")
        for pool in POOLS:
            lines.append(f"- {LABELS[pool]}：{int(month.get(pool, 0))}")
    if delegate_generations:
        lines.append("今日委托执行代次用量：")
        for row in delegate_generations:
            lines.append(
                f"- {row['task_id']}：{float(row.get('amount', 0) or 0):g} 次 / "
                f"{int(row.get('tokens', 0) or 0)} tokens / "
                f"缓存读 {int(row.get('cache_read', 0) or 0)} / "
                f"写 {int(row.get('cache_creation', 0) or 0)}"
            )
    return "\n".join(lines)
