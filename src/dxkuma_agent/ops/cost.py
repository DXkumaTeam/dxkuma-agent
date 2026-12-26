"""成本摘要渲染。"""

from __future__ import annotations

from dxkuma_agent.storage.cost import POOLS, DelegateGeneration, LegacyDispute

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
    delegate_generations: list[DelegateGeneration] | None = None,
    legacy_disputes: list[LegacyDispute] | None = None,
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
                f"- {row['task_id']}：{row['amount']:g} 次 / "
                f"{row['tokens']} tokens / "
                f"缓存读 {row['cache_read']} / 写 {row['cache_creation']}"
            )
    if legacy_disputes:
        lines.append("历史待账争议（余额不可核销，未计入正常结算）：")
        for row in legacy_disputes:
            pending = row.get("pending")
            pending_text = (
                f"待账 {pending[0]}/{pending[1]}/{pending[2]}"
                if pending is not None
                else "待账已无余量"
            )
            if row.get("whole_charge"):
                scope = "整条待账争议"
            elif row.get("event_keys"):
                scope = f"{len(row['event_keys'])} 条事件争议"
            else:
                scope = row.get("charge_key") or "整任务"
            lines.append(
                f"- {row['task_id']}（{row['charge_key'] or '整任务'}，"
                f"{scope}）：{pending_text}；原因 {row.get('reason') or 'legacy'}"
            )
    return "\n".join(lines)
