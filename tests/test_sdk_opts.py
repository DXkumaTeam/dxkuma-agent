from dxkuma_agent.runner.sdk_opts import BASE_EXTRA_ARGS


def test_sdk_sessions_are_not_persisted() -> None:
    # CLI 不落 ~/.claude/projects/*.jsonl；上下文靠 PG，代码也从不 resume。
    assert BASE_EXTRA_ARGS["no-session-persistence"] is None
    assert BASE_EXTRA_ARGS["permission-prompts"] == "none"


def test_sdk_sessions_are_named() -> None:
    # 固定命名后 CLI 跳过自动标题生成，省一次小模型调用。
    assert BASE_EXTRA_ARGS["name"] == "dxkuma"
