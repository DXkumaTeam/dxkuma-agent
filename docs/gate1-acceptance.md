# 门 1 验收：反应式回合

日期：2026-12-07。范围与结果记录；未完成项列出。

## 范围

入口归一化 → 防抖 → 最小闸（零 LLM）→ 回合 → 进程内 `reply`/`commit_memory` →
commit 校验 → 批量 embedding（≤16）→ archive；墙钟中断、Stop commit 闸、崩溃恢复。

## 证据

| 项                       | 命令                                                  | 结果                                                |
| ------------------------ | ----------------------------------------------------- | --------------------------------------------------- |
| 单测                     | `uv run pytest -m "not contract and not integration"` | 58 passed                                           |
| 集成（真 PG 19／Qdrant） | `uv run pytest -m integration`                        | 4 passed（含 embed→Qdrant 检索、PG 崩溃演练）       |
| 契约（真 claude）        | `uv run pytest -m contract`                           | 11 passed（含真执行器 reply→commit→归档、墙钟降级） |
| 静态                     | `uv run ruff check .`                                 | 通过                                                |

## 已定行为

- 最小闸：自身/重复/空批；私聊直过；群聊仅 @、引用已发消息或文本包含 `DXKUMA_BOT_NAMES` 中的机器人名字（默认 `迪拉熊`）。
- 发送前预留（at-most-once），失败释放；commit 必须覆盖本轮全部 `message_id`。
- Stop 钩子在脏状态时最多拦两次，仍未 commit 则降级；墙钟到点 interrupt 并降级。
- crash 后启动恢复：悬挂回合标 failed、写 `ingest_job` 注记，下回合注入失败提示。
- embed 失败只降级不阻塞归档；未配置 `DXKUMA_EMBEDDING_URL` 时空过。

## 未完成

- 真实 QQ 冒烟（与门 0 同一开放项）。
- 真实 embedding 服务未接入验证（any-llm `aembedding` 实现已就绪，本机无可用 embedding 模型）。

## 复核（2026-12-08）

- 当前证据：单测 264 passed、集成 7 passed、契约 15 passed（1 skip、1 xfail）；
  `ruff check`、`ruff format --check`、`ty check .` 全绿；pytest 统一用 `uv run python -m pytest`。
- 开发/单测默认后端已改 SQLite + sqlite-vec（ADR-0033）；本门真实 PG/Qdrant 路径由集成套件保留。
- 未完成项不变：真实 QQ、真实 embedding。
- 2026-12-08 补 ADR-0012 自发消息控制切片：`reply` 返回 handle，新增
  `self_recall`/`edit`/`like_profile` 工具、撤回窗口与动作速率预算、decision/审计留痕；
  `edit` 无原生能力时撤回重发。`reply` 仍同步等发送完成，pre-send outbox 改写未做（见 ADR-0012 更新节）。
- 2026-12-08 补 ADR-0009 记忆切片：`occurred_at` 支持中文相对时间解析（“上周三”→具体日期）、
  tentative 独立日期自动晋升、archive 分条向量召回注入“更早的对话原文”、
  event/archive 漏 embedding 的后台补扫；顺带修掉召回误把 chat key 当 Qdrant collection 的 bug。
- 2026-12-09 补 ADR-0003 egress inline 标签：`@all`/`@user`/`@face` 走适配器 registry，
  `reply` schema 按注册动态提示，未注册与渲染失败整体剔除。

## 复核（2026-12-09，TTS 语音出口）

- 落地 ADR-0011 §6 与其 2026-08-18 更新：引擎无关 `TtsEngine` 协议（voices/synthesize），
  默认实现 `AnyLlmTts` 走 any-llm `aspeech`，不打包引擎；未设 `DXKUMA_TTS_MODEL` 即无此工具。
- `send_voice` 工具仅在 TTS 已配置且 sender 有 `send_voice` 时注册；文本按
  `DXKUMA_TTS_MAX_CHARS` 截断，音色取自 `DXKUMA_TTS_VOICES` 目录（未知名回默认）。
- 合成后无论送达与否按字符数计 `tts` 成本池（ADR-0013 不回滚）；池上限
  `DXKUMA_COST_CAP_TTS` 命中拒绝并写 `cost_rejected`，成功写 `tts_sent` 审计。
- OneBot 11 发 `record` 段（base64），能力位 `voice=true`；`send_voice` 计入 LAYER2 白名单与
  免实质轮工具。默认输出 silk：向 provider 要 PCM 后经 `pilk`（24k/tencent 头）转码，
  `DXKUMA_TTS_FORMAT` 可改 mp3/wav/opus passthrough。覆盖：`tests/test_tts.py`、
  `tests/test_adapter.py::test_onebot11_sender_voice`、
  `tests/contract/test_contract_round.py::test_send_voice_then_commit`（假引擎，验模型触发/计费/审计）。
- 语音输入先过 `runner/speech.py` 人格侧格式化：`【…】`心理独白与`（…）`动作表情不读，
  `DXKUMA_SPEECH_FIXES` 替换表（默认 `mai→mai1`、`滴蜡熊→迪拉熊`，ASCII 键词边界；
  坏条目 fail-fast）修读音/错写；只改合成文本，显示默认原样（`DXKUMA_SPEECH_DISPLAY=raw`），
  `strip` 时 `reply`/`edit` 也剔括号语义、保留原文，计费标签仍用原文。
  覆盖：`tests/test_speech.py`、`tests/test_executor_relations.py::test_speech_display_strip_formats_reply`。
- 顺带修启动恢复自锁：`recover_stale` 原先在单个 session 事务里调用会另开 session 的
  enqueue/audit，SQLite 文件库下自锁；改为逐行短会话。
  覆盖：`tests/test_storage.py::test_recover_stale_file_db_no_self_lock`。
