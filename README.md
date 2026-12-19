# dxkuma-agent

以旧规格重建的 nonebot2 harness，Claude Agent SDK 的回合为运行底物。

- **设计**：[`docs/design.md`](docs/design.md)（验收基准）
- **ADR**：[`docs/adr/README.md`](docs/adr/README.md)（保留 16／改形 13／重写 1／作废 2／新增 3）
- **可执行契约（reef）**：[`docs/contract-cli.md`](docs/contract-cli.md)
- **状态**：门 0–6 验收记录见 [`docs/gate0-acceptance.md`](docs/gate0-acceptance.md) 起各文件（门 6 进行中，真机 QQ 待接入）
- **未实现留痕**：[`docs/gaps.md`](docs/gaps.md)（ADR 未实现标记的核实清单）
- **标定**：[`docs/calibration-playbook.md`](docs/calibration-playbook.md)（门控/情感参数回放标定流程）

## 开发

```bash
uv sync
uv run pytest -m "not contract and not integration"
uv run ruff check .
uv run ty check .
```

- 真机冒烟：按 [`docs/smoke-real-platform.md`](docs/smoke-real-platform.md) 执行；入口
  `uv run python bot.py`（OneBot 11 反向 WS `/onebot/v11/ws`；HTTP 上报签名用
  `ONEBOT_V11_SECRET`）。
- 契约：需真实 `claude` 与鉴权，`uv run pytest -m contract`；旁路用例另需 `DXKUMA_SIDE_MODEL`，
  embedding 契约另需 `DXKUMA_EMBEDDING_URL`/`KEY`，视觉网关不支持时 xfail。
- 检索回归：`uv run python scripts/eval_retrieval.py`（recall@3/MRR，低于门槛退出 1；
  样例在 `tests/eval/retrieval_cases.json`，不含 embedding 语义质量）。
- 集成：仍用真实 Postgres／Qdrant（`DXKUMA_ENV=prod`）；`DXKUMA_TEST_PG_DSN`、
  `DXKUMA_TEST_QDRANT_URL` 指向测试实例后 `uv run python -m pytest -m integration`。CI 起服务跑。

## 容器

镜像发布到 GHCR（`ghcr.io/dxkumateam/dxkuma-agent`，main／tag／手动触发构建，PR 只构建冒烟）。
包默认私有，直接拉取前先 `docker login ghcr.io`；下面的 compose 在本地构建，无需拉包。镜像内置
`claude` 原生二进制、以非 root `dxkuma` 运行、默认 `DXKUMA_ENV=prod`；入口在启动前执行
`alembic upgrade head`（多副本时除一个外设 `DXKUMA_SKIP_MIGRATE=1`），数据卷 `/app/data`。

```bash
cp .env.example .env   # 至少填 ONEBOT_V11_ACCESS_TOKEN、ANTHROPIC_AUTH_TOKEN
docker compose up -d --build
```

compose 默认连接 `.env` 里的已有 PG/Qdrant；`--profile bundled` 才一并起 Postgres 19 与 Qdrant
1.20.3。主机禁非特权 userns 时叠加 `docker-compose.userns.yml`。生产单独跑镜像时须提供 `DXKUMA_PG_DSN`（`postgresql+asyncpg://`）与
`DXKUMA_QDRANT_URL`（开鉴权另配 `DXKUMA_QDRANT_KEY`），并把 `PORT` 暴露给 OneBot 反向 WS。
远程生产（拉 GHCR 镜像、试运行闸门、备份/回滚）见 [`docs/deploy-production.md`](docs/deploy-production.md)。

## 环境

- Python 3.15
- 存储：`DXKUMA_ENV` 默认 `dev`——结构化库用 `data/dxkuma.db`（SQLite，启动自动建表），向量用
  `data/dxkuma-vec.db`（sqlite-vec）；`DXKUMA_ENV=prod` 强制 `DXKUMA_PG_DSN` 为 PostgreSQL 且必须设
  `DXKUMA_QDRANT_URL`（开鉴权时配 `DXKUMA_QDRANT_KEY`）。dev 下也可显式设 `DXKUMA_PG_DSN`／`DXKUMA_QDRANT_URL` 单独切回外部服务；
  `DXKUMA_VEC_DB_PATH` 可改本地向量库路径。SQLite 依赖在 dev 组。
- 会话隔离：`DXKUMA_WORKSPACE_ROOT`（默认 `data/workspaces`）下每 chat 一个 cwd，
  沙盒写入边界跟随；`DXKUMA_WORKSPACE_ISOLATION=0` 回退进程 cwd；`/forget` 删目录、
  30 天清理按 mtime prune（ADR-0035）。
- `DXKUMA_CC_BIN` 指向可执行文件（默认 `claude`）
- 运行时 `ANTHROPIC_BASE_URL`／`apiKeyHelper`
- embedding（any-llm）：`DXKUMA_EMBEDDING_URL`（api_base；未设则 embed 阶段空过；
  `openai`/`llamacpp` 兼容端点若只写到端口、没带路径，自动补 `/v1`）、
  `DXKUMA_EMBEDDING_PROVIDER`（默认 openai）、`DXKUMA_EMBEDDING_MODEL`、
  `DXKUMA_EMBEDDING_API_KEY`、`DXKUMA_EMBEDDING_DIM`（建库冻结；同维度换 `DXKUMA_EMBEDDING_MODEL`
  由补扫按行内模型标记滚动重嵌，维度变了仍要重建 collection）
- 无上下文/记忆旁路（any-llm）：`DXKUMA_SIDE_PROVIDER`（默认 anthropic）、`DXKUMA_SIDE_MODEL`、
  `DXKUMA_SIDE_API_BASE`（默认取 `ANTHROPIC_BASE_URL`）、`DXKUMA_SIDE_API_KEY`
  （默认取 `ANTHROPIC_AUTH_TOKEN`/`CC_ANTHROPIC_AUTH_TOKEN`）、`DXKUMA_SIDE_TIMEOUT`；
  用于 embedding、媒体描述、贴纸识别、反思/漂移判断，主回合仍由 Claude Agent SDK 驱动。
- TTS（可选，不打包引擎）：`DXKUMA_TTS_MODEL` 为启用开关；`DXKUMA_TTS_PROVIDER`（默认 openai）、
  `DXKUMA_TTS_API_BASE/API_KEY`（默认取 side）、`DXKUMA_TTS_VOICE`（默认音色）、
  `DXKUMA_TTS_VOICES` JSON 目录、`DXKUMA_TTS_FORMAT`（默认 silk，QQ 兼容；可 mp3/wav/opus）、`DXKUMA_TTS_MAX_CHARS`（默认 300）、
  `DXKUMA_COST_CAP_TTS`；`send_voice` 工具计 `tts` 池。语音输入先过人格侧格式化器：`DXKUMA_SPEECH_FIXES`
  （JSON 替换表，默认 `mai→mai1`、`滴蜡熊→迪拉熊`，ASCII 词按边界匹配）修读音/错写，`【…】`心理独白与
  `（…）`动作表情整段不读；显示文本原样保留。
- 召回/快照：`DXKUMA_RECALL_WEIGHT_RECENCY|IMPORTANCE|RELEVANCE|MOOD`、
  `DXKUMA_RECALL_HALF_LIFE_SECONDS`、`DXKUMA_RECALL_TOP_K`、`DXKUMA_SNAPSHOT_MAX_CHARS`、
  `DXKUMA_ARCHIVE_RECALL_TOP_K`（原文分条补充召回上限，默认 3）
- 画像遗忘：`DXKUMA_PROFILE_RETENTION_THRESHOLD`（默认 0＝关闭）与半衰期；
  `DXKUMA_PROFILE_PROMOTION_DAYS`（同一 tentative 命中多少独立日期后自动转正，默认 2）
- embedding 补扫：`DXKUMA_EMBEDDING_SWEEP_INTERVAL_SECONDS`（默认 300）
- `DXKUMA_PERSONA_LORE`：JSON 数组，`{trigger_keywords, content, priority}`；条目可加可选
  `date`（`YYYY-MM-DD`），日期临近时无需关键词也注入
- 日期临近触发：`DXKUMA_KNOWLEDGE_DATE_WINDOW_DAYS`（默认 3，0 关闭）；Knowledge/lore
  的 `date` 落在 ±窗口内即注入触发块，不驱动情感态（ADR-0015）
- 自检：`/diagnose`（仅监护人）只读展示健康探针（含技能索引缺失/陈旧、旧模型未重嵌行）；`/diagnose model` 探主模型三态；`/diagnose digest` 回看每日触发摘要（本地 `DXKUMA_HEALTH_DIGEST_HOUR` 后写一条，每天最多一次、无触发不写）；`DXKUMA_HEALTH` JSON 覆盖积压天数/阈值。
- 运行时覆盖：`/setmodel <模型名|default>`（per-chat，成功时提醒多模态静态声明的局限）、`/settool <外部工具名> on|off`（per-chat，只管外部工具）、`/reloadprompt`（重读人格文件，下回合生效）；群内限群管/群主，私聊限监护人。
- 成本：`/cost`（私聊）汇总七池与 prompt cache 读/写/命中率；缓存只观测不改熔断。
- 多模态：底物只支持文本与图像，语音/视频恒走文本占位；`DXKUMA_MODEL_MEDIA_KINDS`
  （主模型原生 kind，实际只认 image）、`DXKUMA_MULTIMODAL_FALLBACKS`
  （JSON 有序 `[{model,kinds}]`，逐条描述兜底，同样仅 image）；旧 `DXKUMA_MULTIMODAL_MODEL` /
  `DXKUMA_MULTIMODAL_MODEL_MEDIA_KINDS` 作为单条兜底兼容。
- 管理/护栏：`DXKUMA_ADMIN_IDS`（逗号分隔的初始监护人 QQ，仅名单为空时播种；两侧都空则任何人可管理，用 `/admin add|remove` 增删）、
  `DXKUMA_BOT_NAMES`（逗号分隔的群内名字，文本包含任一名字即视为被寻址，默认 `迪拉熊`；留空关闭）、
  `DXKUMA_RECALL_WINDOW_SECONDS`（默认 120）、`DXKUMA_SELF_RECALL_PER_MINUTE`（默认 10）、
  `DXKUMA_LOOP_BREAKER_THRESHOLD`（连续智能体源事件上限，默认 5，人源事件清零，0 关闭）、
  `DXKUMA_EDIT_PER_MINUTE`（默认 10）、`DXKUMA_EDIT_MAX_PER_MESSAGE`（默认 3，0 为不限）、
  `DXKUMA_SKILL_LIST_LIMIT`（默认 10）、`DXKUMA_SKILL_FULL_TEXT_MAX_CHARS`（默认 1200，超限且平台可发文件时转文件，否则截断）、
  `DXKUMA_SKILL_COLLECTION`（向量查重/检索 collection，默认 `skill`）、
  `DXKUMA_SKILL_SIMILARITY_THRESHOLD`（反思写入查重合并阈值，默认 0.85）、
  `DXKUMA_TOOL_MODULES`（逗号分隔的 Python 模块，模块须提供 `register(registry)`）、
  `DXKUMA_MCP_SERVERS`（JSON 对象，name→SDK MCP server 配置）、`DXKUMA_TOOL_TIMEOUT_SECONDS`（默认 30，外部工具单次超时）、
  `DXKUMA_TRIAL_MODE`（默认关；开启后只放行管理员私聊与 `/trial add` 加入的会话，
  其余消息与 notice 静默丢弃，见 [ADR-0034](docs/adr/0034-trial-session-gate.md)）、
  `DXKUMA_DECISION_SNAPSHOT_RETAIN_PER_CHAT`（默认 50）、`DXKUMA_AUDIT_EXPORT_DIR`（默认 `data/audit`）、
  `DXKUMA_DELEGATE_ENABLED`（默认开）、`DXKUMA_DELEGATE_PREEMPTIBLE`（默认开；仅对非消息触发的自发委托生效，真人活跃时起闸、执行中可被抢占）、
  `DXKUMA_COST_CAP_REPLY|PROACTIVE|REFLECTION|MULTIMODAL|EMBEDDING|DELEGATE`（上限按“次数 + tokens/1000”点数比较，0 为无限）、
  `DXKUMA_DELEGATE_MAX_ROUNDS`（默认 10）、`DXKUMA_CALLBACK_MAX_ATTEMPTS`（默认 3）、
  `DXKUMA_CALLBACK_RETRY_BASE_SECONDS`（默认 60）、`DXKUMA_SLOW_INTERRUPT_PEAK_BOOST`（默认 0.1）、
  `DXKUMA_SLOW_INTERRUPT_HALF_LIFE_SECONDS`（默认 60）、`DXKUMA_SLOW_INTERRUPT_WINDOW_SECONDS`（默认 120）、
  `DXKUMA_SLOW_INTERRUPT_MAX_PER_WINDOW`（默认 3，0＝不限）、
  `DXKUMA_SLOW_INTERRUPT_BUDGET_CAPACITY`（默认 2）、`DXKUMA_SLOW_INTERRUPT_BUDGET_REFILL_PER_SECOND`
  （默认 1/1800，约 30 分钟回 1 枚）、
  `DXKUMA_STICKER_LEARN_CONCURRENCY`（默认 2）、`DXKUMA_STICKER_LEARN_PER_MINUTE`（默认 20，0＝不限）、
  `DXKUMA_READ_STATUS`（默认开，平台不推在线/输入 notice 时关）、`DXKUMA_TYPING_STATUS_TTL_SECONDS`（默认 10）、
  `DXKUMA_ONLINE_RECONNECT_RATIO`（默认 0.2）

## 许可

AGPL-3.0-or-later。行为规格移植自旧规格（同许可）。
