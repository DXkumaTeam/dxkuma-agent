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

## 配置

环境变量可写入 `.env`（模板见 [`.env.example`](.env.example)）。`DXKUMA_ENV` 默认 `dev`：
结构化库使用内存 SQLite（`sqlite+aiosqlite:///:memory:`），向量使用内存 sqlite-vec；
进程退出即清空，显式设置文件路径（`DXKUMA_PG_DSN` / `DXKUMA_VEC_DB_PATH`）才落盘；
`DXKUMA_ENV=prod` 强制 `DXKUMA_PG_DSN` 为 PostgreSQL 且必须设置 `DXKUMA_QDRANT_URL`。
以下按用途分组列出常用项，完整字段与默认值以 [`src/dxkuma_agent/config.py`](src/dxkuma_agent/config.py) 为准。

### 平台与容器

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `ONEBOT_V11_ACCESS_TOKEN` | — | OneBot 11 反向 WS 访问令牌（生产必填） |
| `ONEBOT_V11_SECRET` | — | OneBot HTTP 上报签名密钥（生产必填） |
| `PORT` | `8080` | 反向 WS 与健康检查端口 |
| `DXKUMA_SKIP_MIGRATE` | 空 | 多副本时除一个外设 `1`，跳过启动前 `alembic upgrade head` |

### 存储与会话隔离

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `DXKUMA_ENV` | `dev` | `dev` 用内存 SQLite + sqlite-vec；`prod` 强制 PG + Qdrant |
| `DXKUMA_PG_DSN` | dev 为 `sqlite+aiosqlite:///:memory:`；prod 为本地 PG | 结构化库；dev 默认内存、设文件路径（如 `sqlite+aiosqlite:///data/dxkuma.db`）才落盘；prod 必须是 `postgresql+asyncpg://` |
| `DXKUMA_QDRANT_URL` | dev 为空；prod 为 `http://localhost:6333` | 向量库地址；prod 必设 |
| `DXKUMA_QDRANT_KEY` | 空 | Qdrant 鉴权 key（开鉴权时配） |
| `DXKUMA_VEC_DB_PATH` | dev 为 `:memory:`；prod 为 `data/dxkuma-vec.db` | dev 向量库；默认内存，设空串或 `:memory:` 亦为内存，设文件路径才落盘；dev 下也可显式设 `DXKUMA_PG_DSN`/`DXKUMA_QDRANT_URL` 切到外部服务 |
| `DXKUMA_WORKSPACE_ROOT` | `data/workspaces` | 每 chat 独立 cwd，沙盒写入边界跟随；`/forget` 删目录，30 天清理按 mtime prune（ADR-0035） |
| `DXKUMA_WORKSPACE_ISOLATION` | `1` | 设 `0` 回退到进程 cwd |
| `DXKUMA_TIMEZONE` | 进程本地时区 | 自然日统计与日成本窗口使用的 IANA 时区（如 `Asia/Shanghai`）；按 `DXKUMA_TIMEZONE` 配置时区 → 未设回退 `TZ` → 再回退进程本地时区的顺序解析 |

### 模型与外部服务

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `DXKUMA_CC_BIN` | `claude` | Claude Code 可执行文件 |
| `DXKUMA_MODEL` | 空 | 主模型名覆盖（可再被 `/setmodel` 覆盖） |
| `ANTHROPIC_BASE_URL` / `apiKeyHelper` | — | Claude Code 运行时鉴权配置 |

**Embedding（any-llm）**

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `DXKUMA_EMBEDDING_URL` | 空 | any-llm `api_base`；未设则 embed 阶段空过。`openai`/`llamacpp` 端点只写到端口、没带路径时自动补 `/v1` |
| `DXKUMA_EMBEDDING_PROVIDER` | `openai` | embedding 服务类型 |
| `DXKUMA_EMBEDDING_MODEL` | `text-embedding-3-small` | 向量模型；同维度换模型由补扫按行内模型标记滚动重嵌 |
| `DXKUMA_EMBEDDING_API_KEY` | 空 | embedding key |
| `DXKUMA_EMBEDDING_DIM` | `1536` | 建库冻结；维度变了必须重建 collection |
| `DXKUMA_EMBEDDING_SWEEP_INTERVAL_SECONDS` | `300` | 旧模型未重嵌行的补扫间隔 |

**无上下文/记忆旁路（any-llm）**

旁路用于 embedding、媒体描述、贴纸识别、反思/漂移判断；主回合仍由 Claude Agent SDK 驱动。

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `DXKUMA_SIDE_PROVIDER` | `anthropic` | 旁路服务类型 |
| `DXKUMA_SIDE_MODEL` | 空 | 旁路模型 |
| `DXKUMA_SIDE_API_BASE` | 取 `ANTHROPIC_BASE_URL` | 旁路 `api_base` |
| `DXKUMA_SIDE_API_KEY` | 取 `ANTHROPIC_AUTH_TOKEN` / `CC_ANTHROPIC_AUTH_TOKEN` | 旁路 key |
| `DXKUMA_SIDE_TIMEOUT` | `90`（秒） | 旁路请求超时 |

**TTS 与语音格式化**

TTS 引擎不打包；`DXKUMA_TTS_MODEL` 为空即关闭，`send_voice` 工具计入 `tts` 成本池。
语音输入先过人格侧格式化器：`DXKUMA_SPEECH_FIXES` 是 JSON 替换表（默认 `mai→mai1`、`滴蜡熊→迪拉熊`，
ASCII 词按边界匹配），用来修读音/错写；`【…】` 心理独白与 `（…）` 动作表情整段不读。

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `DXKUMA_TTS_MODEL` | 空 | 启用开关与模型名 |
| `DXKUMA_TTS_PROVIDER` | `openai` | TTS 服务类型 |
| `DXKUMA_TTS_API_BASE` / `DXKUMA_TTS_API_KEY` | 取 side 配置 | TTS 端点与 key |
| `DXKUMA_TTS_VOICE` | `alloy` | 默认音色 |
| `DXKUMA_TTS_VOICES` | `[]` | JSON 音色目录 |
| `DXKUMA_TTS_FORMAT` | `silk` | 输出格式；QQ 兼容用 `silk`，也可 `mp3`/`wav`/`opus` |
| `DXKUMA_TTS_MAX_CHARS` | `300` | 单条语音文本上限 |
| `DXKUMA_SPEECH_FIXES` | `[["滴蜡熊","迪拉熊"],["mai","mai1"]]` | JSON 替换表 |
| `DXKUMA_SPEECH_DISPLAY` | `raw` | `raw` 显示原文；`strip` 连显示文本一起剔除 `【】`/`（）` |

**多模态**

底物只支持文本与图像，语音/视频恒走文本占位。

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `DXKUMA_MODEL_MEDIA_KINDS` | 空 | 主模型原生媒体 kind（实际只认 `image`） |
| `DXKUMA_MULTIMODAL_FALLBACKS` | `[]` | JSON 有序 `[{model,kinds}]`，逐条描述兜底，同样仅 `image` |
| `DXKUMA_MULTIMODAL_MODEL` / `DXKUMA_MULTIMODAL_MODEL_MEDIA_KINDS` | 空 / `image` | 旧的单条兜底写法，兼容保留 |

### 记忆、召回与画像

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `DXKUMA_RECALL_WEIGHT_{RECENCY,IMPORTANCE,RELEVANCE,MOOD}` | `0.3` / `0.3` / `0.4` / `0.0` | 召回四因子权重 |
| `DXKUMA_RECALL_HALF_LIFE_SECONDS` | `86400` | 召回时间衰减半衰期 |
| `DXKUMA_RECALL_TOP_K` | `5` | 向量召回条数 |
| `DXKUMA_SNAPSHOT_MAX_CHARS` | `6000` | 注入快照字符上限 |
| `DXKUMA_ARCHIVE_RECALL_TOP_K` | `3` | 原文分条补充召回上限 |
| `DXKUMA_PROFILE_RETENTION_THRESHOLD` | `0` | 画像遗忘阈值；`0` 为关闭 |
| `DXKUMA_PROFILE_RETENTION_HALF_LIFE_SECONDS` | `2592000`（30 天） | 画像遗忘半衰期 |
| `DXKUMA_PROFILE_PROMOTION_DAYS` | `2` | 同一 tentative 命中多少独立日期后自动转正 |
| `DXKUMA_PERSONA_LORE` | `[]` | JSON 数组，条目 `{trigger_keywords, content, priority}`；可加 `date`（`YYYY-MM-DD`），临近时无需关键词也注入 |
| `DXKUMA_KNOWLEDGE_DATE_WINDOW_DAYS` | `3` | Knowledge/lore 的 `date` 落在 ±窗口内即注入触发块（`0` 关闭），不驱动情感态（ADR-0015） |

### 会话交互与护栏

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `DXKUMA_BOT_NAMES` | `迪拉熊` | 逗号分隔的群内名字；文本包含任一即视为被寻址，留空关闭 |
| `DXKUMA_ADMIN_IDS` | 空 | 逗号分隔的初始监护人 QQ，仅名单为空时播种；两侧都空则任何人可管理，用 `/admin add\|remove` 增删 |
| `DXKUMA_TRIAL_MODE` | `0` | 开启后只放行管理员私聊与 `/trial add` 加入的会话，其余消息与 notice 静默丢弃（[ADR-0034](docs/adr/0034-trial-session-gate.md)） |
| `DXKUMA_RECALL_WINDOW_SECONDS` | `120` | 消息撤回/编辑窗口（秒） |
| `DXKUMA_SELF_RECALL_PER_MINUTE` | `10` | 自我撤回频率上限（次/分钟） |
| `DXKUMA_LOOP_BREAKER_THRESHOLD` | `5` | 连续智能体源事件上限，人源事件清零；`0` 关闭 |
| `DXKUMA_EDIT_PER_MINUTE` | `10` | 消息编辑频率上限（次/分钟） |
| `DXKUMA_EDIT_MAX_PER_MESSAGE` | `3` | 单条消息最大编辑次数；`0` 不限 |
| `DXKUMA_READ_STATUS` | `1` | 私聊已读状态；平台不推在线/输入 notice 时关 |
| `DXKUMA_TYPING_STATUS_TTL_SECONDS` | `10` | 输入状态判定 TTL（秒） |
| `DXKUMA_ONLINE_RECONNECT_RATIO` | `0.2` | 私聊沉寂后上线时缩短冷场计时的比例 |
| `DXKUMA_STICKER_LEARN_CONCURRENCY` | `2` | 贴纸学习并发数 |
| `DXKUMA_STICKER_LEARN_PER_MINUTE` | `20` | 贴纸学习频率上限（次/分钟）；`0` 不限 |
| `DXKUMA_SLOW_INTERRUPT_PEAK_BOOST` | `0.1` | 慢打断峰值能量加成 |
| `DXKUMA_SLOW_INTERRUPT_HALF_LIFE_SECONDS` | `60` | 慢打断加成半衰期（秒） |
| `DXKUMA_SLOW_INTERRUPT_WINDOW_SECONDS` | `120` | 慢打断判定窗口（秒） |
| `DXKUMA_SLOW_INTERRUPT_MAX_PER_WINDOW` | `3` | 每窗口最多次数；`0` 不限 |
| `DXKUMA_SLOW_INTERRUPT_BUDGET_CAPACITY` | `2` | 慢打断预算容量 |
| `DXKUMA_SLOW_INTERRUPT_BUDGET_REFILL_PER_SECOND` | `1/1800` | 预算回充速度（约 30 分钟回 1 枚） |

### 工具、委托、回调与成本

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `DXKUMA_SKILL_LIST_LIMIT` | `10` | 技能列表展示上限 |
| `DXKUMA_SKILL_FULL_TEXT_MAX_CHARS` | `1200` | 技能全文上限；超限且平台可发文件时转文件，否则截断 |
| `DXKUMA_SKILL_COLLECTION` | `skill` | 技能向量查重/检索 collection |
| `DXKUMA_SKILL_SIMILARITY_THRESHOLD` | `0.85` | 反思写入查重合并阈值 |
| `DXKUMA_TOOL_MODULES` | 空 | 逗号分隔的 Python 模块；模块须提供 `register(registry)` |
| `DXKUMA_MCP_SERVERS` | `{}` | JSON 对象，`name → SDK MCP server 配置` |
| `DXKUMA_TOOL_TIMEOUT_SECONDS` | `30` | 外部工具单次超时（秒） |
| `DXKUMA_DELEGATE_ENABLED` | `1` | 是否启用深度任务委托 |
| `DXKUMA_DELEGATE_PREEMPTIBLE` | `1` | 仅对非消息触发的自发委托生效；真人活跃时起闸，执行中可被抢占 |
| `DXKUMA_DELEGATE_MAX_ROUNDS` | `10` | 单次委托最大回合数 |
| `DXKUMA_CALLBACK_MAX_ATTEMPTS` | `3` | Callback 最大重试次数 |
| `DXKUMA_CALLBACK_RETRY_BASE_SECONDS` | `60` | Callback 重试退避基数（秒） |
| `DXKUMA_CALLBACK_MAX_PENDING_PER_CHAT` | `3` | 每 chat 待发总数上限（只计 pending；提醒登记、委托完成、恢复回投统一执行）。满载时委托完成回投优先于提醒：完成回投可取消最早的提醒腾位，全为完成时保持同源最新；提醒可替换同源/更早提醒，若满载全为完成则拒绝本次提醒登记并返回失败，不挤占待发完成；`0` 不限 |
| `DXKUMA_COST_CAP_{REPLY,PROACTIVE,REFLECTION,MULTIMODAL,EMBEDDING,DELEGATE,TTS}` | `0` | 各成本池上限，按“次数 + tokens/1000”点数比较；`0` 为无限 |
| `DXKUMA_DECISION_SNAPSHOT_RETAIN_PER_CHAT` | `50` | 每 chat 决策快照保留条数 |
| `DXKUMA_AUDIT_EXPORT_DIR` | `data/audit` | 审计导出目录 |

### 自检与摘要

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `DXKUMA_HEALTH` | 默认阈值 JSON | 覆盖 `/diagnose` 积压天数/阈值（高重要度、tentative、关系轴、embedding 积压等） |
| `DXKUMA_HEALTH_DIGEST_HOUR` | `9` | 本地时间几点后写每日触发摘要（每天最多一次，无触发不写） |
| `DXKUMA_HEALTH_DIGEST_INTERVAL_SECONDS` | `300` | 每日摘要检查间隔（秒） |

## 命令

| 命令 | 说明 |
| --- | --- |
| `/diagnose` | 只读健康探针（仅监护人），含技能索引缺失/陈旧、旧模型未重嵌行 |
| `/diagnose model` | 探测主模型三态 |
| `/diagnose digest` | 回看每日触发摘要 |
| `/setmodel <模型名\|default>` | 按 chat 覆盖主模型；群内限群管/群主，私聊限监护人；成功时提醒多模态静态声明局限 |
| `/settool <外部工具名> on\|off` | 按 chat 开关外部工具；权限同上 |
| `/reloadprompt` | 重读人格文件，下回合生效；权限同上 |
| `/cost` | 私聊汇总七个成本池与 prompt cache 读/写/命中率，并列出 `DXKUMA_TIMEZONE`（未设回退 `TZ`，再回退进程本地时区）自然日 `[今日 00:00, 明日 00:00)` 内全部委托执行代次的用量（不截断；监护人看全局，其他私聊用户只看本会话；缓存只观测不改熔断；日成本熔断同用该自然日窗口；迟到补记按实际发生时间入账） |
| `/forget` | 清除会话短期记录与工作区目录 |
| `/trial add` / `/admin add\|remove` | 增删 trial 白名单会话 / 监护人 |

## 许可

AGPL-3.0-or-later。行为规格移植自旧规格（同许可）。
