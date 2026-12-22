# 真实平台冒烟清单（OneBot 11）

> 目标：用真 QQ 账号与 OneBot 11 实现跑通准入链路。本仓无账号，清单先行；执行后把结果回填到
> 门 0/4 验收文档的“真实 QQ 冒烟”项。

## 0. 前置

- [ ] 专用 bot QQ 号，已加入至少一个测试群；另备一个管理员 QQ（初始写入 `DXKUMA_ADMIN_IDS`）。
- [ ] OneBot 11 实现（NapCat／Lagrange 等）可反向 WS 连到本机，支持自定义
  `Authorization: Bearer <token>` 与 `X-Self-ID` 头（适配器要求两者）。
- [ ] Claude Code 可执行：`DXKUMA_CC_BIN` 指向二进制，`ANTHROPIC_BASE_URL` 与
  `ANTHROPIC_AUTH_TOKEN`（或 `apiKeyHelper`）可用；先跑一次
  `uv run pytest -m contract` 确认底物。
- [ ] 可选旁路：`DXKUMA_SIDE_MODEL`/`DXKUMA_SIDE_API_KEY`（媒体描述、贴纸、反思）；
  `DXKUMA_EMBEDDING_URL`/`DXKUMA_EMBEDDING_API_KEY`（真实 embedding；未设则 embed 空过）。
- [ ] 后端二选一：
  - 本地：`DXKUMA_ENV` 留空（默认 `dev`，内存 SQLite + sqlite-vec，无需外部服务，
    进程退出即清空）。
  - 生产形状：`DXKUMA_ENV=prod`，起 PG/Qdrant，先 `uv run alembic upgrade head`，
    设 `DXKUMA_PG_DSN`/`DXKUMA_QDRANT_URL`。
- [ ] 单实例运行：dev 默认内存库按进程隔离；显式文件 DSN 时不要多进程共享同一 `data/`。
- [ ] 开测试期闸门：`DXKUMA_TRIAL_MODE=1`；启动后用管理员私聊 `/trial add group <测试群号>`
  放行测试群。未放行的群与陌生人私聊应完全静默（命令也不响应）。

## 1. 启动配置

在仓根建 `.env`（已 gitignore，不要提交）：

```dotenv
DRIVER=~fastapi
HOST=127.0.0.1
PORT=8080
ONEBOT_V11_ACCESS_TOKEN=<随机长串>
DXKUMA_ADMIN_IDS=<管理员QQ>
DXKUMA_TRIAL_MODE=1
DXKUMA_CC_BIN=claude
# 可选：SIDE / EMBEDDING / DXKUMA_ENV=prod + PG/QDRANT
```

启动：

```bash
uv run python bot.py
```

OneBot 实现连：`ws://127.0.0.1:8080/onebot/v11/ws`，Authorization Bearer 用同一 token。

**启动通过信号**：日志出现 `Bot <self_id> connected`、`Application startup complete`；
HTTP 端口可访问。失败信号：403（token 不符）、1008 Missing X-Self-ID（实现未发头）。

## 2. 冒烟步骤（按序）

| # | 操作 | 通过信号 | 失败/记录点 |
|---|---|---|---|
| 0 | 管理员私聊 `/trial add group <测试群>`；再用未放行群发 @、陌生人私聊发“你好” | 白名单群与管理员私聊响应；未放行会话静默 | 未放行也响应；管理员命令被挡 |
| 1 | 管理员私聊发“你好” | 有已读延迟与 typing 后回复；`action`/`archive` 有落库 | 墙钟 120s 内无回复 |
| 2 | 同一私聊连发两条 | 防抖合并为一批，回复引用最新 | 两次独立回合 |
| 3 | 回复 bot 的上一条消息 | 正常再入；`quote_message_id` 指向该条 | 引用丢失 |
| 4 | 群内 @bot | 正常回复；群消息进入上下文 | 无响应或自消息回环 |
| 5 | 群内不 @ 且不叫名字发言（未 opt-in） | 无回复；`chat_activity.ambient_rate` 变化 | 意外插嘴 |
| 6 | 群管理员发 `/setslowinterrupt on` 后 @bot 再让第三人说话 | 能量窗内可能插句嘴；`decision` 记 `slow_interrupt` | 非管理员也能开；窗口外插嘴 |
| 7 | 对 bot 消息加表情、戳一戳 bot | 表情回应命中本人走 reactive、戳一戳走环境路径；出站 `reaction_sent`/`poke_sent` 审计正常 | 被忽略或路由错 |
| 8 | 告诉 bot 一个事实，重启进程后再问（dev 默认内存重启即清空；落盘召回需显式设文件 DSN 或 prod） | 落盘/prod 能召回该事实；dev 内存重启为空符合预期 | 落盘/prod 丢失、启动报恢复错误 |
| 9 | 发图片（若 SIDE 可用） | 原生图片块或文本描述；失败有占位 | 回合中断 |
| 10 | 非管理员发 `/admin list`；管理员 `/admin add <id>` | 前者拒绝，后者成功并审计 | 权限错位 |
| 11 | 私聊 `/why`、`/cost`、`/audit export`、`/why_query <词>`、`/diagnose model` | 只读输出；audit JSONL 落 `data/audit`；探针回 up/down/skipped | 群聊也响应（应拒绝） |
| 12 | 私聊回复 bot 消息发 `/revoke`；群内非监护人再试 | 私聊撤回该条；群内非监护人被拒 | 状态错乱 |
| 13 | 私聊 `/forget` | 清理该会话短期上下文，画像/长期记忆降权不删 | 误删 |
| 14 | 回合中途断开 OneBot WS 再重连 | 墙钟降级、恢复后新消息可处理 | 进程崩溃 |
| 15 | 预算打空后继续发 | 门控静默并写 `gate_silent`/`silent` 决策 | 无记录地沉默 |
| 16 | 配好 `DXKUMA_TTS_MODEL` 后私聊“发条语音说在呢” | 收到可播放语音（silk）；`tts_sent` 与 `tts` 池 token 有记录 | 发送 mp3 裸文件、QQ 播放失败 |

## 3. 观察与取证

- 日志：`data/` 下应用日志；关注 `round_ack`/`commit`/`gate_silent`/`cost_rejected`/
  `callback_dead`。
- 数据库：`decision` 最新快照、`audit` 最近行、`sent` 句柄；SQLite 用
  `sqlite3 <文件路径>`（外键/WAL 已开；仅显式文件 DSN，dev 默认内存无文件）。
- 首条回复后抓一次 `/why` 输出与 `/audit export` JSONL，随冒烟记录归档。

## 4. 回滚

- 关闭氛围开关：`/setslowinterrupt off`、`/setsticker off`；撤回拉取同意 `/consent off`。
- 停止进程（dev 默认内存已自动清空）；显式文件 DSN 如需干净状态，删除
  `data/dxkuma.db`/`data/dxkuma-vec.db`；prod 回滚迁移 `uv run alembic downgrade base`。
- 轮换 OneBot token 与 Anthropic 凭证。

## 5. 已知限制（照实记录，不计失败）

- 在线/输入 notice 依赖 OneBot 实现是否推送；未推时对应状态无数据。
- 视觉网关可能超时（契约 xfail）；超时不等于回合失败，应有占位。
- Windows 无原生沙盒，回合内可能报错降级。
- reef 二进制缺失时契约只跑 `claude`。
