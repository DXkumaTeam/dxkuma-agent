# 门 4 验收：能动性（Drive Tick 骨架）

日期：2026-12-07。范围与结果记录；未完成项列出。

## 范围

Drive Tick 调度循环、冷却与时机覆盖（私聊追问短窗）、未决 intent 到点消费、零 API 本地跳过、
light context（人格+情感态+未决意图+近期摘要+距上次交互/时段）、周期触发走统一门与沉默预算、
不与真人抢 lane（busy 顺延）、主动尝试记录与 landed/fell-flat 结局、部分缓解/全量重置两段式冷却。

## 证据

| 项                       | 命令                                                  | 结果                                        |
| ------------------------ | ----------------------------------------------------- | ------------------------------------------- |
| 单测                     | `uv run pytest -m "not contract and not integration"` | 220 passed                                  |
| 集成（真 PG 19／Qdrant） | `uv run pytest -m integration`                        | 7 passed（迁移往返、50 并发回合此前项保留） |
| 契约（真 claude）        | `uv run pytest -m contract`                           | 13 passed                                   |
| 迁移往返                 | upgrade head → downgrade base                         | 通过（0011–0013 单独往返亦通过）            |
| 静态                     | `uv run ruff check .`                                 | 通过                                        |

## 已定行为

- 任何真人消息落地 `recall_state`：最近一次未结主动尝试记 `landed`，冷却全量重置为基准间隔，
  清时机覆盖；发送主动消息但无人回应时冷却只做半程缓解（部分缓解；对方真实回复才全量重置）。
- Drive 循环按固定间隔扫到期 chat：无到期意图且无到期冷却不产生回合（零 API）；`dispatcher` 忙时
  顺延，不与真人抢 lane；周期触发走同一两级门（`periodic` 分数、情感调制阈值、共享沉默预算）；
  被门压回/预算不足时顺延半程，不让候选饥饿抖振。
- 时机覆盖：主动消息带 `expects_reply` 时排短窗（默认 120s）；到点仍无人发言则作为
  `immediate_followup`（级一 +0.1）再评估一次，且已结尝试记 `fell_flat` 并施加 −0.05 快态 delta。
- 未决 intent 在回合过门后消费（`pending → fired`），被门压回则留待下轮，不丢。
- light context 组装顺序：情感态 → 时段 → 未决意图 → 距上次交互 → 近 1 天事件
  摘要；不注入画像/关系/召回/近期 sent/触发知识，也不带冷启动提示（ADR-0007）。
- 时段与距上次交互是纯声明性文本，不驱动任何公式；距上次交互低于 30 分钟不提；时段只进 light。
- 环境信号：poke（含戳本人）、群消息表情回应 → `environment_tick` 环境路径分型；级一固定
  0.8 显著分，走独立低优先级预算池、全上下文事件回合；普通 notice 丢弃；不产生记忆（易逝）。
  reaction 命中本人仍走 reactive 主路径（级一满分、冷启动 floor 生效）；poke 不再走 reactive。
  入站 poke/reaction 均已由 `adapters/interactions.REGISTRY` 渲染；未注册 kind 在入口整条丢弃，
  不进环境信号。智能体源事件（`is_bot`）不进 tier-1 氛围，与消息共用连续计数：超过
  `DXKUMA_LOOP_BREAKER_THRESHOLD` 即丢弃，人源事件清零。
- tier-1：任意群消息与群内 notice 到达即更新 per-chat 速率 EMA（无内容、零 LLM、恒开），按偏差
  只给快态 energy 微 nudge（夹 ±0.02）；不进快照文本。
- 决策快照记录 `drive_tick`/`immediate_followup` 的 trigger_path 与预算裁决结果；callback
  无门控，快照记 `gate=None`。
- 群聊不跑 periodic 冷场回合（ADR-0032）：群 state 只在有到点 intent 或 immediate_followup
  时进 drive 扫描。
- 群内插句嘴（ADR-0032）：`/setslowinterrupt on|off` 仅群管理员/群主；开启后，被 @/回复或自己
  成功发言会刷新能量窗（默认 120s，`slow_interrupt_energy_boost` 按 60s 半衰期叠加到 energy），
  窗内非 @ 群消息走 `trigger_kind=event` 的统一门与全上下文；未接话内容不落库。
- `/setslowinterrupt` 的群管理员判定走 `get_group_member_info` 的 role（admin/owner），失败即拒绝。
- reaction 命中本人（`sent` 有 `message_id`）仍走 reactive；所有 poke（含戳本人）走环境路径；
  reaction 取 `is_add=True`，撤回表情不触发；旁观 reaction 走环境信号。命中判定在入口查
  `sent_log`，事件形状与渲染均来自开放 registry（ADR-0030）。
- 实时状态（ADR-0026，私聊）：`typing`/`input_status` notice 记 10s TTL 的输入事实，注入快照
  “对方正在输入…”；`online`/`presence` notice 只把冷场计时缩短为基准的 0.2，仍走既有门。
  `DXKUMA_READ_STATUS=0` 整体关闭。
- 环境遥测（`AmbientTelemetrySignal`，ADR-0014 2026-12-11 节）：私聊 `typing`/`input_status`
  只喂 tier-1 速率，`online`/`presence`/`friend_online` 显著候选经 `service.telemetry_tick`
  进 drive 扫描（`trigger_path=environment_signal`、`round.trigger=environment`）；目标私聊由
  `platform`+`user_id` 推导，`is_bot` 源跳过。

## 未完成

- 平台信号入口：poke（含戳本人）、群表情回应、tier-1 群消息/notice 速率 EMA 已接；命中本人的
  reaction 已用 `sent.by_message` 判定；其他插件事件未接。**平行感知已裁定不做**（2026-12-08）。
- 发侧交互已接：`reply` 的 `quote_message_id` 带本会话校验；`react` 经 OneBot
  `set_msg_emoji_like` 发表情回应（数字 id 或 unicode）；`poke` 经 `group_poke`/`friend_poke`
  戳人（默认当前发言人）。三者刹车第二层均放行，成功写 `reaction_sent`/`poke_sent` 审计；
  sender 无对应方法时不注册工具，模型可见集自然降级。
- 在线/输入状态实际依赖适配器是否推送对应 notice（OneBot 11 无标准 push），本仓按归一化通知名
  支持，未做平台能力探测；遥测入口已接私聊状态 notice，外部 VLM/设备常驻源仍未接。
- tier-1 速率 EMA 寄在既有 `chat_activity.ambient_rate` 列上，不再单独建表（对齐 ADR-0014
  “无新存储”）；迁移 0013 把旧 `ambient_rate` 表并回后删除。
- 群内插句嘴已接；突发已按每窗口上限（`DXKUMA_SLOW_INTERRUPT_MAX_PER_WINDOW`，默认 3）节流；
  沉默预算独立成池（`DXKUMA_SLOW_INTERRUPT_BUDGET_CAPACITY` 默认 2、回填
  `DXKUMA_SLOW_INTERRUPT_BUDGET_REFILL_PER_SECOND` 默认 1/1800），与 @ 提问的默认池互不挤占。
- 自发目标候选仅由 intent 到点驱动；“熟人久未联系”启发式候选与主模型轮内拟目标未接。
- 反思 hit-rate 与 proactivity offset（含衰减/不对称步长）属门 5，已接；周期路径留
  `reflection_offset` 入参。
- 跨平台拉取（ADR-0027）、委托（ADR-0020）属门 5。
- 真实 QQ 冒烟。

## 复核（2026-12-08）

- 撤回旧说法：命中本人的 reaction 已可判定（`sent.by_message` 有记录即走 reactive），
  见本文件“已定行为”与 `entry_reactive` 通知分支。
- 插句嘴突发节流与预算分池均已落地（ADR-0029/0032 同日更新），issue #180 关闭。
- 当前证据：单测 264 passed、集成 7 passed、契约 15 passed（1 skip、1 xfail）；
  `ruff check`、`ruff format --check`、`ty check .` 全绿。
- 仍开放：其他插件事件入口、适配器侧遥测采集源、熟人久未联系候选、轮内拟目标、真实 QQ。
