# ADR-0014 环境感知 / 跨插件事件流：EnvironmentSignal（前处理并列类型）+ 分层消费 + 易逝

> **移植自**旧规格 `docs/adr/0014-environmental-awareness.md`（2026-12-05）。
> **定性**：保留（语义按下方底物差异改写；代码全部重写）。
> **底物**：Claude Agent SDK 回合、nonebot＋alconna/uninfo/all4one、无通道/CLI/常驻会话。

## 背景

research §4.4 / A-7（后半）标了一个 **P2 缺口**：旧实现对**同群其它插件/命令的产出装瞎**——有人查了成绩、抽了卡、点了
歌，智能体毫无所感。dify 靠 monkeypatch API 层实现（极脆）；研究建议走 **nonebot 正规 `@event_postprocessor`** 做抽象。
此缺口截至 ADR-0013 **未落进任何设计**：前处理 port 只规范化对话消息（`ConversationInput`）。本 ADR 把它补齐，且**在既有
机制上做加法、不新造并行子系统**——直接复用情感态传染（ADR-0005）、两级门控 + drive-tick + 单一出口（ADR-0006）、
智能体死循环熔断、渐进解锁（ADR-0007）。

## 决策

- **感知目的 = 分层，不是"全反应"。** 感知同群其它插件/命令产出后：
  - **tier-1 氛围恒感**：所有环境信号（真人源）仅以**速率/热闹度**（**无内容**）喂 per-chat 情感态传染 EMA（ADR-0005），
    **常开**、受有界传染封顶、无新存储；冷启动仍被 ADR-0007 的高阈值压制。
  - **tier-2 显著反应**：仅**显著**信号成 **drive-tick 反应候选**，走**既有群聊主动路径**（drive-tick → 两级门控 → 主动开口）。
    **不新开输出出口**（守 ADR-0006 收敛精神）——注意**不是**"并入私聊单一 recall 出口"：那是私聊冷场的事，群聊主动本就走
    drive-tick，二者是既有的不同路径，此处只是给 drive-tick 加一个 event-driven 触发源、不新增出口。
  - 选择理由：full-reactive（事件流入主上下文即时接话）真人感最强但压红线1（前台短循环至高优先级）+ 成本 + 刷屏惹人烦；
    ambient-only（只喂氛围永不点名）零风险但做不到"你成绩涨了"这类活性。分层取中，与该缺口只是 **P2** 的定位相称。
- **EnvironmentSignal = 前处理 port 与 `ConversationInput` 并列的独立类型**
  `{plugin, action, outcome?, subject_id?, chat_id, time}`。同一 ingress port 内归一化（env 本质仍是"平台事件归一化"
  = 前处理 port 本职，**不新起第 8 类 port**，七项不变、架构图不动）；但**是独立类型**（非 `ConversationInput` 的字段/标志），
  core 走**两条不同路径**、**永不**把它当 `<message>` 渲染（防 core 误把命令日志当聊天轮）。
- **源 = nonebot `@event_postprocessor` 实时 push**：适配器从 live `Event` 取**真** group_id + **真** user_id 归一化。
  `subject_id` = **可空真 user_id**（无主体事件如文件上传/群公告则空，只喂 tier-1）。
- **显著性裁决复用两级门控，不造第二套**：**级一本地启发式（零 LLM）**筛"够不够格当 drive-tick 候选"（可看 subject 是否
  熟人 / outcome 是否 notable / 是否切近期话题）→ 显著者作**群 tick 的 event-driven 触发源**（事件入 drive-tick 的 light ctx）→
  **级二主模型**决定反应/沉默。天然吃沉默预算 + 沉默窗口 + 决策快照。
- **易逝，不自动入 episodic**（守红线2：自主写持久状态 fail-closed；避 ADR-0009 命令日志污染事件记忆 / 写放大）：
  tier-1 速率并进情感态传染 EMA（EMA 已在平滑近期速率，无需独立环境缓冲）；tier-2 原始信号**当轮用完即弃**；
  若智能体真反应，**反应本身**走正常对话记忆路径（智能体的 send + 他人回复自然沉淀），原始信号不落库。
- **渐进解锁档位（ADR-0007）**：tier-1 氛围 nudge **全程常开**（既有 P1 机制的一路输入，安全）；tier-2 env-反应**晚解锁**，
  挂"主动开口"之后（及更后）——需关系数据判熟人，陌生群/冷启动绝不对命令产出评头论足。
- **能力门控**：适配器不支持 env 信号则整特性静默降级（能力 port，ADR-0004），core 无环境感知照常运行。

## 拒绝了

- **复用旧实现 `behavior_log` 作源**（handoff §4 曾提议）：核实其表**无 `chat_id/group_id`**（分不清哪个群）、只存不可逆
  `user_hash`（认不出熟人、tier-2 熟人反应根本做不了）、是事后 DB 日志（非实时）。三重先天不足，否。
- **新起第 8 类独立环境 port**：概念隔离最干净，但项数 7→8、要改 CONTEXT/design 头条"共七类 port"+ 架构图，而 env 本质与
  ingress port（平台事件归一化）职责重叠。扩现有 port 更省。
- **塞进 `ConversationInput`（加 `is_env` 字段/标志）**：污染消息渲染 schema、core 易误当聊天轮、坏 `ConversationInput`
  "只是对话"的语义纯度。
- **full-reactive（事件流入主上下文即时接话）**：压红线1 + 成本 + 刷屏惹人烦；与 P2 定位不符。
- **另造专门的"环境显著性 LLM 分类器"**：前台多一次 LLM 判定压红线1、多一套阈值要标定、与既有门控双重裁决打架。
- **纯静态规则表（声明哪些 command_type 显著）**：死板、跨部署要重配、抓不住"关于熟人/关于近期话题"的语境显著性。
- **显著者自动沉淀为 episodic 事件**：自主写持久状态（踩红线2）、命令日志膨胀 episodic、importance 打分多一次 LLM。
- **独立短时环境 ring buffer**：情感态 EMA 已平滑近期速率，多一个存储结构 + TTL 属冗余（YAGNI）。

## 取代 / 关系

- **填补** research §4.4 / A-7（P2 环境感知半，其 P0 群体动态感知/智能体熔断早已进设计）；此前 ADR 0001–0013 **零覆盖**。
- **扩** ADR-0001 前处理 port（新增并列类型 `EnvironmentSignal`，七项不变）。
- **复用不扩**：ADR-0005 情感态传染（tier-1 入口）、ADR-0006 两级门控 + drive-tick + 主动出口收敛（tier-2，不新开出口）、ADR-0007 渐进解锁、
  智能体死循环熔断。均加法，不改其契约。
- **对齐** ADR-0013：EnvironmentSignal 易逝、只 nudge 或作候选、不触发带副作用请求，崩溃丢弃无害，无新崩溃语义。

## 备注（实现期跟进，不属本决策）

- 适配器侧 `@event_postprocessor` 实现：判定"哪些 matcher 产出算 env 信号"（避免把旧实现自己的输出、纯内部命令也回灌）、
  归一化 plugin/action/outcome、填真 group_id + 真 user_id。
- 级一本地启发式的显著性打分入参与阈值（熟人度/outcome notability/话题相关性）按 QQ 场景实测标定，进阈值三层分类（ADR-0011）。
- **隐私边界（天然自洽，无需额外 gate）**：信号带 `chat_id`，tier-2 反应只回到**同一 chat**（群命令是公开的、反应也在该群；
  私聊命令的信号 chat_id 是该私聊、反应也在该私聊），故不产生跨语境泄露，知情-gate（ADR-0009）自动满足；env 信号又易逝
  不入库，也无长期敏感沉淀问题。若将来 tier-2 反应里想引用**别处**得来的关于 subject 的记忆，则那部分仍受既有知情-gate 约束。

## 更新（2026-07-09，见 ADR-0023）：与"交互事件"划清边界

戳一戳/消息回应表情这类**直接命中智能体本人**的非文本信号，不落本 ADR 的 `EnvironmentSignal`——本 ADR 管的是
"同群其它插件/命令的**旁观**产出"，tier 分层限速服务于"氛围噪音"这个定位；定向命中信号需要 reactive 速度，
硬塞进 tier-2 会让智能体对直接怼脸的互动反应显得迟钝。改为 `ConversationInput` 新增并列字段 `interaction`，
走 reactive 主路径。两套机制不合并、不共用裁决逻辑。见 [ADR-0023](0023-directed-interaction-primitives.md)。

## 更新（2026-07-09，见 ADR-0025）：`tier-2` 事件驱动触发源模式被复用

即刻追问（群聊那半——`expects_reply` 消息短窗口未回应）复用本 ADR tier-2"给 drive-tick 加 event-driven
触发源，不新开输出出口"的先例，走既有两级门控 → 主动开口决策链，不是新造第二套裁决。见
[ADR-0025](0025-immediate-follow-up.md)。

## 更新（2026-07-10 idea grill）：第三方 poke/reaction 接入 EnvironmentSignal + 新增 `actor_id`

此前"直接命中智能体本人"的 poke/reaction 走 [ADR-0023](0023-directed-interaction-primitives.md) 的
`interaction` 字段；**同群第三方之间**（A 戳 B、A 回应 B 的消息，跟智能体本人无关）此前无处安放。这类事件
语义上正是本 ADR 的"旁观噪音"，接入 `EnvironmentSignal`、走既有 tier 分层，不新造并行机制。

- **~~复用能力位，不新开一对~~（已被 [ADR-0030](0030-open-interaction-registry.md) 取代）**：本条
  原文依赖 ADR-0004 的 `poke`/`reaction_receive` 能力位判断第三方事件；ADR-0030 把整套具名能力位
  移除，第三方交互事件改由适配器直接上报 `target_is_self=False` 判定，不再依赖任何能力位。
- **`EnvironmentSignal` 新增可空字段 `actor_id`**：既有 `subject_id` 语义是单一"事件关于谁"（查成绩/抽卡
  这类插件产出只有一个主体）；poke/reaction 天然双角色——`subject_id` 记被戳/被回应的一方（target），
  `actor_id` 记发起的一方（who）。插件产出类事件 `actor_id` 留空。本字段不受 ADR-0030 影响，继续有效。
- 与 ADR-0023 的边界不变：**命中智能体本人**永远走 `interaction`/reactive 主路径；**旁观**永远走
  `EnvironmentSignal`/tier 分层；两者不合并、不共用机制，只是现在 poke/reaction 两种语义都各自有了归宿。
  判定机制细节按 ADR-0030（适配器上报 `target_is_self`）取代，边界判断本身不变。

## 更新（2026-07-11 第三方项目对照 grill 第三轮）：新增 per-user 环境遥测信号类别

已采纳——新增 **per-user 环境遥测信号类别**：`EnvironmentSignal` 现有定义（同群其它插件/命令产出、`chat_id` 绑定的
`@event_postprocessor` 源）装不下 提供的、与具体会话无关的常驻感知流（如摄像头视觉解读、设备前台活动聚合）——
这类信号是 **per-user 而非 per-chat_id**。本轮新增一个独立信号类别覆盖这个缺口，但**不新造消费机制**——直接复用
`EnvironmentSignal` tier-2（显著信号）既有管线：信号 → 成为 drive-tick 反应候选 → 走既有两级门控 → 可能开口也可能
沉默。适配器侧预筛选本身需要一次 LLM/VLM 调用（无法像 tier-1 那样零 LLM 打分）不改变这个结论——预筛选输出仍然只是
"够格当候选"，不是"必须开口"，两级门控"看了也不说"的权利自动继承，不需要单独设计。这正好避免了借鉴来源项目
"一旦触发就无条件说话"的反面设计。命名建议"**环境遥测（Ambient Telemetry）**"，与 `EnvironmentSignal` 区分，避免
稀释后者"同群插件产出"的精确定义。来源：**AionsHome**（其摄像头 Sentinel/Core 双脑架构 `camera.py` + 设备活动聚合
`activity.py`，后者已确认无条件触发核心模型说话、没有"看了也不说"分支，是本次要避免复刻的反面案例）。

## 更新（issue #112）："与既有门控双重裁决打架"这条拒绝理由被真实撞上一次

[issue #112](https://code.srcz.one/ProjectKuma/arise/issues/112) 提案让门控阈值基值随渐进解锁档位
连续缩放，实现期发现这个缩放会在 tier-2 已经用"晚解锁"（`is_relationship_network_unlocked`）把关过
一次之后，于同一个"够不够熟"问题上再收紧一次——档位刚过 0.4 准入线时缩放系数仅约 0.58，足以让
tier-2 唯一的显著性满分场景（无熟悉度加成）打不过阈值。这正是本 ADR"拒绝了"节"另造专门的『环境
显著性 LLM 分类器』"那条里"与既有门控双重裁决打架"一语所指的失败形状——只是这次撞上它的不是一个
新分类器，是一层通用的连续缩放机制。最终裁定该缩放不作用于门控阈值基值，只作用于沉默预算容量/
回填速率，详见 [ADR-0007](0007-cold-start.md)/[ADR-0011](0011-technology-selection.md) 更新节。
本 ADR 决策本身不变。

## 更新（2026-08-12，issue #117）：`is_bot` 字段落地，tier-1"真人源"从悬空声明变成有实现支撑

design.md"决策基线"一直写着"源=`@event_postprocessor`……智能体源只计死循环熔断"，本 ADR 的
tier-1 条款本身也写"所有环境信号（**真人源**）仅以速率喂情感态传染"——但 `EnvironmentSignal`
截至本次之前**连"是不是智能体源"都表达不了**，"真人源"这半始终是一句没有代码支撑的悬空声明，
任何来源（含另一个 bot 账号旁观产出的信号）都会被当真人源一并喂进 tier-1/tier-2。issue #117
补上：

- **`EnvironmentSignal` 新增 `is_bot: bool = False` 字段**：由适配器在 `to_environment_signal`
  侧判定并声明——缺省 `False`（同 `ConversationInput.is_bot` 一致的"不知道就当作真人源"取向，
  误判成智能体源会让真实群氛围信号被静默丢弃，比误判成真人源更糟，两者代价不对称）。
- **`is_bot=True` 时整条 tier-1/tier-2 编排被跳过**，只更新 per-chat 连续智能体源计数——与
  反应式消息入口共用同一份状态（[issue #117](https://code.srcz.one/ProjectKuma/arise/issues/117)
  新增的死循环熔断机制，详见 [design.md"真人感层"](../design.md)/
  [ADR-0011](0011-technology-selection.md) 更新节）。级一门控对事件触发恒 `+inf` 直通，tier-2
  的显著性打分同样拦不住两个 bot 账号持续互相触发，必须在 `_process_environment_signal` 入口、
  两级门控之前拦截。

**已知残余缺口**：第三方交互原语（poke/reaction，走 ADR-0030 转成的 `EnvironmentSignal`）目前
恒 `is_bot=False`——`InteractionEvent` 没有携带"发起方是不是机器人账号"这个信息，要补上需要先扩
那份契约，超出本片范围。也就是说本次落地的"智能体源判定"只覆盖 `entry_ambient` 的 适配器直报
路径，不覆盖第三方交互路径这个更窄的分支；留给后续按真实需求评估是否值得扩 `InteractionEvent`。

## 更新（2026-08-12，issue #117 两轴 review）：`target_is_self=True` 交互原语当初漏接，已补

上面这条"已知残余缺口"说的是 `target_is_self=False`（第三方交互转 `EnvironmentSignal`）这条路径
判不出 `is_bot`——这是 `InteractionEvent` 契约本身的限制。两轴 review 抓到一个**不同的、纯实现
疏漏**的缺口：`target_is_self=True`（戳一戳/表情回应直接冲着机器人本人来）那条分支走的是
`to_interaction` 返回的 `ConversationInput.is_bot`（不是 `InteractionEvent`，不受上面那条限制约束），
`entry_reactive.py::_handle_interaction_event` 当初完全没有接线到熔断计数——两个 bot 账号互相戳一戳、
其中一个绑了"戳回去"的工具调用，就是这条要防的无限循环，之前毫无防护。已在同一票（PR
[#122](https://code.srcz.one/ProjectKuma/arise/pulls/122)）修复：抽出 `entry_reactive._loop_breaker_tripped`
供反应式消息与 `target_is_self=True` 交互原语两条入口共用，避免"只写了一处"再度发生。

## 更新（2026-08-12，用户 grill）：`is_bot` 的判定能力边界是协议级的，OB11/QQ 场景基本用不上

`ConversationInput.is_bot`/`EnvironmentSignal.is_bot` 都是"适配器判定并声明"，但**判不判得出这个信号
完全取决于账号协议**：OneBot v11/QQ 场景常见的是"用户账号跑机器人程序"（userbot 桥接），协议本身
不携带"这是不是机器人账号"这个字段，适配器没有可靠依据能如实声明——当前唯一的参照适配器
（`onebot_v11_adapter.py`）只能恒 `False`，issue #117 落地的这整套死循环熔断在纯 OB11/QQ 部署下
基本打不着。这不是本片实现的缺陷：熔断的判定逻辑与阈值接线在任何部署上都一致，缺的只是"适配器
判不判得出这个信号"这一前提，与 `to_environment_signal`/`to_online_status_change` 面临的是同一类
能力门控局限（design.md/ADR-0026 已有先例："适配器不实现真实判定则整特性静默降级"）。换到 Telegram
Bot API 这类原生带 `User.is_bot` 字段的平台，适配器只需如实转发，机制立刻生效——`is_bot` 字段与
这套熔断机制本身仍是站得住的港口设计，只是当前唯一的真实参照实现用不上。权威解释见
`ConversationInput.is_bot` 字段文档。

## 更新（2026-08-17，issue #101 文档批）：补链接到 ADR-0029，纯文档回填

决策节 tier-2 条目"显著者作**群 tick 的 event-driven 触发源**"（本文件第 27-29 行）
描述的机制代码是对的（[ADR-0029](0029-unified-trigger-pipeline.md) 明确把事件触发改成
用全量上下文，`EnvironmentSignal` tier-2 显著信号被统一门控管线接住）；落差纯在文档，
根因是两份 ADR 互不指向——本文件全文零处提及 ADR-0029，ADR-0029 的"取代/关系"节也漏了
点名本 ADR（只列了 0017/0006/0007/0023）。已在 ADR-0029 的"取代/关系"节补上这条指回。
这条本身价值低，但它暴露的机制问题值得单独记一句：本仓"取代/关系"节是**单向登记**，
被取代方不一定知道自己被取代了——写新 ADR 时若涉及取代/统一某条既有决策，双向补链接。

## 更新（2026-12-08，重建版补齐）：`is_bot` 上报与共享熔断接线

重建版此前只有 `InboundEvent.is_bot`/`EnvironmentSignal.is_bot` 两个恒 `False` 的字段，既没有
适配器上报，也没有熔断计数。本次按 2026-08-12 两节补齐：

- `onebot12.is_bot(raw)` 读 `sender.is_bot`（缺省再看顶层），`normalize`、`environment_signal`
  与 `to_interaction` 统一转发；`InteractionEvent` 新增 `is_bot` 字段，封掉当时"交互原语
  携带不了来源"的残余缺口。
- `target_is_self=True` 交互建 `InboundEvent` 时带 `is_bot`，`target_is_self=False` 交给
  `environment_tick(..., is_bot=)` 落到合成事件；`_note_source(chat, is_bot)` 由反应式消息与
  两条交互分支共用——人源清零、智能体源连续累加，超过
  `DXKUMA_LOOP_BREAKER_THRESHOLD`（默认 5，0 关闭）即丢弃，计数按 chat 内存保存。
- 智能体源同时跳过 tier-1 群氛围 EMA（`_ambient_beat`），兑现"真人源才喂速率"。

**边界照旧**：OB11 协议通常没有 `is_bot`，缺省按真人源，所以纯 QQ 部署下熔断基本打不着；
这是 2026-08-12 用户 grill 已定的能力门控局限，不是本次实现缺陷。状态 notice（typing/online）
与 `AmbientTelemetrySignal` 暂不计入熔断。

## 更新（2026-08-18，issue #108 grill Q3）：环境遥测拆独立类型，堵住 chat_id 误标泄漏

「更新（2026-07-11 第三方项目对照 grill 第三轮）」节原计划给 per-user 环境遥测新建独立信号类别、
与 `EnvironmentSignal` 区分，但实现复用了同一个契约（不新增字段/类型），识别靠插件名白名单
（`DXKUMA_AMBIENT_TELEMETRY_PLUGINS`）。issue #108 查漏 grill 核实：这不只是措辞不精确——**是真实
可能发生的隐私泄漏**。

`EnvironmentSignal.chat_id` 必填，但遥测本质是 per-user（一台私人摄像头/设备感知流对应一个用户，
不对应一个会话），本仓只能"挑一个会话当呈现载体"塞进这个字段，代码对这个值不做任何校验或限制。
`environment_pipeline.py::_process_environment_signal` → `runtime_loop.py::run_environment_signal`
→ `_flush` → `egress.send(chat_id, ...)`：若门控判定"开口"，回复会真实发送进 `chat_id` 指向的会话——
**填成群聊，基于私人遥测生成的回复就会真实发进那个群、全体成员可见**。本 ADR 原有的隐私边界论证
（"tier-2 反应只回到同一 chat，不产生跨语境泄露"）建立在"chat_id = 信号发生地"这个旧前提上，
per-user 遥测打破了这个前提，此前无人回头修订这条论证。

**决策：环境遥测拆成独立类型 `AmbientTelemetrySignal`，不带 `chat_id` 字段，只带 `user_id`。**

```python
@dataclass(frozen=True)
class AmbientTelemetrySignal:
    """per-user 环境遥测（本节，issue #108 grill Q3）——与 EnvironmentSignal（群内旁观事件，
    per-chat_id）在类型层彻底分开，不共享字段。"""

    user_id: str
    content: str
    plugin_name: str
    # 其余字段（importance/sensitive 等）与 EnvironmentSignal 对应字段同形状，实现期对齐
```

**目标 chat_id 由处理管线机械推导，不接受适配器传入，从类型层面排除误标进群聊的可能**：本仓私聊
`chat_id` 恒为 `f"{user_id}.p"`（`proactive_reconnect.is_private_chat_id` 已确立的既有约定，
`entry_drive_tick.py`/`delta.py`/`cross_platform_pull.py` 等多处复用同一约定），处理
`AmbientTelemetrySignal` 时直接拼出这个值当目标 chat_id，不新增任何"user_id→私聊chat_id"的适配器
侧映射机制或 port 方法——**这不是加一道校验，是把"能不能填群聊"这个自由度从类型上删掉**。

`is_ambient_telemetry`/插件名白名单识别机制不变，只是识别出的信号从此构造成 `AmbientTelemetrySignal`
而非塞进 `EnvironmentSignal`。`EnvironmentSignal` 的类文档（"同群其它插件产出的旁观事件"）恢复原义，
不再需要容纳 per-user 语境。

## 更新（2026-08-18，issue #155 grill）：tier-1 氛围恒感的输入源扩展到普通群聊消息本身

本 ADR 决策节 tier-1 条款原文覆盖的是 `EnvironmentSignal`（同群**其它插件/命令产出**的旁观
事件）——普通群聊消息本身走的是并列的 `ConversationInput` 类型，两条路径此前互不相交
（决策节"永不把它当 `<message>` 渲染"一句正是在划这条界）。[ADR-0032](0032-group-slow-interrupt-opt-in.md)
（群内插句嘴 opt-in）核实：tier-1"活跃度/热闹度（无内容）→ 喂情感态 EMA、常开、零风险"这套
模式同样适用于群内**非 @ 消息本身的到达信号**，且不应该受 ADR-0032 的 opt-in 限制——真正有
隐私分量的是"读内容判断要不要接话"，"消息到达"这件事本身不读内容，跟本条款既有的 tier-1
氛围恒感是同一类信号，理应常开。

**决策：tier-1 氛围恒感的输入源从"仅 `EnvironmentSignal`"扩展到"`EnvironmentSignal` +
群聊非 @ 消息到达信号"**，两者共用同一套"无内容、常开、喂 per-chat 情感态传染 EMA"处理
逻辑，不新造并行机制。群聊非 @ 消息到达信号具体如何产出（新 matcher 还是复用既有
`_interrupt_silence_window_on_any_message` 的事件入口）留给实现票，本条款只定"这类信号
应该被 tier-1 消费"这件事本身。

## 更新（2026-08-21，全ADR设计合理性对抗审查）：tier-2 在统一预算下的优先级未处理

本 ADR 把 tier-2（旁观其它插件/命令产出的显著信号）定性为 P2 优先级、天然吃沉默预算，当时
"拒绝了"节否决了为其单独开辟资源账本。[ADR-0029](0029-unified-trigger-pipeline.md) 此后把
沉默预算覆盖面扩到"所有触发源"，tier-2 这类低优先级信号从此与@/私聊等核心场景共享同一个
预算令牌桶，没有优先级区分。详细讨论见 ADR-0029 对应更新节。

## 更新（2026-08-21，issue #186 grill）：并入 issue #180 统一实现

grill 时核实：本条与 [issue #180](https://code.srcz.one/ProjectKuma/arise/issues/180)
（氛围性触发源统一节流/优先级机制）是同一个模式——新引入的低优先级触发源共享预算无
区分，只是 tier-2 结构上走 `environment_pipeline.py`，与贴纸学习/插句嘴的代码路径不同。
**issue #186 已关闭，追踪统一移到 [issue #180](https://code.srcz.one/ProjectKuma/arise/issues/180)**
（该票 AC 已显式要求测试覆盖 tier-2 路径，避免只按字面实现贴纸学习/插句嘴而漏掉本条）。

## 更新（2026-12-08）：tier-2 改用独立低优先级预算池

随 issue #180 收尾，tier-2 环境信号（`ENVIRONMENT_SIGNAL`）不再与 @/私聊共享默认沉默预算，
改与插句嘴共用 `interrupt` 池；容量/回填与实现细节见 ADR-0029 同日更新。

## 更新（2026-12-08）：nonebot 平行感知不做（范围裁定）

本仓**不实现**本 ADR 的 nonebot 平行感知——即不写 `@event_postprocessor` 这层额外的平行采集面。

**不做平行感知 ≠ 平台进来的感知不算环境信号**：平台本来就会送到入口的事件（如 poke/reaction、
其他插件/命令事件）只要经现有事件入口进来，仍按本 ADR 的 `EnvironmentSignal`/`AmbientTelemetrySignal`
**分型**处理，tier-1/tier-2 的语义与消费规则照旧适用，不因为少了 postprocessor 就降格成普通消息。
区别只在采集通道：走既有入口，不再另起一条 postprocessor 平行通道。

本仓暂不实现的是这些信号的**采集接线与消费**（当前还没有这类平台事件入口接入）；没有真实事件源时
先建采集面只有空转成本。ADR 保留全文作为接入与将来恢复的参考；门 4 验收从“环境信号未接”细化成
“平台信号入口未接”，不再把平行感知算作遗留。

> **2026-12-10 二轮复核**：入口已部分接入——poke/reaction 经 onebot12 notice →
> `environment_signal` → `environment_tick`；`AmbientTelemetrySignal` 零消费方，见
> [gaps.md](../gaps.md) 第 5 项。**2026-12-11 已收口**，见下节。

## 更新（2026-12-11）：遥测接真实入口（私聊状态 notice）

不再等外部 VLM/设备源：能真实到达入口的私聊 `typing`/`input_status` 与 `online`/`presence`/
`friend_online` notice 先按遥测分型接上，同时兑现 tier-1/tier-2 两档语义。

- `onebot12.ambient_telemetry` 只在无 `group_id` 时构 `AmbientTelemetrySignal`；`typing`/
  `input_status` 记 `significant=False`，只喂 tier-1 速率；三种上线名记显著，照样进 tier-2
  drive 候选。群内状态 notice 不算遥测（状态注入仍按 [ADR-0026](0026-realtime-presence-status.md)
  的私聊限定）。
- 类型补 `platform` 字段：重建版 chat key 是 `platform:scope:native_id`，没有旧版
  `f"{user_id}.p"` 约定；目标私聊仍由消费方按 `platform`+`user_id` 机械推导，来源不传 chat。
- 消费在 `entry_reactive._telemetry_tick`：恒 `_ambient_beat`，显著才
  `service.telemetry_tick`；`is_bot=True` 整条跳过（与群内真人源规则一致），仍不计入熔断
  （2026-12-08 节末）。
- 受 `DXKUMA_READ_STATUS` 总开关约束；capability 位只关状态注入，不关遥测。

## 底物差异（本仓）

- _`EnvironmentSignal`/`AmbientTelemetrySignal` 的分型与 tier-1/tier-2 语义不变_；产出通道改为既有事件入口，不写 postprocessor 平行感知（2026-12-08 裁，见上）。
- 易逝不入库、智能体源熔断、隐私分型全部保留。

## 落点

- 模块：`presence/environment.py`, `adapters/postprocessor.py`
- 测试：`tests/presence/test_environment.py`
- 迁移门：4

## 更新（2026-12-22，用户口令）：戳一戳统一改走环境路径

用户当日口令：把 `to_me` poke 也算成环境而非唤醒。据此所有 poke（`target_is_self=True/False`、
群聊/私聊）统一经 `environment_tick` 进入环境路径，不再走 reactive 唤醒；reaction 命中本人仍走
reactive `submit`。

- `InteractionEvent` 新增 `wakes: bool = True`；`to_interaction` 对 poke 设 `wakes=False`。入口
  （`entry_reactive._on_notice`）仅 `target_is_self and wakes` 走 reactive `interaction()`，其余转
  `environment_tick`。未注册 kind 的丢弃规则不变。
- `onebot12.environment_signal` 兜底同步移除“戳本人返回 `None`”的特判，poke 分支一律返回
  `EnvironmentSignal`（registry 命中时仍提前返回，兜底保持一致）。
- 此前更新节中“命中本人 poke/reaction 走 interaction/reactive”的边界描述对 reaction 继续有效，
  poke 部分由本节替代。
