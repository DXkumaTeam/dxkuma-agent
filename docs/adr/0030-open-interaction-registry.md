# ADR-0030 交互原语开放化：ingress registry 取代 core 固定 kind

> **移植自**旧规格 `docs/adr/0030-open-interaction-registry.md`（2026-12-05）。
> **定性**：改形（语义按下方底物差异改写；代码全部重写）。
> **底物**：Claude Agent SDK 回合、nonebot＋alconna/uninfo/all4one、无通道/CLI/常驻会话。

## 背景

idea grill（other/ideas.md「激进反耦合」）指出：`poke`/`reaction` 这套交互原语（ADR-0023）高度绑定
QQ 生态位，其它平台大多没有同构功能，却被 core 当作**封闭集合**深度理解——固定 `kind: Literal["poke",
"reaction"]`、core 写死渲染成 `<poke>`/`<reaction>` 标签、四个具名能力位（`poke`/`poke_send`/
`reaction_receive`/`reaction_send`）。这与"适配器才是知道自己有哪些能力来源的一方"（ADR-0019 工具 port
的核心哲学）方向相反，且已有强先例：ADR-0003（issue #28 更新）把 egress 侧 inline 标签
（`@all`/`@user`/`@face`）从 core 固定方法改成了 注册的开放 registry（`tag_renderers`），并明确
写下"registry 里有没有注册本身就是该平台支不支持这个标签的完整信号"这条原则，同时留言"ingress 侧
`<poke>`/`<reaction>` 未来若要统一格式另开 issue/ADR"。本 ADR 就是那个后续。

## 决策

**ingress 侧交互原语从 core 固定 kind 改为 注册的开放 registry**，对称套用 ADR-0003 已验证的
egress 模式：

- **`ConversationInput.interaction` 改为开放形状**：`{kind: str, target_is_self: bool, actor_id: str,
  target_id: str | None, payload: dict}`，取代原封闭 `InteractionEvent{kind: Literal["poke",
  "reaction"], target_message_id, emoji}`。`kind` 是任意字符串，core 不理解其语义。
- **`target_is_self` 由适配器判定并上报**：适配器拿着原始平台事件和自己的 bot user_id，判断这一下是
  不是冲着智能体本人来的；core 只吃这个布尔值做路由，不参与判断、不理解 `kind` 具体是什么。
- **路由不变，机制变了**：`target_is_self=True` → 走 [ADR-0029](0029-unified-trigger-pipeline.md) 的
  统一评估管线（事件触发、全量上下文）；`target_is_self=False` → 走 ADR-0014 的 `EnvironmentSignal`
  （`actor_id`/`subject_id` 复用 ADR-0014 2026-07-10 更新新增的字段）。ADR-0023"命中本人走 reactive、
  旁观走环境信号"这条边界判断本身不变，只是判定者从"core 按 `kind` 认" 改成 "适配器直接上报布尔值"。
- **渲染改为 注册**：新增 `Ports.interaction_renderers: dict[str, IngressInteractionRenderer]`，
  启动时按 `kind` 注册渲染函数（`render(payload: dict) -> str`）。core 仍拥"信封"——
  固定包一层 `<interaction kind="{kind}" sender_id="..." sender_name="..." time="...">{适配器渲染内容}
  </interaction>`，与 `<message>` 保持同一套入口序列化外壳；里面具体写什么完全是适配器的事。第三方
  事件（`target_is_self=False`）不需要这套渲染机制，直接复用 `EnvironmentSignal` 现有的通用表示。
- **`poke`/`reaction` 不作为 core 内置预注册项保留**：彻底清空，两者变成适配器自己注册的普通 registry
  成员，与未来任何新增交互原语（如某平台的"超级表情回应"）地位相同，不享有特殊待遇。
- **四个具名能力位整体移除**：`poke`/`poke_send`/`reaction_receive`/`reaction_send` 从能力探测
  （`probe()`）中删除——"registry 里有没有注册"本身就是支不支持的完整信号，避免布尔位与注册表状态
  不同步，与 ADR-0003 对 `@all`/`@user`/`@face` 的处理原则相同。egress 侧（`poke_send`/`reaction_send`
  对应的"发一次戳一戳/回应"能力）不再是 core 认识的具名能力位，改走 [ADR-0019](0019-tool-port.md)
  工具 port——适配器把"发送交互原语"注册成普通自定义工具即可，core 全程当黑盒透传，跟本 ADR ingress
  侧的开放化方向一致，不需要 core 侧再开一套对称的 egress registry。

## 拒绝了

- **`poke`/`reaction` 保留为 core 内置预注册 kind**（向后兼容，适配器不用重新注册就能用）：讨论中
  考虑过，最终选择彻底清空——保留特例等于承认"这两个 QQ 概念天生比其它平台的交互原语更特殊"，与本
  ADR 的出发点（QQ 耦合本身就是问题）矛盾。
- **新开一对 `poke_observe`/`reaction_observe` 能力位服务第三方场景**（ADR-0014 2026-07-10 更新一度
  采纳的方案）：同一个平台事件监听器，只是上报范围从"仅命中智能体本人"扩大到"群内任意一次"，没有
  独立开位的必要；随本 ADR 把整套能力位都移除，这个方案连同其依赖的能力位机制一起作废。
- **适配器完全控制渲染信封**（不只是 payload，连 `<interaction>` 外壳本身也由适配器决定）：会丢失
  "跟 `<message>` 同一套入口序列化机制"这条一致性——模型阅读上下文时至少要能从统一外壳认出"这是一条
  交互事件"，具体内容才是适配器的事，对称于 egress 侧 `TagRenderer` 只管标签内容、不管标签是否存在
  这层机制归属。

## 取代 / 关系

- **取代** [ADR-0023](0023-directed-interaction-primitives.md) 的核心决策——封闭 `InteractionEvent`
  与四个具名能力位不再是权威定义；ADR-0023 关于"命中本人 vs 旁观"边界判断的背景论证保留有效。
- **更新** [ADR-0004](0004-capability-abstraction.md) 能力集：移除 `poke`/`poke_send`/
  `reaction_receive`/`reaction_send` 四位。
- **修正** [ADR-0014](0014-environmental-awareness.md) 2026-07-10 更新："复用能力位，不新开一对"那条
  已被本 ADR 取代——第三方交互事件现在也走同一套开放 registry（`target_is_self=False`），不再依赖
  任何具名能力位判断。`actor_id` 字段本身保留有效。
- **延续** [ADR-0003](0003-reply-protocol-ownership.md)（issue #28 更新）的 registry 模式，从 egress
  侧对称套用到 ingress 侧，是同一条设计原则的两次应用，不是两套独立机制。

## 更新（2026-08-03，issue #104 实现期）：整份已实现

本 ADR 此前**整份未落地**——它是 2026-07-29 那轮全 ADR 查漏的起因，却因为被当作"标定
种子"写进扫描 prompt（明确让扫描者不要重复报告），既没被报告也没被开票，直到有人追问
"还有待办吗"才发现。issue #104 落完全部决策面。

### 实现期定下来的四件本 ADR 没写的事

- **`IngressInteractionRenderer` 是一个裸的 `Callable[[dict], str]`**，不是像 egress 侧
  `tags.TagRenderer` 那样的 dataclass。差别在 `description` 字段：那个字段是给模型看
  "你可以用哪些 inline 标签"的用法提示，入站方向没有这回事——模型只是读到渲染结果，
  不需要知道有哪些 `kind` 可用。
- **交互原语怎么进 core：新增 `IngressPort.to_interaction(event) -> ConversationInput | None`
  - 一个 `@event_postprocessor` 入口。** 本 ADR 只规定了 `ConversationInput.interaction`
    的形状，对"它从哪儿进来"完全沉默，而在此之前那个字段在生产里恒为 `None`（唯一构造
    入口 `to_conversation_input` 只在 `on_message` 里调，而戳一戳/表情回应是 notice）。
    形状沿用同 port 内 `recalled_message_id`/`to_environment_signal` 那套"同一 ingress port
    内归一化、不是则返回 `None`"的既有先例。挂 postprocessor 而不是 `on_notice()`：
    交互原语在 OB11 上是 notice，但那是 OB11 的形状，本 ADR 的出发点就是不把 QQ 的形状
    写进 core。
- **未注册 `kind` 的拦截点在入口，不在渲染层。** 本 ADR 只说了渲染改由 注册，没说
  未注册时怎么办。实现期先只做了渲染层剔除（`render()` 返回 `None`），两轴 review 抓到
  这不够：事件照样入队、跑完两级门控、发起一次 LLM 调用，而那一轮的 context 里一条
  user 消息都没有，模型凭空编一句发出去。**与 ADR-0003 那条 registry 先例的形状差别
  在这里**——未注册的 inline 标签只是从**已经决定要发的一段文本**里被抠掉，而这里被
  抠掉的是**触发本身的全部内容**。两层都保留：入口那道保证不触发，渲染那道保证即便
  从别的入口进来也不会变成空占位。
- **第三方交互转 `EnvironmentSignal` 时 `plugin` 取 `"interaction"`**（core 自选常量，
  `environmental_awareness.INTERACTION_SIGNAL_PLUGIN`）。`plugin` 的语义是"这条信号打
  哪来"，而交互原语来自平台本身、不来自某个插件；具体是哪种交互由 `action`（即 `kind`）
  承载，两者合起来正好是 tier-1 抗刷判定的 `stimulus_label`（`"interaction:poke"`）。
  已知代价：若把自己的某个遥测来源也命名为 `interaction`
  （`DXKUMA_AMBIENT_TELEMETRY_PLUGINS`），这批信号会被 `is_ambient_telemetry` 误判成遥测
  而跳过 tier-1。默认名单是空集，且这个撞名要配置者主动写出来，没有为此加前缀。

### 一处本 ADR 的表述与实现的偏离

「`target_is_self` 由适配器判定并上报，core 只吃这个布尔值做路由」这句在实现里是**完整
兑现**的：两种取值都从 `to_interaction` 进来，为假时由 core 自己转成 `EnvironmentSignal`
（`actor_id`/`target_id` 分别落到它的 `actor_id`/`subject_id`，正是本 ADR 决策节点名的那
层复用），适配器不需要自己选通道。

实现期一度只做了"为假就不进反应式批次"，并给出理由"core 造不出 `EnvironmentSignal`，
那个类型要 `plugin`/`action`，是 core 手上没有的信息"——**这个理由是错的**，复核实跑推翻：
`action` 就是 `kind`，`chat_id`/`time` 都在手上，只差 `plugin` 一个 core 自选常量。留档
在这里是因为这属于本仓反复犯的那一类错（给不做的分支配一个听起来合理但错误的理由）。

### 一条有意没做的

**戳一戳不撤销沉默窗口。** `chat_id` 上若有一条不经 `_pending_flushes` 的待发消息正在
沉默窗口里等（环境信号 tier-2 / Callback 送回 / 即刻追问三条路都是这样），一次戳一戳
不会撤掉它，于是那条和本轮回复会一前一后都发出去；换成一条普通消息则会被撤掉
（`_interrupt_silence_window_on_any_message` 只认 message 类型事件）。

不改的理由：CONTEXT.md 给沉默窗口写的触发条件是"窗口内这个 chat 里任何人**发言**即撤销，
补位而非抢话"——戳一戳不是发言，把它算进去是扩展一条已拍板机制的触发面，不该由实现方
顺手定。**尚未开票。**

### 文档侧对账

- ADR-0004 的四位移除更新节**在本票之前就已经写好了**（2026-07-10 那次），不需要重复追加。
- 本次一并修掉的过期引用：ADR-0012 落地节两处"六个裸的平台调用"计数（两个被点名的方法
  已删，现存四处；按仓内惯例**删掉数字**而不是改数字）、ADR-0020 的
  `capabilities.poke_send` 先例引用、CONTEXT.md「环境信号」条里"第三方 poke/reaction
  复用既有能力位"那句、design.md 两处仍在描述封闭形状与旧能力位清单的地方。

## 更新（2026-12-08）：出站引用/表态

- `reply` 的 `quote_message_id` 现在必须命中本批入站事件或本人本会话已发消息，否则拒绝，
  避免跨会话/瞎填引用。
- 新增 `react` 工具（仅 sender 有 `react` 时注册）：OneBot 走 `set_msg_emoji_like`，
  数字 id 走 `emoji_type=1`、unicode 走 2；目标同样限本会话；成功写 `reaction_sent` 审计。
- `react` 计入豁免轮且刹车第二层仍放行，可与 `reply`/`commit_memory` 一起收尾。
- 同一更新追加 `poke` 工具：群里走 `group_poke`、私聊走 `friend_poke`，`user_id` 缺省取
  当前发言人；成功写 `poke_sent` 审计。与 `react` 相同，仅 sender 有 `poke` 时注册。

## 更新（2026-12-08）：入站 registry 落地

重建版此前只有出站四件（见上一节），入站仍是 `entry_reactive._on_notice` 里写死的
poke/reaction 分支。本次按本 ADR 补齐：

- 新增 `adapters/interactions.py`：`InteractionEvent{chat, kind, actor_id, target_id,
  target_is_self, payload}` 开放形状、`InteractionRegistry.render(kind, payload) -> str | None`、
  `to_interaction(raw, self_id) -> InteractionEvent | None`（OneBot notice 转换）。
- 入口改走 registry：`to_interaction` 命中后再 `REGISTRY.render`，渲染为 `None` 即丢弃；
  `target_is_self=True` 走 reactive `submit`，否则转 `environment_tick`。未注册 kind 与
  `is_add=False` 的撤回都不触发回合。
- 出站不动：`executor_sdk` 的 `react`/`poke` 工具与 `runner/interactions.target_ok` 照旧；
  `adapters/interactions.py` 只注入站。
- `onebot12.environment_signal` 保留：普通 notice 的旁观信号仍经它，poke/reaction 分支
  在 registry 命中后已提前返回，形成兼容兜底。

**一处偏离**：reaction 的 `target_is_self` 不是适配器独立判定的——OneBot 的
`group_msg_emoji_like` 只给 `message_id`，是否本人所发只有 core 的 sent log 知道。因此
`to_interaction` 对 reaction 恒报 `False`，由入口在渲染后查 `sent_log.by_message` 覆写。
poke 的 `target_id` 与 `self_id` 都在事件里，适配器直接判。这与本 ADR「适配器上报布尔值」
的字面不符，但符合其分工：判定需要 core 状态时，core 补判。

## 底物差异（本仓）

- `kind` 由适配器能力＋MCP 工具承载；`target_is_self` 由适配器判，旁观转 EnvironmentSignal。
- 未登记 kind 整条丢弃；出站交互仍走工具。

## 落点

- 模块：`adapters/interactions.py`, `tools/interactions.py`
- 测试：`tests/adapters/test_interactions.py`
- 迁移门：4

## 更新（2026-12-22，用户口令）：poke 不计唤醒，统一走环境路径

用户当日口令：把 `to_me` poke 也算成环境而非唤醒。`InteractionEvent` 新增 `wakes: bool = True`，
`to_interaction` 对 poke 设 `wakes=False`；入口 `_on_notice` 改为仅 `target_is_self and wakes`
走 reactive `interaction()`，其余（所有 poke、旁观 reaction、其他 `wakes=False` 交互）转
`environment_tick`。reaction 命中本人（`sent_log.by_message` 覆写 `target_is_self=True`）因默认
`wakes=True` 仍走 reactive。`onebot12.environment_signal` 的兼容兜底也不再排除戳本人。原决策中
“`target_is_self=True` 走 reactive、旁观走环境”的表述对 reaction 保持有效，poke 按本节改走环境。
