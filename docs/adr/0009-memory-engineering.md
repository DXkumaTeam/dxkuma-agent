# ADR-0009 记忆工程：向量必备 + 三因子召回 + 两层注入 + 归档拆分 + delta 真增量

> **移植自**旧规格 `docs/adr/0009-memory-engineering.md`（2026-12-05）。
> **定性**：改形（语义按下方底物差异改写；代码全部重写）。
> **底物**：Claude Agent SDK 回合、nonebot＋alconna/uninfo/all4one、无通道/CLI/常驻会话。

## 背景

研究判定"上下文/记忆工程"是旧实现相对 SOTA 唯一的纯工程债、投入产出比最高。旧实现缺陷：归档器把
~60 条原文拼成单 blob 整块召回、episodic 与 archive 混同一 collection、召回只按向量相似度（无 recency/
importance/去重）、delta_buffer 每轮写全量 `state.messages`（名 delta 实 full）。

## 决策

- **向量必备**：core 记忆检索假设总有向量后端，召回**单一路径、无无向量降级分支**。具体后端（SQLite 向量扩展/
  pgvector/Qdrant）→ 选型 grill。
- **三因子召回**：`score = w1·recency_decay(真实时间) + w2·importance/10 + w3·向量余弦`（Generative Agents 范式）。
  **`importance` 写入时 LLM 打 1-10**，搭 sensitive/参与者打标同一趟便车，零额外调用。
- **归档拆分**：episodic 与 checkpoint archive **拆两 collection**；archive **blob 分条化**（治整块召回）。
- **Delta 真增量**：只写本轮新增，非每轮全量 `state.messages`。
- **两层注入**：稳定前缀（system persona + 会话起始冻结的记忆/关系/情感态快照，保 prefix-cache）+ 可变尾部
  （`update_profile` 等用户显式纠正，当轮即时生效，下轮并入快照、尾部清空）。
- **敏感度/知情-gate 领域决策继承**（旧 ADR-0008/0009）：非敏感全局、敏感封 source_ctx(+该用户私聊)，
  写入 LLM 打标 fail-closed + 类目硬覆盖；事件独立对象 + 知情者引用。**fail-closed 扩展到所有自主写持久状态路径**。

## 拒绝了

- **向量可选 + 无向量降级**（早先推荐，FTS+recency+importance）：更低部署门槛，但用户取舍为召回质量与算法简洁
  付部署依赖代价，**被本决策取代**。
- **纯无向量结构化召回**：最轻，但丢"你说过类似的话"语义回指的活人感。
- **importance 启发式打分**：零 LLM 但粗（平淡陈述的大事被低估）；写入本就过一趟 LLM 打标，启发式反多一层。
- **一刀切冻结注入**（无可变尾部）：prefix-cache 最优但"刚纠正名字下句还叫错"破即时真人感。
- **每轮全动态注入**：即时性最好但 prefix-cache 频繁失效、成本高。

## 取代

治旧 ADR-0008 未覆盖的归档层缺陷；新增"向量必备""两层注入""importance 打分""delta 真增量"约束。

## 更新（2026-07-03 选型 grill，见 ADR-0011）

deferred 的向量/embedding 已定：

- **向量后端 = Qdrant**（`qdrant-client` async 直连，弃 langchain 包裹）；结构化持久化 = Postgres via `nonebot-plugin-orm`。
- **embedding = API 非本地**，默认 `text-embedding-3-small`(1536)（config 可换，中文敏感部署可 swap DashScope v3/v4）。
- **新增域规则（硬）**：collection 维度建库固定，**embedding 模型+维度每部署一次性冻结；换模型 = 全量 re-index 迁移**，
  模型/维度 config 绑定，collection 创建读同一份 config。

## 更新（2026-07-06 话题记忆 grill，见 ADR-0015）

**"向量必备，无降级分支"仅约束本 ADR 的三因子语义召回路径**（画像/事件记忆/归档）。新增的 Knowledge（学习型
话题记忆）用纯关键词/字符串匹配、不进 Qdrant——这不是本 ADR 的降级分支，而是不同检索语义（确定性触发 vs
模糊排序召回）本就不该共用同一套存储。详见 [ADR-0015](0015-topic-memory-knowledge-and-persona-lore.md)。

## 更新（2026-07-06 时间感 grill，见 ADR-0018）

**冻结快照新增"距上次交互"字段**，与 persona/记忆/关系/情感态快照并列，复用 Recall 冷场计时/自发目标
"久未联系"已追踪的数据源（不新开存储）。纯声明性文本，不参与三因子召回打分、不影响 embedding/向量决策。
详见 [ADR-0018](0018-temporal-awareness.md)。

## 更新（2026-07-08 第三方项目对照 grill）：晋升通道 + 检索评测 + 压缩容错

对照 8 个第三方陪伴智能体项目（详见
[docs/research/2026-07-08-other-projects-survey.md](../research/2026-07-08-other-projects-survey.md)）
后，在既有决策之外补三条：

- **新增 tentative→confirmed 自动晋升通道**（参考 MemoryConstellations，MIT）：此前实现里 tentative
  桶只能被 `update_profile` 工具显式改写，**没有自动转正路径**，实质上会永久停留待确认。新增：当同一
  事实在**≥N 个独立日期/独立压缩批次**（而非同一次对话内反复重申）中被独立提炼命中，自动晋升为
  confirmed。**晋升后的 confirmed fact 必须标记来源**（`source: user_confirmed | auto_promoted`），
  供 `/why` 与后续排查区分"用户亲口认的"与"系统自己攒出来的"，两者可信度语义不同不应混为一谈。
  fail-closed 原则同样适用：证据不足则维持 tentative，不强行凑数。N 的具体数字留实现期按 ADR-0011
  阈值三层分类标定。
- **补充检索质量评测集要求**（参考 kimi-core `eval/`，AGPL-3.0-or-later，仅借鉴评测方法论非代码）：
  三因子召回（本 ADR）需在实现期把排序逻辑抽成**单一纯函数入口**（如
  `score_memories(candidates, now) -> ranked`），前置条件满足后建立 hit@k / MRR / 负控（expectNone）
  用例集，按关键词谓词标注（不绑 row-id，可跨 reseed 存活），每次回归写入趋势记录。这是"可测性"
  （[ADR-0010](0010-operations.md)）在记忆检索这一具体子系统上的端到端落地，此前只有纯函数级单测，
  没有检索排序正确性的回归网。
- **Delta Buffer 压缩失败自愈降级**（参考 YoSanYa，AGPL-3.0）：`compress()` 调用的 LLM 请求连续失败
  时，`run_delta_compression_cycle` 应能降级为"整批 delta 原样转存为低置信度 tentative 记录（不提炼，
  只保留原文）+ 标记该 chat 待重试"，而非静默丢弃或阻塞后续 chat 的处理；降级状态需要能被自愈机制
  探测并在服务恢复后重新尝试正常压缩。此前实现未定义压缩 LLM 调用失败的处理路径。

## 更新（2026-07-10 MemPalace 项目对照 grill）：事件记忆新增 occurred_at 区分真实发生时间

对照 MemPalace `authored_at`（内容实际写就的时刻）与 `filed_at`（内容被挖掘/写入索引的时刻）的区分
设计（详见 [docs/research/2026-07-10-mempalace-survey.md](../research/2026-07-10-mempalace-survey.md)）
——两个时间戳通常一致，但延迟导入场景会脱节。排查旧实现是否有同类脱节：

- **Delta 压缩管线延迟**（几分钟到几小时）：偏差量级可忽略，不单独处理。
- **跨平台资料拉取**（[ADR-0027](0027-cross-platform-profile-pull.md)）：智能体周期性拉取用户 QQ空间/
  朋友圈等历史内容，可能是几个月甚至几年前发布的。若写入事件记忆时打的时间戳是"抓取时刻"而非"原始
  发布时刻"，`recency_decay` 会把陈年旧事当刚发生的事参与三因子排序，系统性破坏三因子召回"recency
  反映记忆离现在有多久"的设计前提。

新增 `events` 表可选字段 `occurred_at`（缺省等于 `created_at`），`recency_decay` 优先读 `occurred_at`。
**范围钉死事件记忆**——唯一同时"能追溯真实发生时间"且"参与三因子排序"的记忆对象。画像（confirmed/
tentative 桶无单条时间戳概念，只有画像级"最后更新时间"）与 Knowledge/Persona Lore（触发注入不吃
`recency_decay`，只认关键词/日期匹配）不受影响，不新增字段。

### 拒绝了（本轮追加）

- **为 Delta 压缩管线延迟单独处理**：几分钟到几小时的偏差量级可忽略，不值得为此加字段——只有跨平台
  拉取这种"数月/数年"量级的偏差才值得处理。

### 拒绝了（本轮追加）

- **"向量必备，无向量降级路径"维持不变**：ackem（AGPL-3.0+CLA）用 9 路信号扩散在向量库不可用时
  优雅降级至关键词+TF-IDF，但那是应对"零配置桌面应用、用户本机可能没装向量库"的产品形态刚需；旧实现
  默认后端是本仓部署的 Postgres+Qdrant（[ADR-0011](0011-technology-selection.md)），不存在
  "运行时突然没有向量库"的故障场景，加降级路径只会徒增两套排序逻辑的维护成本，不采纳。
- **记忆巩固信号 activation_count**（Pulse，未见 LICENSE 文件）：命中越多衰减越慢，作为三因子外的
  第四信号。会形成"热门记忆更热、冷门记忆永远沉底"的马太效应，与 importance 语义重叠（真正重要的
  事件本就该在写入时被打高 importance，不需要靠命中次数二次修正），且需要给"事件独立对象、仅追加"
  的现有模型加一个可变命中计数器，改变了事件记忆的不可变倾向，不采纳。
- **记忆退休生命周期分级物理清理**（MemoryConstellations：冷却→冻结删向量→墓碑仅留证据链）：概念上
  与"自然遗忘曲线（低 importance+高 age 降权）"互补而非重叠（一个是排序降权，一个是物理清理腾成本），
  但当前无真实使用数据支撑"存储/向量成本何时会成为问题"，遵循 ADR-0011"具体阈值待真实数据标定"的
  既定节奏，本轮不引入，留待后续有运营数据后再评估。
- **Delta Buffer 触发轴从单一 apscheduler 固定间隔升级为多轴独立节奏**（MemoryConstellations：静默/
  固定tick/空闲/情绪尖峰四轴+零LLM/LLM深循环预算隔离）：DeltaCompressor 已上线（PR #16），现有固定
  间隔机制没有真实使用数据证明不够用，本轮不重构已上线代码，留待后续有运营数据后再评估。

## 更新（2026-07-11 第三方项目对照 grill 第三轮）

本轮对照更多第三方陪伴智能体项目，聚焦本 ADR 范围内（三因子召回 / occurred_at / 画像注入边界 / delta
压缩容错）的候选：

- **ADOPTED — 情感一致性召回（mood-congruent recall）**：三因子召回扩展为四因子——
  `score = recency_decay ⊕ importance ⊕ relevance ⊕ mood_congruence`。`mood_congruence` = 当前 chat
  快情感态 `(valence, energy)` 与该条 episodic 记忆**写入时**打的 `(valence, energy)` 标签之间的相似度
  （距离转相似度）。写入时机复用既有"写入时 LLM 打 importance 1-10"那次调用，顺带打 `(valence, energy)`
  标签，**零额外调用**。权重按 [ADR-0011](0011-technology-selection.md) 阈值三层分类归为静态 config，
  具体数字留实现期标定。**护栏**（非对称抑制，仿照本 ADR 已有的负性偏差衰减先例）：当前快情感态
  valence 为负时，`mood_congruence` 项权重打折/失效，防止"心情差则更容易召回难过记忆、心情更差"的
  潜在正反馈环；valence 为正/中性时正常生效。与 [ADR-0005](0005-affective-state.md) 情感态定义互相
  引用。来源：**Ombre-Brain**（`bucket_scoring.py` 用 Russell 环状坐标欧氏距离打分；本轮复核确认三因子
  召回此前无情感维度、无既有决策覆盖，是真缺口）。
- **ADOPTED — 相对时间表达式解析（occurred_at 补充）**：Delta 压缩流水线新增一段**确定性正则+日期
  运算**后处理（非 LLM），解析"上周三"这类相对时间表达式，解析出精度阶梯（精确/仅日/仅周/无法解析）
  写入 `occurred_at`；解析失败退回既有约定（缺省=`created_at`）。这填补了 2026-07-10 那次更新里
  `occurred_at` 只覆盖跨平台拉取（月/年级滞后）、明确排除 Delta 管线延迟（判定"几分钟到几小时可
  忽略"）之间遗漏的**日/周级滞后**场景（如用户随口提到"上周三我升职了"）。刻意选择确定性解析器而非
  蹭现有 LLM 调用做语义提取——日期算术交给 LLM 有出错风险，纯代码实现比蹭 LLM 调用还更省成本（零
  token）。来源：**ebbingflow**（`temporal.py` 正则解析器）。
- **ADOPTED — 画像"常驻注入"边界改用自然遗忘曲线，而非硬上限**：长期陪伴场景下画像（Profile）只增
  不减，本轮曾考虑给画像加一个类似 SullyOS "Room Plates" 的硬条目数上限，但最终采用更简洁的方案——
  把本 ADR 已有的"自然遗忘曲线"（recency×importance 降权，此前只用于事件记忆的三因子召回评分）概念
  扩展到画像"是否保留在常驻注入的冻结快照里"这个判断上：低 importance + 高 age 的画像条目自然跌出
  常驻注入范围，不需要新造一套硬上限+淘汰机制。同时 **REJECTED** 了 SullyOS "Room Plates" 的另外两个
  子机制——整表重写补位式合并（与 [ADR-0015](0015-topic-memory-knowledge-and-persona-lore.md) 差异化
  保留原则正面冲突，ADR-0015 就在同一天刚拍板过，没有新证据推翻）、佐证计数溯源链字段（功能已被既有
  tentative→confirmed 促升机制覆盖，不新增暴露字段）。**ADOPTED** 了一条通用实现纪律（非本 ADR 专属
  决策，供 Knowledge/画像等所有 LLM 驱动合并步骤参考）：合并 LLM 调用失败时须有机械兜底，防止候选
  内容被默默丢弃。来源：**SullyOS**（`docs/memory-system-overview.md` Room Plates 一节）。

### 拒绝了（本轮追加）

- **多路检索+RRF/预算重排**（ebbingflow HybridScorer 借鉴）：图遍历通道撞
  [ADR-0011](0011-technology-selection.md)"不上图数据库"；BM25/关键词折进三因子召回与本 ADR 及
  [ADR-0015](0015-topic-memory-knowledge-and-persona-lore.md) 已拒绝的"关键词加权变体"是同一结论；
  Episode/Saga 等对象旧实现无对应模型；RRF 融合架构本身缺乏旧实现现有"多路异质候选"前提（旧实现
  故意让向量三因子召回与 Knowledge 关键词路径保持分离不融合）。无真实证据支撑该复杂度，暂不建，等
  真实运营数据证明召回质量不足再评估。
- **记忆间关联图谱扩散激活 + 可选 cross-encoder 重排**（SullyOS 借鉴）：关系网"不上图子系统"此前
  范围限定在用户↔用户关系网，本轮确认记忆↔记忆关联确实是三因子召回从未讨论过的独立维度，但 SullyOS
  自己代码注释记录的调参教训（候选池放宽反而变差、关联衰减常数需反复调）说明这是个需要持续精调的
  脆弱机制，无真实证据支撑，同样暂不建。可选 cross-encoder 重排单独看待——结构更简单、无需建关联
  图谱，若未来真要治召回质量问题，优先看重排这条而非关联图谱。

### 留痕（本轮追加，非拒绝）

- **空闲期记忆再回炉合成的"维护/矛盾检测"半**（kiwi-mem Dream 的 merge/soften/delete/promote +
  类型化关联边自动失效部分，明确区别于其 `create_scene` 叙事对象生成部分——后者已确认就是 2026-07-08
  "weekly-arc" 同一机制，维持原拒绝不变）：这是独立于 weekly-arc 的新问题——"要不要定期回头扫描已存
  记忆找冗余/矛盾"，而非"要不要加一层新的叙事读取粒度"。目前无真实证据证明旧实现记忆库存在冗余堆积
  或矛盾并存的问题，暂不建。预先注册设计约束供未来参考：若未来真要建这类机制，其写入
  （merge/soften/delete/invalidate）必须像反思闭环一样过人设漂移守护
  （[ADR-0021](0021-persona-drift-guard.md)）否决闸，不能像 kiwi-mem 那样单次 LLM 调用直接执行、无
  二次核验。来源：**kiwi-mem**（`dream.py`）。

另注：同日晚些时候追加调研的 telos 项目（其"回忆录.md"模型自写记忆文件 + "cinema/vigil 模式"临场感
升级节奏两条候选）经拷问后均判定拒绝，不影响本节任何决策，完整理由见
[docs/research/2026-07-11-other-projects-survey-3.md](../research/2026-07-11-other-projects-survey-3.md)。

## 更新（2026-07-30，issue #94 实现期）：压缩失败自愈降级落地，但只落了第一档

2026-07-08 那节要求的「压缩失败自愈降级」此前**完全没有实现**：`drain_delta` 是
select → delete → commit → return，**删除先于压缩**，而 `delta.py` 全文零 `try`、
`llm_client.complete` 是裸调用。一次 LLM 抛异常 = 该 chat 本批对话原文永久消失，不需要
额外实现、不需要真实流量。同一个 cycle 里 `persona_drift_guard` 反而有完整 try/except，
说明容错在这条链上做了一半，缺的恰好是**有数据丢失后果的那一半**。

- **落地方式 = 原样写回 Delta 缓冲**。原文回到它本来的位置，
  `list_chats_with_pending_delta` 下一轮自然重新捡起来——本 ADR 要的"标记该 chat 待重试
  - 降级状态需要能被自愈机制探测"由此天然满足，不新增状态或字段。每个 chat 各自 try、
    不中断循环（本 ADR 明文"不阻塞后续 chat 的处理"）。
- **try 罩整段 per-chat 处理**，不只是 `compress()`：写事件要调 embedding、写 Knowledge
  要调 `judge_persona_drift`，任何一处抛出的后果都一样是丢原文。
- **熔断（`PoolExhausted`）单独接：写回 + 停整轮。** `__init__.py` 在 cycle 开始前就查过
  一次熔断闸（理由是"避免留下半截状态"），中途熔断时让剩下每个 chat 各撞一次闸只会
  得到 N 份 drain→抛→写回的空转。
- **本 ADR 要的"整批原样转存为低置信度 tentative 记录"那一档没有实现。** 它的触发条件是
  **连续**失败，而判定"连续"需要一个跨重启存活的失败计数（新列/新表 + 一次 schema
  变更），属独立决定。当下的后果是：失败若源于内容本身（上下文超长/内容过滤/某条毒
  消息），每轮都会重压失败、缓冲只涨不消、**无限重试**，永远到不了本 ADR 设计的终态；
  兜底只有六池熔断会把这类空转的开销顶住。**要补这一档时，连同下面两条已知代价一起
  处理。**
- **回炉重压的已知代价（不是零）**：失败发生在写了一部分之后时，前面已落库的会被重复
  提炼——事件会真的重复、`record_trust_disclosure` 的增益会重复施加、互动极性会再推一次
  valence（极性更新在写库段之前）；关系边有既有去重，tentative 画像按键覆盖。另外写回
  是 append 到队尾而 `drain_delta` 按 id 排序，**失败期间新到的消息 id 更小，重试那一批
  的原文时序会被打乱**。全部这些都明显优于"整段对话永久消失"，但都是真实代价。

## 更新（2026-08-14，issue #127）：画像常驻注入自然遗忘曲线落地

2026-07-11 更新节 ADOPTED 的"画像常驻注入边界改用自然遗忘曲线"落地，同时钉死票面
明确点名的两处语义空白。

**age 锚点 = `updated_at`（距上次被重新断言多久），不新增 `created_at`**：
`ProfileFactModel` 早就有 `updated_at` 列（`_upsert_fact` 每次重复提炼同一
`(scope, scope_id, key, status)` 都会刷新），只是 `_to_fact`/`ProfileFact` 没把它
带出来——补上即可，不需要另开一个"首次写入"时间戳。这不是权宜之计：本 ADR
2026-07-10 更新节早就把这件事定过性——"画像（confirmed/tentative 桶**无单条时间戳
概念，只有画像级'最后更新时间'**）"（当时在排查事件记忆 `occurred_at`/`created_at`
脱节问题时顺带划清的范围）。这个语义本身也是遗忘曲线该有的样子：持续被重新提起=
持续被强化=不该老化，只有真正没人再提的事实才会衰减——"被反复提到的事实永远不会
老化"不是 bug，是自然遗忘曲线的正确行为。

**存量条目 `importance=None` 跳过降权判断、恒渲染，不代入具体数值参与计算**：
最初考虑"缺省代入量表最高值 10"（借"不回填"的精神但避免照抄 `EventRecord.mood=None`
判 0 的做法——判 0 会让存量条目因 age 必然增长而被悉数淘汰）。对抗校验推翻了这个
方案：代入 10 后 `weight` 依然会随 age 增长跌破任何非零 threshold（存量条目的
`updated_at` 是"上次被真实触碰的时间"，不是部署时刻，很可能已经很久远），"缺省 10
最保守"这个自述目标在数学上兑现不了。改为 `importance is None` 时整条跳过判断——
这不是"没有分数就代一个分数"，是"这条 fact 还没有真实分数可用，遗忘曲线对它不
适用，直到它被自然重新触碰"，零风险，且不用凭空挑一个数字。

**降权公式：加法，不是乘法**：`weight = recency_decay(age, half_life) +
importance/10`，`weight < threshold` 时跌出常驻注入。最初读 2026-07-11 更新节"
recency×importance 降权"这句话里的"×"倾向选乘法，但对抗校验抓到反证——**同一段落
里，同一句话前半用"recency×importance"、后半接着又写"低 importance + 高 age"**，
×/+ 换用只是行文习惯，不是公式记号，不能当乘法证据。选加法的实质理由：本 ADR
"决策"节的三因子召回公式（`w1·recency_decay + w2·importance/10 + w3·向量余弦`）
是全仓库唯一的既有降权打分范式，是加法；更关键的是乘法在 `recency_decay → 0`
（age 足够大时无下界）的极限下会让任何 importance 再高的事实最终都跌出阈值，与
"画像是长期身份信息，不该像事件相关性那样按对话时间尺度衰减"这条设计意图直接冲突
——加法下 importance 项本身构成一个不随 age 归零的下界，真正兑现"重要事实不因为
一阵子没提就消失"。

**`DXKUMA_PROFILE_RETENTION_THRESHOLD` 默认 `0.0`（数学关闭态）**：同一次 2026-07-11
grill 引入的另一个新打分维度 `RecallWeights.mood_congruence` 默认同样是 `0.0`——
新维度未经真实数据验证前默认不生效，代码路径/测试覆盖齐全但不改变任何现有部署的
注入内容，待真实运营数据出来后再调高。`DXKUMA_PROFILE_RETENTION_HALF_LIFE_SECONDS`
默认 30 天，远大于事件三因子召回的 1 天——画像是长期身份信息，半衰期与事件相关性
不该是同一个时间尺度，即便 threshold=0 时这个值不影响任何行为，也不留一个语义上
说不通的占位数字。

**`delta.py::gather_profile_facts` 喂给压缩 prompt 的 `current_profile` 不降权**：
2026-07-11 更新节把范围显式限定在"画像**'是否保留在常驻注入的冻结快照里'**这个
判断上"——这是范围限定语，`current_profile` 走的是 `_build_prompt` 自己的拼法，
从不经过 `render_profile_snapshot`，本就在范围外，不需要额外分支去"绕开"它。
降权判断的实现因此完全放在 `render_profile_snapshot` 内部（同 `_is_visible` 可见性
过滤同级），不碰 `gather_profile_facts`——两条路径在这一层天然分流，不是刻意绕过。
维持不降权还有独立的效用理由：压缩 prompt 需要让 LLM 知道"已经知道哪些画像"以避免
产出矛盾/重复候选，隐藏掉暂时"不重要/较老"但依然真实的事实反而会让 LLM 重新猜测出
不一致的版本；这条路径也是离线批处理，不在"红线1：不碰前台回复路径"的延迟敏感区间。

**四个 `importance` 写入口的取值**（`ProfileCandidate.importance` 不带默认值，逼着
每个构造点显式决定）：

- `delta.py::_parse_candidate`（`_EXTRACT_MEMORIES_TOOL` 新增 `facts[].importance`
  属性）：真实 LLM 值，复用既有 `_resolve_importance`（不确定时缺省 5，同
  events/knowledge）。
- `runtime_loop.py::_handle_update_profile`（`update_profile` 工具，用户显式纠正）：
  缺省 10（量表最高值）——这条路径没有 LLM 打标可蹭，工具触发本身就是模型判断"用户
  在明确陈述/纠正"，对应"可变尾部=权威覆盖"既有语义，AC 明文"取高值而非中值"。
- `reflection.py::_parse_profile_candidate`（反思闭环操作性经验候选）/
  `cross_platform_pull.py::resolve_pull_result`（跨平台拉取摘要候选）：均缺省 5——
  两条路径都没有自己的重要度打分字段，沿用 `_resolve_importance`"不确定"时的同一个
  中性值，不为了这两处单独发明新的档位（reflection.py 的 prompt 其实已经有一道
  "没有就填 null，不要为了凑数勉强给"的选择闸，比 delta.py 那种批量抽取更有把握，
  但没有强依据支撑一个具体的更高数字，代码里留了一行注释说明这个已知的粗糙点）。

**没有加硬条目数上限、字符预算、淘汰/物理删除机制**——本 ADOPTED 决策原样维持，
未推翻。

测试：`tests/test_profile.py`（`TestNaturalForgettingCurve` 六个用例，覆盖默认
threshold 关闭态、加法下限行为、age 锚点语义、legacy None 跳过判断）、
`tests/test_profile_storage.py`（importance/updated_at 读写往返、upsert 原地覆盖
含 importance）、`tests/test_delta_compressor.py`（facts[].importance 抽取三态 +
current_profile 不降权的直接证据）、`tests/test_delta_compression_cycle.py`
（importance 全链路穿到落盘 + upsert 刷新 updated_at 的端到端复现）、
`tests/test_reflection.py`/`tests/test_cross_platform_pull.py`（两处中性缺省的
断言）。全量 1778 passing，ruff 干净。

## 更新（2026-08-17，issue #101 文档批）：三项留痕——尚未实现

以下三项截至本次核实（2026-08-17）仍未在代码中落地，如实标注，避免文档把已采纳的
设计读成既成事实：

> **2026-12-10 复核**：前两项由 2026-12-08 节落地；第三项（评测集）由 2026-12-09 节
> 落地确定性回归样例，真实语料趋势仍开放。见 [gaps.md](../gaps.md)。

- **occurred_at**（2026-07-10 MemPalace 对照 grill 更新节，本文件第 79 行起）：
  `events` 新增可选 `occurred_at` 字段、`recency_decay` 优先读它这一设计**尚未实现**——
  `旧包/events.py` 的 `EventCandidate`/`EventRecord` 均无
  `occurred_at` 字段。字段本身与相对时间表达式解析器（下一条）是一个功能的两半，只加
  字段没有产出方等于加一列恒为默认值的死列；且原 ADR 举的唯一动机场景（跨平台拉取写
  事件记忆）目前也不存在——`cross_platform_pull.py` 只产 `ProfileCandidate`，不写一条
  事件。待首个部署报出"机器人把时间搞错了"、或跨平台拉取真的开始写事件记忆时，两半
  一起做。
- **相对时间表达式解析**（2026-07-11 第三方项目对照 grill 第三轮，本文件第 119 行起，
  ADOPTED 第 2 条"Delta 压缩新增确定性正则+日期运算后处理"）：**尚未实现**，与
  occurred_at 同一功能两半，判定必须一致。中文相对时间表达式（"上周三"）解析有真实
  边界面（跨年/农历/"下周三"相对说话日还是事件日/时区），"零 token 比蹭 LLM 更省"在
  成本上对，但维护成本这本账当时没算；需求也来自第三方项目对照，不是任何真实场景
  反馈。与 occurred_at 同批待定。
- **检索质量评测集**（2026-07-08 第三方项目对照 grill，本文件第 55 行起，"补充检索
  质量评测集要求"条，hit@k / MRR / 负控用例集）：前置条件（排序逻辑抽成单一纯函数
  入口）**已满足**——`旧包/recall.py::score_events` 现已是这个
  入口，断言已到期不能当没这回事。但评测集本身要服务"调权重"，而权重标定按
  ADR-0011 明确推迟到真实 QQ 数据，没有真实语料的评测集只能拿人造语料自证、价值接近
  零，还要养一套趋势产物；排序质量目前由 1436+ 条测试覆盖纯函数正确性，权重是静态
  config、不会自己漂。**尚未实现**：前置已满足，待真实语料后建，同步挂到 接入
  checklist。

## 更新（2026-08-19，issue #156 实现期）：归档拆分——存储结构已落地，产出方另开票

issue #108 grill Q6（2026-08-18 拍板"现在实现"，此前 #101/#103 那轮误判"作废"已纠正）
授权本轮补齐"归档拆分"这条决策（本文件"决策"节第 15 行）。实现期 Understand 阶段核实：
`DXKUMA_ARCHIVE_COLLECTION` 自代码写下第一天起（2026-07-08 引入）就只是占位名字，从未被
创建/写入/召回过——"决策"节原文"episodic 与 checkpoint archive 拆两 collection"描述的
不是"拆分既有混合数据"，是"archive 这条存储路径要从零建"；"背景"节"归档器把 ~60 条原文
拼成单 blob 整块召回"描述的是立项前研究对照的旧实现缺陷，不是本仓库自己的历史
状态。

更关键的是：本文件 2026-07-08 更新节设计的降级路径（"Delta Buffer 压缩失败自愈降级……
连续失败时整批 delta 原样转存为低置信度 tentative 记录"）——archive 数据唯一说得通的
来源——被本文件自己 2026-07-30 更新节明写"这一档没有实现"，至今仍未补上。

**决策：归档拆分拆成两片。** issue #156 只交付存储结构——`archive.py::ArchiveStoragePort`
（`write_archive`/`get_archive_entries`）+ Qdrant collection + 分条化写入（严格 1 条
`DeltaEntry` = 1 个 point，不做任何跨条聚合）。**不接入本文件"三因子/四因子召回"的打分/
排序逻辑**——在没有真实产出方之前接召回是没有产出方可验证的死代码。真正触发写入的产出方
（连续失败→整批转存降级路径，含新增跨重启失败计数机制）与"是否要把归档接入召回"的评估
拆到独立的 issue #165。`ArchiveEntry` 刻意不带 `sensitive`/`source_ctx` 字段——产出方
结构上永远没有 LLM 分类信号可用，"按 chat_id（+ 知情 sender 私聊）收窄、不存在非敏感→
全局可见分支"是这个 collection 的结构性不变量，不是某条记录的可选属性。

## 更新（2026-08-20，issue #165 实现期）：产出方已落地，归档接召回仍未做

上一节拆给 issue #165 的"产出方"（连续失败→整批转存降级路径）已经落地：新增跨重启存活
的连续失败计数（`DeltaCompressionFailureStoragePort`，per-chat_id 计数，成功压缩即清零）

- 静态阈值 `DXKUMA_DELTA_COMPRESSION_ARCHIVE_THRESHOLD`（ADR-0011 阈值三层分类，默认 3）+
  `run_delta_compression_cycle` 达阈值时调用 `_archive_failed_delta` 整批转存（逐条 `DeltaEntry`
  → 独立 `ArchiveCandidate`，不合并成 blob）。至此 2026-07-08 更新节设计的两档降级（原样写回/
  整批转存）全部落地。熔断（`PoolExhausted`）不计入连续失败计数——无论发生在压缩阶段还是
  转存阶段自己的 embedding 调用——都走"写回 + 停整个 cycle"，与既有单次失败的熔断处理
  同一套逻辑，不当作"这个 chat 内容有问题"。

"是否要把归档接入三因子/四因子召回"这条评估**仍未做**——上一节拆出的两件事只完成了一件。
留给单独评估/开票（不在本次更新节里预先下结论）。

> **2026-12-10 复核**：已由 2026-12-08 节接上（`SqlMemory.archive_recall`），见
> [gaps.md](../gaps.md)。

## 更新（2026-08-20，全 ADR 查漏第二轮）：晋升通道也是"尚未实现"，此前核实漏计——匹配现状

2026-08-17（issue #101 文档批）"三项留痕——尚未实现"那次核实漏了第四项：2026-07-08 更新节
ADOPTED 的 **tentative→confirmed 自动晋升通道**（本文件第 61-67 行）截至本次核实
（2026-08-20）同样**尚未实现**——`profile.py` 的 `ProfileFact`/`ProfileCandidate` 均无
`source` 字段（无处存放 `user_confirmed`/`auto_promoted` 标记），`storage.py::_upsert_fact`
对 tentative 桶的重复写入只按 `(scope, scope_id, key, status="tentative")` upsert 覆盖
value/updated_at，不比较"独立日期/独立压缩批次"计数，也不会把 `status` 从 tentative 改写
成 confirmed；唯一能写 confirmed 状态的路径是用户显式纠正（`update_profile` 工具对应的
`write_confirmed_fact`），与压缩管线的自动晋升无关。

> **2026-12-10 复核**：已由 2026-12-08 节落地（`write_commit` 的 `promotion_count`/`source=
> "auto_promoted"`，`DXKUMA_PROFILE_PROMOTION_DAYS`），见 [gaps.md](../gaps.md)。

**更严重的是**：docs/design.md 曾把这条从未实现的机制写成"**既有** tentative→confirmed
促升机制"（否决佐证计数溯源字段那条），主动误述为既成事实，不只是遗漏未标注——已一并纠正
（见 design.md 对应段落）。

本节只如实标注现状，不决定"要不要现在实现"——这条留给单独的评估/开票，同 2026-08-17 那三项
"待首个真实场景/真实数据再建"的处理精神一致，不在本节预先下结论。

## 更新（2026-08-20，issue #175 grill）：晋升通道定案——原地转正 + 独立日期计数 + N=2

上一节如实标注了"晋升通道尚未实现"这个现状，issue #175 grill 进一步核实：没有找到站得住脚
的理由说这条 ADOPTED 决策不该做——"6 周内无真实需求信号"这条论据本身不成立，本仓从未真正
部署过，不存在能产生这类信号的环境（同"禁止侥幸心理"原则：没观察到不等于不需要）；反过来，
这是已经设计完整、又有 issue #165"跨重启存活失败计数"同构先例可复用的既有决策，成本不高。

**决策：现在实现，定案如下**：

- **晋升方式 = 原地转正**：命中晋升条件时，把该 tentative 行的 `status` 直接改成
  `confirmed`，不新增一条独立的 confirmed 记录。理由：`_upsert_fact` 现有的 `(scope,
  scope_id, key, status)` 四元键设计下，"新增一行"会与既有"confirmed/tentative 可同
  key 并存"（`tests/test_profile_storage.py::test_confirmed_and_tentative_coexist_
  for_the_same_key`）的既有测试断言产生同一事实两条记录同时可见的歧义；原地转正字面上
  最贴近"晋升"这个词的语义，也不产生重复行。
- **计数单位 = 独立日期，不是独立压缩批次**：ADR 原文"≥N 个独立日期/独立压缩批次"两种
  表述粒度不同（delta 压缩每 300 秒一轮，同一天可能跑好几批）——按"独立日期"计数，同一天
  内多次命中只算一次，贴合原文"避免同一次对话/同一天高频互动被误判为多次独立佐证"的
  动机。存储上需要追踪"这行 tentative 记录最近一次命中的日期"，新命中的日期与已存日期
  不同才计数 +1 并更新该日期；相同则忽略。
- **N 默认值 = 2**（静态 config，ADR-0011 阈值三层分类，保守起步值，待真实数据后标定）：
  体现"多一次独立验证"的设计初衷，同时不至于因项目日活不确定而长期零触发。
- **source 标记**：晋升产生的记录标 `source="auto_promoted"`；`update_profile` 显式
  纠正产生的记录标 `source="user_confirmed"`——与原文一致，不是本轮新决策。

**留给实现票的**：`ProfileFactModel`/`ProfileFact`/`ProfileCandidate` 具体新增哪些列
（命中计数、最近命中日期、`source`）、判定触发的具体接线时机（大概率在 `_upsert_fact`
写入 tentative 分支内联判断，但属实现细节）。

## 更新（2026-08-21，全ADR设计合理性对抗审查）：向量必备无降级路径的前提已失效，如实记录

2026-07-10 更新节"拒绝了（本轮追加）"节维持"向量必备，无向量降级路径"不变，理由是"旧实现
默认后端是本仓部署的Postgres+Qdrant……不存在'运行时突然没有向量库'的故障场景"。经独立
agent对抗式反驳后确认这个前提在写下当时就已经不成立：[ADR-0010](0010-operations.md)"决策"
节原文本就把 embedding 列为可降级能力（`CapabilitySet.embedding` 未声明/运行时失败时走
降级路径，不是"绝不发生"的假设）——向量库依赖 embedding 才能写入/检索，embedding 本身可
降级意味着向量库确实存在"运行时事实上不可用"的真实路径，与本节"不存在这类故障场景"的
论证矛盾。本条只如实记录这个论证缺口，不改变"向量必备"这个既有决策，也不排期新增降级路径
——是否需要为向量库补一条降级路径留待后续如有需要单独评估。

> **2026-12-10 二轮复核**：仍无降级路径，见 [gaps.md](../gaps.md) 第 3 项。

## 更新（2026-12-08）：未实现三项补齐 + 归档召回接入

重建版补齐本文件三处未实现决策，并接上 archive 召回。

- **晋升通道**：`write_commit` 的 tentative upsert 在写入后按独立日期计数；
  `promotion_count` 从 1 起（首次提炼即第一天），同日重复只归一次；达到
  `DXKUMA_PROFILE_PROMOTION_DAYS`（默认 2）即原地 `status="confirmed"`、`source="auto_promoted"`。
  同 key 已有 confirmed 行时删掉 tentative、保留用户亲口确认的版本与 `source="user_confirmed"`，
  避免唯一约束冲突与两条并存。`promotion_days=0` 关闭。
- **相对时间**：新增 `memory/relative_time.py`，白名单解析「今天/昨天/前天/N 天前/上周三/
  本周一/周三/上周末/N 周前/N 年前」，锚定提交时刻、落在本地正午；`commit_parse._time`
  先试 ISO 再试它，失败退回 now。commit 工具 schema 的 `occurred_at` 描述改为
  「ISO 8601 或相对时间（昨天/上周三）」。
- **embedding 补扫**：新增 `memory/sweep.py`，每
  `DXKUMA_EMBEDDING_SWEEP_INTERVAL_SECONDS`（默认 300）补写 `event.embedded=False` 与
  `archive.embedded=False` 的行，逐条 upsert 后才置真；失败整轮跳过、标记留待下次。
- **archive 接入召回**：`SqlMemory.archive_recall` 查 checkpoint 向量，按
  「同 chat 或私聊中的该 sender」过滤，只以 recency+relevance 排序（archive 行没有
  importance/mood 标签），结果渲染成快照的「更早的对话原文」段，上限
  `DXKUMA_ARCHIVE_RECALL_TOP_K`（默认 3），复用本轮事件召回的同一个 query 向量，不额外调用
  embedding。`SqlMemory` 现在持有 episodic/checkpoint 两个 collection 名；顺带修掉重建版
  `search(str(chat))` 把 chat key 当 collection 查的错误（生产 Qdrant 会直接报 collection 不存在）。

**遗留**：检索质量评测集仍未建——前置的单一打分入口已有，但按 2026-08-17 的判定，
仍需真实语料才值得养趋势记录。

## 更新（2026-12-09，本仓实现）：检索回归样例集

遗留的"检索质量评测集仍未建"补上确定性版本：

- `tests/eval/retrieval_cases.json` 固定 8 例（时间/重要性/相关性/情绪压制、敏感同群/他群/
  本人私聊），相似度以常量 relevance 直接给，**衡量排序与可见性管线，不衡量 embedding 语义
  质量**（后者仍需真实语料）。
- `memory/eval.py` 复用 `recall.score`/`visible` 过滤排序，产出 recall@k 与 MRR；
  `tests/test_eval_retrieval.py` 跑逐例精确序与聚合阈值，`scripts/eval_retrieval.py`
  可手动跑并低于门槛退出 1。改动权重/可见性时这里应显式更新预期序。
- 真实语料趋势记录仍开放。

## 更新（2026-12-10，本仓实现）：真实语料趋势记录工具

- 新增 `memory/trend.py` 与 `scripts/retrieval_trend.py`：对现网库跑查询集，或从近期事件
  抽样（引文优先、回退描述，源事件作自命中标签），按次追加 JSONL。
- 指标：空结果率、自命中率、存活条数、带 `expected` 时的 recall@k/MRR、embedding 失败数、
  p50/p95 延迟；同条记录权重与 `top_k`/`pool`，配置变更可直接纵向比对。日志只存 id/数值，
  不存记忆原文。
- 仍缺真实部署运行数据；`DXKUMA_EMBEDDING_URL` 未配置时脚本退出 1。

## 底物差异（本仓）

- 取消 message 表：用户侧不留原文，事件记录带选择性原话引用；助理发送记 `sent`。
- 快照每回合从记忆重建；`commit_memory` 是唯一写入，importance/情绪标签/回指解析同负载。
- 四因子（含 mood_congruence）、敏感 fail-closed、archive 拆分、遗忘曲线、向量必备全部保留；embedding 每回合批量一次、上限 16。
- 两层注入改为"固定系统提示 + 每回合记忆前导"，前缀缓存由系统提示承担；固定系统提示仅含安全基线与人格，上回合异常注记进入每回合前导快照，不改变系统提示。
- 原文只进审计转录（30 天），不进上下文。

## 落点

- 模块：`memory/{recall,commit,archive,sensitivity,embedding}.py`
- 测试：`tests/memory/test_recall.py`, `test_forgetting.py`, `test_sensitivity.py`
- 迁移门：1/2
