# dxkuma-agent 设计文档 v1

> **状态**：v1（2026-12-05）。来源＝旧规格设计文档＋35 条 ADR 逐条定性（保留 16／改形 13／重写 1／作废 2／新增 3）。本文档是验收基准：任何实现与本文件冲突，先改文档再改码。
> **一句话**：把旧规格的社会行为搬到 Claude Agent SDK 的回合底物上；nonebot 是唯一运行框架，适配器不限。

## 1. 定位与范围

- **产品**：迪拉熊在 QQ 的公共存在。单一人格贯穿所有场合；场合＝chat，上下文彼此隔离；长期记忆按 user/chat 键跨场合共享。
- **技术目标**：还原旧规格的**对外行为**（说话方式、记忆表现、沉默与主动时机、失败姿态）。机制按 ADR 逐条保留/改形/重写，不追求旧代码复用；只搬纯函数与对应测试。
- **规模**：已知会话 2k+，目标并发 50，单机单容器；陌生人私聊开放，按分层配额。
- **底物**：nonebot 固定；Claude Code 可执行文件由 SDK 以子进程拉起；reef 是同一可执行契约的 drop-in。
- **非目标**：不保留通道／dev flag／GrowthBook 注入／tmux／`--bg`／attach／常驻单会话／本我（家会话、日记、家目录语义）／监护审批／模型侧原生 Cron／用户原文持久化／摘要注入。
- **已知损失**：无实时 attach；`/why` 只到进程侧；官方通道契约缺席（reef 由契约测试替代）。

## 2. 底物与 reef 契约

- **框架**：nonebot2。适配器不固定；`nonebot-plugin-alconna`（`UniMessage`/`Target`/`SupportScope`，收发与富媒体、撤回/编辑/表态能力矩阵）、`nonebot-plugin-uninfo`（会话/用户信息）、`plugin-all4one`（事件归一为 OneBot 12）构成适配器边界。OneBot 11 首个接入，未覆盖的适配器才写原生分支。
- **运行**：Python 3.15；`claude-agent-sdk`；`ClaudeAgentOptions(cli_path=DXKUMA_CC_BIN)` 选可执行文件，v1 指 `claude`，reef 后换。禁止直接调用 CLI 入口、交互会话与任何通道。
- **可执行契约**：`docs/contract-cli.md` 列出 SDK 下发的全部 flag、stdio 控制消息、SDK MCP 桥、权限回调与会话镜像；CI 对 claude 与 reef 各跑一套冒烟。任何新特性先进契约或做能力探测。
- **隔离**：`setting_sources=[]`；系统 `~/.claude`、项目 CLAUDE.md、技能、hooks 一概不读；`--settings` 每回合全量携带 apiKeyHelper／autoMode／sandbox／permissions。技能若需，走显式 `plugins`。
- **进程**：单进程单容器；入口、调度、runner、记忆全在一个 asyncio 进程；SDK 子进程为 worker。服务边界收在 `RoundService`，留给将来拆。

## 3. 回合生命周期

**回合**是唯一处理单位：适配器收到一批消息 → 防抖 → 本地零 LLM 闸 → 已读延迟窗 → 入队；worker 起一个**全新** SDK 会话，跑完归档释放。不跨回合 resume，不注入转录。

```mermaid
flowchart TD
    ev["适配器事件 / 调度作业 / Callback"] --> gate1["级一门控（零 LLM）"]
    gate1 -->|过| delay["已读延迟窗 f(energy)"]
    delay -->|窗尽| q["每 chat 单飞队列"]
    q --> w["worker（并发上限）"]
    w --> ctx["快照渲染：人格系统提示 + 记忆前导 + 本批消息"]
    ctx --> sdk["SDK 会话（新进程）"]
    sdk --> tools["工具循环：reply/平台/记忆/委托"]
    tools --> brake{"实质轮刹车"}
    brake -->|6| note["尾注：委托复杂任务、尽快 reply"]
    brake -->|10| only["只许 reply/commit"]
    tools --> sends["发送（节奏、速率预算、sent log）"]
    sends --> commit["commit_memory（Stop 闸强制）"]
    commit --> embed["批量 embedding ≤16"]
    embed --> archive["归档 + 审计"]
    archive --> rel["释放 worker"]
```

- **阶段固定**：`gate → delay → assemble → sdk（内含工具/发送循环）→ commit → embed → archive`。不允许旁路插入额外模型调用（恢复/压缩除外）。
- **刹车**：实质轮计数，只含 reply/send/贴纸/语音/文件/打字/自撤编辑/点赞/Agent 派发/commit/工具搜索的轮不计。6 轮起下一次 `PreToolUse` 附加一句"复杂工作请委托，尽快 reply 或 commit"（只提醒一次，阈值 `DXKUMA_BRAKE_LAYER1`）；10 起 `PreToolUse` 拒绝回复类之外的调用并回文案"只剩回复类工具，请收尾"（阈值 `DXKUMA_BRAKE_LAYER2`）；命中标 `braked`。墙钟 `DXKUMA_ROUND_WALL_SECONDS`（默认 120 秒）interrupt；`DXKUMA_MAX_TURNS_SAFETY`（默认 50）仅安全网。模型不回复是预期，机制不代发。
- **发送**：`reply`/`send` 等多态工具；每回合硬顶 `MAX_SENDS_PER_TURN`（默认 4，config）；速率预算兜底；失败下轮回灌。
  文本内 `@all`/`@user:<id>`/`@face:<id>` 由 core `inline_tags` 解析、适配器注册渲染器，未注册/渲染失败整体剔除；schema 用法提示按注册表动态生成（ADR-0003）。
- **Commit 闸**：`Stop` 钩子检查最后一条发送之后已有成功 commit；没有则阻塞补一轮；连续失败标 `ingest_degraded`，下一回合延迟开启直到恢复。模型不回复也必须 commit。
- **Ack 与崩溃**：批次一到即 ack 入队；崩溃不重放；sent log 独立提交实现 at-most-once；崩溃由审计转录跑一次恢复 ingest；下一回合带失败注记。无 commit 的回合由恢复作业补写。
- **作业完成事实**：执行器结果（`RunOutcome.kind`）、核心记忆持久化（`persisted` / `memory_failed`）与调度入口的消费决定分开记录。`sent`、`silent` 为成功完成；`interrupted`、`uncertain`、`send_failed`、`failed` 为非成功完成事实，不自动重放。执行器启动前先写持久化开始标记；开始标记不可写时不执行执行器（受控失败，等待重试）。作业预写（`job_completion`）失败时，恢复来源回退到持久化恢复记录（`job_recovery`，按 `job_id` 唯一索引；迁移时由旧审计转录回填，审计表仅留可追踪摘要）；若核心写入与恢复记录也同时失败，服务重建后仍据开始标记按 `uncertain` 收尾而不重跑执行器。恢复对象携带读取时的遗忘版本，最终记忆写入事务先锁定并复核版本，再执行持有权检查和事件/画像/完成事实写入。迁移降级前把 `job_recovery` 待恢复负载还原为旧版审计转录，直接由 0039 或经 0040/0041 回滚到 0038 后仍可恢复（跨过 0039→0038 的降级统一先还原再删表，目标仍为 0039 时保留表）；旧审计正文回填后只保留摘要。混合确认与未确认发送一律按 `uncertain` 处理（优先于是否提交、执行器中断与记忆失败判定），正常执行、服务重启与记忆恢复三个入口保持一致；普通非调度回合也在装配输入前读取遗忘版本并在最终写入事务复核，`/forget` 后不再写回旧输入的新事件、画像与归档；Callback 对 `sent` / `silent` 记送达、其余记失败重试，linger 恢复出终态即结束、记忆待恢复时保持 pending。无 `job_id` 的历史发送按作业 ID 序号在 0..1,048,575 内识别；超界且已有匹配证据时，仅未确认的残留旧行按 `uncertain` 保守处理，其他作业的已确认发送不改变本作业结论；清理删除这类未确认旧行前先为仍活跃且已有匹配证据的作业持久化 `uncertain` 结论，不把不确定升级为已确认发送。Callback 待发送上限只计 pending，满载时 `task_completion`（委托履约回投）优先于 `reminder`：完成回投可取消最早的较低优先级提醒（全为完成时保持同源最新），提醒可替换同源/更早提醒，满载均为完成时拒绝本次提醒登记并返回失败。委托任务创建时记录遗忘版本，完成与回投前在遗忘版本锁内复核；版本变化时委托按取消收敛、不写 Callback，待记账用量仍照常补偿。无正文恢复只收敛作业执行结论（审计记最终结论而非 `memory_recovered`），不声称核心记忆已写入；待记账用量另存 `pending_cost` 台账（与 `delegate_task` 成本列同事务镜像）；`/forget` 删除会话表后台账保留，仍照常补偿，补偿成功后清除台账。
- **并发**：worker 信号量 64、目标 50、全局队列 200；排队超 60 秒真人回合回"忙，稍等"并丢弃、调度作业直接丢；跨 chat 轮转公平；单 chat 单飞。
- **子智能体**：独立并发池，全局 8、每 chat 1（数据库唯一 `running` 行＋租约，跨进程故障模型见 ADR-0020）；不占回合轮数，不计 worker。

## 4. 记忆

**原则：用户侧不留原文。** 每条用户消息在 commit 时被处理成记忆记录；原文只在审计转录中保留 30 天，不进上下文。

- **记录类型**：`event`（参与者/时间/描述/选择性原话引用/importance 1-10/敏感桶/情绪标签）、`fact`（画像键值/置信度/敏感桶）、`relation`（四轴/知情/证据）、`knowledge`（关键词/内容/per-chat）、`skill`、`affect`、`intent`、`callback`、`action`（工具名/参数蒸馏/结果摘要）、`sent`（助理原话/句柄）、`round`（触发/参与者/结果/决策引用）。
- **无 message 表、无摘要块。** 引用是处理过的证据；`sent` 必须留原话，否则接不上自己。
- **Commit**：模型在回合内调 `commit_memory`，负载含 importance、情绪、`resolved_subject`（回指解析，二元，`null` fail-closed，可带 0-1 自评置信度）、敏感分桶；可多次，以最后一次为准，必须覆盖本轮全部发送。校验失败回错误让它重试。
- **注入**：人格系统提示固定不变（安全基线＋人格，不随回合变化）；本轮快照按序渲染画像/关系/情感态/距上次交互/未结 intent/提醒 → 近期 event（recency×importance，含引用）→ 最近 10 条 `sent` → 召回命中 → 触发注入；上回合异常注记随本轮快照前导注入，不拼进系统提示；上限 `DXKUMA_SNAPSHOT_MAX_CHARS`（默认 6000 字）。批次消息附在最后。
- **召回**：四因子 `recency×importance×relevance×mood_congruence`；向量必备；`search_memory` 可绕过快照。
- **敏感**：fail-closed 打标＋类目硬覆盖；敏感条目封 source_ctx＋用户私聊；关系边带 `knowing`。
- **遗忘**：低 importance＋高 age 自然降权；`/forget` 清短期记录；长期走曲线。
- **Embedding**：每回合最多一次、最多 16 条；超出只存文本，下次补。
- **归档**：episodic 与 checkpoint 分 collection、分条化；压缩前 `PreCompact` 收割。
- **保留**：非必要信息一律 30 天（`sent`、action、转录、决策、成本、普通日志、审计）；必要＝profile/event/relation/knowledge/skill/affect/alias，至 `/forget` 或遗忘曲线。清理活跃作业候选使用系统 temp 下的临时 SQLite 索引（前缀 dxkuma-cleanup-），索引读写、周期性年轻代循环引用回收（`gc.collect(0)`，仍会短暂占用解释器）与闲置工作目录删除都在工作线程执行，循环引用回收按有界间隔进行、不再每批触发；候选索引操作与关闭用锁串行，关闭等待有硬截止：正常路径最多 10 秒，取消/异常或已带主错误时最多 20 秒，超时后调用者先返回，未完成的工作线程不取消、可能稍后在后台自然结束（包装任务由完成回调收尾）；本轮本机标定（内存 SQLite、tracemalloc）：48000 候选清理峰值约 1.05 MB、耗时约 19 秒，CI 用例以峰值低于 1.3 MB、耗时低于 60 秒为界（单次实测口径，非耗时硬保证，耗时随候选数增长）；临时索引随上下文退出清理；进程被强杀时可能残留该临时目录，仅含候选键索引，可直接删除。

## 5. 存在感（Presence）

- **情感态**（ADR-0005）：3 轴 valence/energy/dominance、快（per-chat 分钟级）/慢（per-user+per-group 天级）双尺度；机械方程、衰减、有界传染、昼夜 nudge、未获回应升级、负性偏差、非对称锁定区、重复刺激衰减；系数（锁定区/速率/结局增量）走 `DXKUMA_AFFECT_*` 静态 config；宿主资源压力按基线向下推 energy（`DXKUMA_RESOURCE_*`）；是所有拟人参数的中央调节器；mood_congruence 只读喂召回。**纯机械，LLM 不写。**
- **关系网**（ADR-0008）：全局单图；persona↔user 四轴 familiarity/trust/affinity/tension＋user↔user 边；tension 与 familiarity 按半衰期惰性衰减（`DXKUMA_TENSION_HALF_LIFE_SECONDS`／`DXKUMA_FAMILIARITY_HALF_LIFE_DAYS`），trust/affinity 不衰减；知情-gate；注入分档与每轮显式边上限（默认 10，知情过滤后截断）；`lookup_relation` 工具。
- **统一触发**（ADR-0029）：全部触发源共用两级门＋沉默预算；事件走全上下文，周期走 light；冷启动下限。
- **沉默**：令牌桶预算（全部触发源共享）＋沉默窗口（排延迟作业，窗口内他人发言撤销）＋本地兴趣门（级一零 LLM，阈值随情感态）＋ linger。
- **已读延迟**（ADR-0017）：批次就绪后、起回合前的 `f(energy)` 窗；倒计时不重置；覆盖判定由 `quote_message_id` 推导并在快照记 addressed/skipped。
- **打字节奏**：base＋每字符＋情绪抖动；发送工具内执行，长回复前 typing（能力门控）。
- **追问/状态/插句嘴**：`expects_reply` 短窗（0025）；私聊在线状态缩短冷场计时（0026）；群内插句嘴 per-chat opt-in＋能量窗（0032）。
- **环境**（ADR-0014；不做 nonebot 平行感知，平台自送事件仍按环境信号分型）：`EnvironmentSignal` 与 `AmbientTelemetrySignal` 分型；tier-1 速率 EMA 恒开；tier-2 显著候选进 drive tick；易逝不入库；智能体源熔断。
- **时间感**（ADR-0018）：距上次交互挂快照（per-user、低阈值不注入）；时段只进 drive tick light。
- **冷启动**（ADR-0007）：单轴单调解锁；门控收紧→逐步放开；同时是灰度轴。

## 6. 能动性（Agency）

- **Drive Tick**（ADR-0006）：调度作业；零 API 本地跳过→门控→light 回合；不与真人抢 lane；沉默折进决策快照。
- **意图/自发目标**：time/context 双模式；私聊主动单一 recall 出口；自发目标由启发式候选、主模型轮内决定。
- **反思**（ADR-0006）：离线、批量（同类弱反馈 chat 聚合、单请求）；有界步长、可撤、灰度；在线绝不做。
- **漂移守护**（ADR-0021）：落库前独立 judge、静态人格基线＋安全基线＋已知事实＋来源、fail-closed、管辖 profile/skill/Knowledge/贴纸/跨平台资料、offset 豁免；批内一次、逐条结局；非 pass 留痕。
- **深挖委托**（ADR-0020）：独立后台 SDK 作业、自进程、独立 `delegate` 池、全局 8/每 chat 1；隔离任务上下文；蒸馏经 Callback 重入；`cancel_delegate_task` 真中断；按触发源抢占。每 chat 1 由唯一 `running` 行与租约约束；取消/失租后的停止收尾持续维持停止租约，本地存活执行者确认停止前不释放回收资格；心跳读取、续租、停止请求各有超时与失败处理；定期清理不删除 `running` 委托行并跳过其会话工作目录。跨进程单并发是租约协议：续租与停止租约都失效时允许过期回收并可能短暂重叠旧执行器清理；每次执行以 `task_id` 为代次，旧代次不能提交终态或 Callback（Callback 载荷记录 `execution_generation`），SDK 工作目录按代次隔离，工作目录外的外部工具副作用不撤销；成本行记录 `task_id`，完成/取消/停止后返回/异常/失租中断都记录已产生 tokens。
- **跨平台拉取**（ADR-0027）：per-user 同意、自发目标候选、委托作业执行、两段抢占、profile 产出。
- **红线 3**：能动性以"衰减＋可抢占"为闸，不以目标必达为驱动。

## 7. 平台层

- **归一化**：all4one 事件；uninfo 身份/会话；alconna `UniMessage` 富媒体与动作；能力矩阵取自 alconna 支持表＋平台差异。
- **降级**（ADR-0004）：无 edit→撤回重发；无 voice→文本；无 quote→裸发；无贴纸→文本；无 typing→省略；`file` 走发送预算。
- **交互原语**（ADR-0030）：kind 开放；`target_is_self` 由适配器判；入站渲染表未登记即丢；出站由 MCP 工具承载。
- **媒体**（ADR-0028）：`UniMessage` 段→落盘；主模型支持则路径，不支持则一次兜底描述，再不行占位；媒体不进记忆管线。
- **命令**：alconna 解析；`/setmodel /settool /setsticker /reloadprompt /diagnose /audit /admin /trial /cost /why /why_query /setslowinterrupt /forget /consent /revoke`；群管理动作不映射。

## 8. 治理与安全

- **权限**：`permission_mode=auto`；`permission_prompts=none`；`tools` 收窄可见工具集，`allowedTools` 只做免问自动放行、不替代权限判定；原生工具走 `MAIN_TOOLS` 白名单（Bash/Read/Write/Edit/Glob/Grep/WebFetch），其余内置（含原生 Cron 三件）均停用。被模型问到的调用（沙盒外写、非沙盒重试、`curl|bash` 等）一律自动拒绝，模型自行降级或说"弄不了"。无监护、无超时、无先答生效。
- **沙盒**：`sandbox.enabled`、`failIfUnavailable`、`autoAllowBashIfSandboxed`、`enableWeakerNestedSandbox`、网络白名单＋`strictAllowlist`；容器 `security_opt: seccomp=unconfined`。
- **会话工作目录**：每 chat 一个 `data/workspaces/<sha256>` 目录作为回合/委托/拉取的 cwd，沙盒写入边界跟随；`/forget` 删除，30 天 prune；`DXKUMA_WORKSPACE_ISOLATION=0` 可关（ADR-0035）。
- **Auto mode 分类器**：`CLAUDE_CODE_AUTO_MODE_MODEL=deepseek-flash`、`CLAUDE_CODE_AUTO_MODE_SERVER=0`；不可用时回落 Manual＋全拒绝。
- **安全基线**（ADR-0022）：固定文本置自定义系统提示最前、零部署定制；反虚构条款保留。SDK 的 62 字前言在其前，接受。
- **防注入/角色连续**：基线防外部输入；漂移守护防自身偏离；不合并。
- **审计**：每次回合、工具、权限拒绝、commit、braked 记结构化审计；30 天；仅监护人可读，不进上下文。
- **隐私**：非必要 30 天；必要至 `/forget`；敏感桶 fail-closed；私聊与群场合隔离。

## 9. 运营与可观测

- **成本**：七池 reply/proactive/reflection/multimodal/embedding/delegate/tts，各自预算＋熔断；前台 reply 优先保；`/cost` 查日/月及 `DXKUMA_TIMEZONE`（未设回退 `TZ`，再回退进程本地时区）自然日 `[今日 00:00, 明日 00:00)` 内全部委托执行代次用量（不截断；监护人看全局，其他私聊用户只看本会话；窗口不含未来时间；日成本熔断同用该自然日窗口；迟到补记按实际发生时间入账）。
- **决策快照**：每次主动/沉默/回复记门控各级得分、级二裁决、注入条目、情感态、预算余量、命中意图；`/why` 拉最近一次进程侧解释；`/why_query` 给候选记忆分维度得分。
- **可测性**：门控、情感方程、召回打分、节奏、静默设计为无 IO 纯函数；时钟/随机/存储可注入；录制回放；性质测试。
- **可观测**：tracing/metrics/异常上报与快照同基建。

## 10. 存储

- **Postgres 表**：`chat`、`event`、`event_participants`、`fact`、`relation`、`relationship_axes`、`alias`、`affect_fast`、`affect_slow`、`knowledge`、`skill`、`action`、`archive`、`archive_failure`、`callback`、`intent`、`sent`、`round`、`decision`、`audit`、`ingest_job`、`cost`、`scheduled_job`、`job_completion`、`job_recovery`、`silence_budget`、`chat_unlock`、`chat_activity`、`recall_state`、`typing_status`、`slow_interrupt`、`pull_consent`、`sticker_learning`、`learned_sticker`、`delegate_task`、`pending_cost`、`reflection_state`、`proactivity_offset`、`proactive_attempt`、`unanswered`、`guardian`、`trial_whitelist`、`chat_setting`。
- **Qdrant**：episodic 与 checkpoint 两 collection；维度建库冻结，换 embedding＝全量 re-index。
- **迁移**：Alembic；schema 变更必须带 down。
- **清理作业**：30 天非必要清理、审计同 30 天；embedding 补批量扫描。

## 11. 测试与验收

- **纯函数**：情感方程、四因子打分、门控、沉默预算、回指解析、漂移判断、降级分支全部先移植旧测试再改。
- **回合**：状态机、刹车两层、commit 闸、崩溃恢复、at-most-once 发送。
- **平台**：UniMessage 渲染/降级矩阵、交互登记、媒体落盘、适配器契约。
- **e2e**：真机 QQ 群/私聊；每门冒烟。
- **并发**：门 3 起 50 并发压测；门 1 起崩溃演练。
- **reef**：契约一致性套件在门 0 建，CI 双跑。

## 12. 迁移门

每门＝单测全绿＋真机冒烟＋对应 ADR 验收项；不过不进下一门。

0. 骨架：仓/CI/schema/adapter/runner/reef 契约/回合状态机/sent log/审计/commit schema
1. 反应式：入口→防抖→最小闸→回合→reply→commit→embed→归档；崩溃恢复
2. 记忆全量：四因子/画像/事件/关系/别名/敏感/遗忘/archive/search_memory
3. 存在感：情感/沉默/已读延迟/打字/linger/门控/冷启动
4. 能动性：drive tick/自发目标/追问/状态/插句嘴（平台信号入口未接）
5. 反思/漂移/委托/跨平台/贴纸/多模态
6. 运营加固：成本/why/压测/审计/reef 移植

## 13. ADR

35 条全部落纸，索引与定性见 [`docs/adr/README.md`](adr/README.md)。新决策一律开新 ADR；实现与 ADR 冲突先改 ADR。
