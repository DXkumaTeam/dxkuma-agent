"""关系库 schema（门 0 最小集；后续门只增列）。

所有时间戳带时区；易变/半结构化内容用 JSON（Postgres 上为 JSONB）。
"""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    Column,
    Date,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    UniqueConstraint,
    false,
    func,
    or_,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB

metadata = MetaData()

JSONType = JSON().with_variant(JSONB(), "postgresql")


def _pk() -> Column[str]:
    return Column("id", String(32), primary_key=True)


def _chat() -> Column[str]:
    return Column("chat_id", String(128), nullable=False, index=True)


def _created() -> Column[datetime]:
    return Column(
        "created_at", DateTime(timezone=True), nullable=False, server_default=func.now()
    )


def _updated() -> Column[datetime]:
    return Column(
        "updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()
    )


chat = Table(
    "chat",
    metadata,
    Column("id", String(128), primary_key=True),
    Column("platform", String(32), nullable=False),
    Column("scope", String(16), nullable=False),
    _created(),
)

chat_forget = Table(
    "chat_forget",
    metadata,
    Column("chat_id", String(128), primary_key=True),
    Column("version", Integer, nullable=False, default=0, server_default="0"),
    _updated(),
)

event = Table(
    "event",
    metadata,
    _pk(),
    _chat(),
    Column("participants", JSONType, nullable=False),
    Column("description", Text, nullable=False),
    Column("quotes", JSONType, nullable=False, default=list),
    Column("importance", Integer, nullable=False, default=5),
    Column("sensitivity", String(16), nullable=False, default="normal"),
    Column("sensitive_category", String(32)),
    Column("source_ctx", String(128), nullable=False),
    Column("mood", JSONType),
    Column("occurred_at", DateTime(timezone=True), nullable=False),
    Column("event_id", String(32), index=True),
    Column("round_id", String(32), index=True),
    Column("archived", Boolean, nullable=False, default=False),
    Column("embedded", Boolean, nullable=False, default=False),
    Column("embed_model", String(128), nullable=False, default=""),
    _created(),
    Index("ix_event_chat_occurred", "chat_id", "occurred_at"),
    Index("ix_event_embedded", "embedded"),
    Index("ix_event_embed_model", "embed_model"),
)

event_participants = Table(
    "event_participants",
    metadata,
    Column(
        "event_id",
        String(32),
        ForeignKey("event.id", ondelete="CASCADE"),
        primary_key=True,
    ),
    Column("user_id", String(128), primary_key=True, index=True),
)

fact = Table(
    "fact",
    metadata,
    _pk(),
    Column("user_id", String(128), index=True),
    Column("scope", String(16), nullable=False, default="user"),
    Column("scope_id", String(128), nullable=False, index=True),
    Column("key", String(128), nullable=False),
    Column("value", Text, nullable=False),
    Column("confidence", Float, nullable=False, default=1.0),
    Column("importance", Integer),
    Column("status", String(16), nullable=False, default="tentative"),
    Column("source", String(32)),
    Column("sensitivity", String(16), nullable=False, default="normal"),
    Column("sensitive_category", String(32)),
    Column("source_ctx", String(128)),
    Column("round_id", String(32)),
    Column("promotion_count", Integer, nullable=False, default=0),
    Column("promotion_last_date", Date),
    _created(),
    _updated(),
    UniqueConstraint("scope", "scope_id", "key", "status", name="uq_fact_scope_key"),
)

relation = Table(
    "relation",
    metadata,
    _pk(),
    Column("user_a", String(128), nullable=False),
    Column("user_b", String(128), nullable=False),
    Column("label", String(64), nullable=False, default=""),
    Column("familiarity", Float),
    Column("trust", Float),
    Column("affinity", Float),
    Column("tension", Float),
    Column("knowing", Boolean, nullable=False, default=True),
    Column("sensitivity", String(16), nullable=False, default="normal"),
    Column("sensitive_category", String(32)),
    Column("source_ctx", String(128)),
    Column("round_id", String(32)),
    Column("evidence", Text, nullable=False, default=""),
    _created(),
    UniqueConstraint("user_a", "user_b", "label", name="uq_relation_pair_label"),
)

relationship_axes = Table(
    "relationship_axes",
    metadata,
    Column("persona", String(64), primary_key=True, default="default"),
    Column("user_id", String(128), primary_key=True),
    Column("familiarity", Float, nullable=False, default=0.0),
    Column("trust", Float, nullable=False, default=0.0),
    Column("affinity", Float, nullable=False, default=0.0),
    Column("tension", Float, nullable=False, default=0.0),
    Column("tension_updated_at", DateTime(timezone=True)),
    Column("last_familiarity_date", Date),
    Column("familiarity_day_count", Integer, nullable=False, default=0),
    _updated(),
)

alias = Table(
    "alias",
    metadata,
    _pk(),
    _chat(),
    Column("scope", String(16), nullable=False, default="chat"),
    Column("scope_id", String(128), nullable=False, index=True),
    Column("alias", String(128), nullable=False),
    Column("user_id", String(128), nullable=False),
    Column("round_id", String(32)),
    _created(),
    UniqueConstraint("scope", "scope_id", "alias", name="uq_alias_scope_alias"),
)

affect_fast = Table(
    "affect_fast",
    metadata,
    Column("chat_id", String(128), primary_key=True),
    Column("valence", Float, nullable=False),
    Column("energy", Float, nullable=False),
    Column("dominance", Float, nullable=False),
    Column("last_stimulus_label", String(32)),
    Column("last_stimulus_at", DateTime(timezone=True)),
    Column("last_outcome_label", String(32)),
    Column("last_outcome_at", DateTime(timezone=True)),
    _updated(),
)

affect_slow = Table(
    "affect_slow",
    metadata,
    _pk(),
    Column("subject_id", String(128), nullable=False, index=True),
    Column("subject_kind", String(16), nullable=False),
    Column("valence", Float, nullable=False),
    Column("energy", Float, nullable=False),
    Column("dominance", Float, nullable=False),
    _updated(),
    UniqueConstraint("subject_kind", "subject_id", name="uq_affect_slow_subject"),
)

knowledge = Table(
    "knowledge",
    metadata,
    _pk(),
    _chat(),
    Column("trigger_keywords", JSONType, nullable=False),
    Column("canonical_meaning", Text, nullable=False),
    Column("importance", Integer, nullable=False, default=5),
    Column("sensitivity", String(16), nullable=False, default="normal"),
    Column("sensitive_category", String(32)),
    Column("source_ctx", String(128), nullable=False),
    Column("round_id", String(32)),
    Column("date", Date),
    _created(),
    _updated(),
)

action = Table(
    "action",
    metadata,
    _pk(),
    Column("round_id", String(32), nullable=False, index=True),
    _chat(),
    Column("tool_name", String(128), nullable=False),
    Column("args_digest", Text, nullable=False, default=""),
    Column("result_digest", Text, nullable=False, default=""),
    _created(),
)

archive = Table(
    "archive",
    metadata,
    _pk(),
    _chat(),
    Column("role", String(16), nullable=False),
    Column("sender_id", String(128)),
    Column("content", Text, nullable=False),
    Column("occurred_at", DateTime(timezone=True), nullable=False),
    Column("round_id", String(32)),
    Column("kind", String(16), nullable=False, default="turn"),
    Column("seq", Integer, nullable=False, default=0),
    Column("embedded", Boolean, nullable=False, default=False),
    Column("embed_model", String(128), nullable=False, default=""),
    Column("hold_version", String(32)),
    _created(),
    Index("ix_archive_embedded", "embedded"),
    Index("ix_archive_embed_model", "embed_model"),
    Index("ix_archive_hold", "chat_id", "hold_version"),
)

archive_hold = Table(
    "archive_hold",
    metadata,
    Column("chat_id", String(128), primary_key=True),
    Column("version", String(32), nullable=False),
    _updated(),
)

archive_failure = Table(
    "archive_failure",
    metadata,
    Column("chat_id", String(128), primary_key=True),
    Column("count", Integer, nullable=False, default=0),
    Column("failed", Boolean, nullable=False, default=False),
    _updated(),
)

skill = Table(
    "skill",
    metadata,
    _pk(),
    Column("name", String(128), nullable=False, unique=True),
    Column("content", Text, nullable=False),
    Column("persona_version", String(64)),
    _created(),
)

job_completion = Table(
    "job_completion",
    metadata,
    Column("job_id", String(64), primary_key=True),
    Column("chat_id", String(128), nullable=False),
    Column("outcome", String(32), nullable=False),
    Column("round_id", String(32)),
    Column("payload", JSONType),
    Column("senders", JSONType),
    Column("profiles", JSONType),
    Column("pending_outcome", String(32)),
    Column("forget_version", Integer),
    _created(),
    _updated(),
)

job_recovery = Table(
    "job_recovery",
    metadata,
    Column("job_id", String(64), primary_key=True),
    _chat(),
    Column("started_round_id", String(32)),
    Column("started_owner_token", String(64)),
    Column("started_forget_version", Integer),
    Column("started_at", DateTime(timezone=True)),
    Column("journal_round_id", String(32)),
    Column("journal_pending_outcome", String(32)),
    Column("journal_payload", JSONType),
    Column("journal_senders", JSONType),
    Column("journal_profiles", JSONType),
    Column("journal_owner_token", String(64)),
    Column("journal_forget_version", Integer),
    Column("journal_at", DateTime(timezone=True)),
    _created(),
    _updated(),
)

callback = Table(
    "callback",
    metadata,
    _pk(),
    _chat(),
    Column("origin_round_id", String(32)),
    Column("kind", String(32), nullable=False),
    Column("payload", JSONType, nullable=False),
    Column("state", String(16), nullable=False, default="pending"),
    Column("attempts", Integer, nullable=False, server_default="0"),
    Column("claim_token", String(32)),
    Column("claimed_at", DateTime(timezone=True)),
    Column("fire_at", DateTime(timezone=True)),
    _created(),
)
# 最近一次登记使用的每会话待发上限；来源回合 from pending 公开为 kept 时
# 需按该上限重新收敛此前因隐藏而绕过的容量。
callback_capacity = Table(
    "callback_capacity",
    metadata,
    Column("chat_id", String(128), primary_key=True),
    Column("max_pending", Integer, nullable=False, server_default="0"),
    _updated(),
)
intent = Table(
    "intent",
    metadata,
    _pk(),
    _chat(),
    Column("origin_round_id", String(32)),
    Column("content", Text, nullable=False),
    Column("fire_at", DateTime(timezone=True)),
    Column("context_mode", Boolean, nullable=False, default=False),
    Column("state", String(16), nullable=False, default="pending"),
    _created(),
)

sent = Table(
    "sent",
    metadata,
    Column("key", String(32), primary_key=True),
    Column("round_id", String(32), nullable=False, index=True),
    _chat(),
    Column("job_id", String(64), index=True),
    Column("message_id", String(128), unique=True),
    Column("delivered", Boolean, nullable=False, default=False),
    Column("content", Text, nullable=False),
    Column("expects_reply", Boolean, nullable=False, default=False),
    Column("quote_message_id", String(128)),
    Column("recalled", Boolean, nullable=False, default=False),
    Column("edit_count", Integer, nullable=False, default=0),
    _created(),
    Index("ix_sent_chat_created", "chat_id", "created_at"),
)

round = Table(
    "round",
    metadata,
    Column("id", String(32), primary_key=True),
    _chat(),
    Column("trigger", String(32), nullable=False),
    Column("state", String(16), nullable=False),
    Column("sends", Integer, nullable=False, default=0),
    Column("committed", Boolean, nullable=False, default=False),
    Column("braked", Boolean, nullable=False, default=False),
    Column("degraded", Boolean, nullable=False, default=False),
    _created(),
    Column("closed_at", DateTime(timezone=True)),
    Column("owner_id", String(64)),
    Column("lease_until", DateTime(timezone=True)),
)

# 未接话回合清理完成的持久事实：Callback/委托终态事务据此串行失效。
ephemeral_cleanup = Table(
    "ephemeral_cleanup",
    metadata,
    Column("round_id", String(32), primary_key=True),
    _chat(),
    Column("cleaned_at", DateTime(timezone=True), nullable=False),
)

decision = Table(
    "decision",
    metadata,
    _pk(),
    _chat(),
    Column("round_id", String(32), index=True),
    Column("kind", String(32), nullable=False),
    Column("trigger_path", String(32)),
    Column("payload", JSONType, nullable=False),
    _created(),
    Index("ix_decision_chat_created", "chat_id", "created_at"),
)

audit = Table(
    "audit",
    metadata,
    Column("id", BigInteger().with_variant(Integer, "sqlite"), primary_key=True),
    Column("kind", String(64), nullable=False, index=True),
    Column("chat_id", String(128), index=True),
    Column("ts", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("payload", JSONType, nullable=False),
)

ingest_job = Table(
    "ingest_job",
    metadata,
    _pk(),
    Column("round_id", String(32), nullable=False, index=True),
    _chat(),
    Column("state", String(16), nullable=False, default="pending"),
    Column("noted", Boolean, nullable=False, default=False, server_default=false()),
    Column("attempts", Integer, nullable=False, default=0),
    Column("last_error", Text),
    Column("next_attempt_at", DateTime(timezone=True)),
    _created(),
    _updated(),
)

cost = Table(
    "cost",
    metadata,
    _pk(),
    Column("pool", String(16), nullable=False, index=True),
    Column("amount", Float, nullable=False),
    Column("tokens", Integer, nullable=False, server_default="0"),
    Column("input_tokens", Integer, nullable=False, server_default="0"),
    Column("cache_read_tokens", Integer, nullable=False, server_default="0"),
    Column("cache_creation_tokens", Integer, nullable=False, server_default="0"),
    Column("task_id", String(64), index=True),
    Column("charge_key", String(32)),
    _chat(),
    _created(),
)

pending_cost = Table(
    "pending_cost",
    metadata,
    Column("task_id", String(64), primary_key=True),
    Column("charge_key", String(32), primary_key=True),
    Column("chat_id", String(128), nullable=False, index=True),
    Column("tokens", Integer, nullable=False, server_default="0"),
    Column("cache_read", Integer, nullable=False, server_default="0"),
    Column("cache_creation", Integer, nullable=False, server_default="0"),
    Column("incurred_at", DateTime(timezone=True)),
    Column("history_state", String(32)),
    _created(),
    _updated(),
)

# 待记账台账的增量事件明细：每条事件带稳定身份，台账聚合与结算成本行都由它派生。
pending_cost_event = Table(
    "pending_cost_event",
    metadata,
    Column("task_id", String(64), primary_key=True),
    Column("charge_key", String(32), primary_key=True),
    Column("event_key", String(64), primary_key=True),
    Column("chat_id", String(128), nullable=False),
    Column("tokens", Integer, nullable=False, server_default="0"),
    Column("cache_read", Integer, nullable=False, server_default="0"),
    Column("cache_creation", Integer, nullable=False, server_default="0"),
    Column("incurred_at", DateTime(timezone=True)),
    _created(),
    _updated(),
)

# 旧 0046 把部分明细归并为合成事件后丢失的原始身份；迁移时登记，
# 之后带旧发生时间的重放可据此吸收而不再次计费。
pending_cost_legacy = Table(
    "pending_cost_legacy",
    metadata,
    Column("task_id", String(64), primary_key=True),
    Column("charge_key", String(32), primary_key=True),
    Column("chat_id", String(128), nullable=False, server_default=""),
    Column("tokens", Integer, nullable=False, server_default="0"),
    Column("cache_read", Integer, nullable=False, server_default="0"),
    Column("cache_creation", Integer, nullable=False, server_default="0"),
    Column("cutoff_at", DateTime(timezone=True)),
    _created(),
    _updated(),
)

# 0047/启动回填显式暴露的台账损坏（同键金额不一致、维度超额等）。
pending_cost_conflict = Table(
    "pending_cost_conflict",
    metadata,
    _pk(),
    Column("task_id", String(64), nullable=False, index=True),
    Column("charge_key", String(32), nullable=False),
    Column("kind", String(32), nullable=False),
    Column("event_key", String(64)),
    Column("detail", JSONType, nullable=False),
    _created(),
)

# 迁移来源/修复验证状态；区分旧版 0047 改写过的待账与当前算法可核实的待账。
pending_cost_meta = Table(
    "pending_cost_meta",
    metadata,
    Column("key", String(64), primary_key=True),
    Column("value", Text, nullable=False),
    _updated(),
)
pending_cost_verified = Table(
    "pending_cost_verified",
    metadata,
    Column("task_id", String(64), primary_key=True),
    Column("charge_key", String(32), primary_key=True),
    _created(),
)
# 逐事件验证事实：组级 verified 不能替组内每条历史事件作证。
pending_cost_verified_event = Table(
    "pending_cost_verified_event",
    metadata,
    Column("task_id", String(64), primary_key=True),
    Column("charge_key", String(32), primary_key=True),
    Column("event_key", String(64), primary_key=True),
    _created(),
)
# 逐事件守恒证明：记录该事件归属类别、类别事件总量与已付事件的算术关系。
pending_cost_proof = Table(
    "pending_cost_proof",
    metadata,
    Column("task_id", String(64), primary_key=True),
    Column("charge_key", String(32), primary_key=True),
    Column("event_key", String(64), primary_key=True),
    Column("kind", String(32), nullable=False),
    Column("detail", JSONType, nullable=False),
    _created(),
)
# 存量事件必须携带逐事件证明才能结算；运行期新事件不写入本表，按自身构造事实入账。
pending_cost_proof_required = Table(
    "pending_cost_proof_required",
    metadata,
    Column("task_id", String(64), primary_key=True),
    Column("charge_key", String(32), primary_key=True),
    Column("event_key", String(64), primary_key=True),
    _created(),
)
# 迁移时为每条存量待账固化独立权威事实：运行期准入以本表、正式事件行与
# 费用行交叉核对，而不是让 proof 自己证明自己。
pending_cost_proof_gate = Table(
    "pending_cost_proof_gate",
    metadata,
    Column("task_id", String(64), primary_key=True),
    Column("charge_key", String(32), primary_key=True),
    Column("events", JSONType, nullable=False),
    Column("event_total", JSONType, nullable=False),
    Column("paid_total", JSONType, nullable=False),
    Column("paid_cost_ids", JSONType, nullable=False),
    Column("baseline", JSONType, nullable=False),
    _created(),
)
# 独立于可被篡改/删除的 proof/gate 的历史作用域与事实快照：事件金额、账期、
# 会话归属与已付集合均以此为准，运行期只核对不重新签发。
pending_cost_gate_scope = Table(
    "pending_cost_gate_scope",
    metadata,
    Column("task_id", String(64), primary_key=True),
    Column("charge_key", String(32), primary_key=True),
    Column("events", JSONType, nullable=False),
    Column("observed_events", JSONType, nullable=False),
    Column("event_total", JSONType, nullable=False),
    Column("event_facts", JSONType, nullable=False),
    Column("charge_facts", JSONType, nullable=False),
    Column("paid_total", JSONType, nullable=False),
    Column("paid_cost_ids", JSONType, nullable=False),
    Column("baseline", JSONType, nullable=False),
    Column("baseline_source", String(64), nullable=False),
    Column("legacy_baseline", JSONType),
    _created(),
)
# 待账历史账本：0056 后唯一授权权威。runtime_new/runtime_adopted 由新版本
# 正常运行时签发；migration_legacy 只复制旧来源候补，不等于已验真相。
pending_cost_history = Table(
    "pending_cost_history",
    metadata,
    Column("task_id", String(64), primary_key=True),
    Column("charge_key", String(32), primary_key=True),
    Column("revision", Integer, nullable=False, server_default="1"),
    Column("origin", String(32), nullable=False),
    Column("state", String(32), nullable=False),
    Column("scope_keys", JSONType, nullable=False),
    Column("authorized_events", JSONType, nullable=False),
    Column("candidate_events", JSONType, nullable=False),
    Column("candidates", JSONType, nullable=False),
    Column("charge_facts", JSONType, nullable=False),
    Column("paid_cost_ids", JSONType, nullable=False),
    Column("paid_total", JSONType, nullable=False),
    Column("baseline", JSONType),
    Column("baseline_source", String(64)),
    _created(),
    _updated(),
)
# 历史状态机只增不改审计；结算/清投影不删除。
pending_cost_history_audit = Table(
    "pending_cost_history_audit",
    metadata,
    Column("id", String(64), primary_key=True),
    Column("task_id", String(64), nullable=False),
    Column("charge_key", String(32), nullable=False),
    Column("revision", Integer, nullable=False),
    Column("actor", String(128), nullable=False),
    Column("action", String(64), nullable=False),
    Column("reason", Text),
    Column("before", JSONType),
    Column("after", JSONType),
    _created(),
)
# 0056 cutover 前身份快照：用于证明旧版迁移后新建的 native pending 身份。
pending_cost_history_identity = Table(
    "pending_cost_history_identity",
    metadata,
    Column("task_id", String(64), primary_key=True),
    Column("charge_key", String(32), primary_key=True),
    Column("migration_id", String(32), nullable=False),
    Column("source", String(64), nullable=False),
    _created(),
)
# 未接话来源的保留决定：pending 期间派生 Callback/Intent 不得被其他实例消费。
round_ephemeral_decision = Table(
    "round_ephemeral_decision",
    metadata,
    Column("round_id", String(32), primary_key=True),
    Column("chat_id", String(128), nullable=False),
    Column("decision", String(16), nullable=False),
    _updated(),
)

scheduled_job = Table(
    "scheduled_job",
    metadata,
    _pk(),
    Column("kind", String(32), nullable=False),
    _chat(),
    Column("fire_at", DateTime(timezone=True), nullable=False, index=True),
    Column("payload", JSONType, nullable=False),
    Column("state", String(16), nullable=False, default="pending"),
    Column("attempts", Integer, nullable=False, default=0),
    Column("claim_token", String(32)),
    Column("claimed_at", DateTime(timezone=True)),
    Column("last_error", Text),
    _created(),
    _updated(),
    Index("ix_scheduled_due", "kind", "state", "fire_at"),
    Index(
        "uq_scheduled_active_chat_kind",
        "kind",
        "chat_id",
        unique=True,
        sqlite_where=text("state IN ('pending', 'claimed')"),
        postgresql_where=text("state IN ('pending', 'claimed')"),
    ),
)

silence_budget = Table(
    "silence_budget",
    metadata,
    Column("chat_id", String(128), primary_key=True),
    Column("tokens", Float),
    Column("interrupt_tokens", Float),
    Column("interrupt_updated_at", DateTime(timezone=True)),
    _updated(),
)

chat_unlock = Table(
    "chat_unlock",
    metadata,
    Column("chat_id", String(128), primary_key=True),
    Column("unlock_level", Float, nullable=False, default=0.0),
    Column("event_count", Integer, nullable=False, default=0),
    Column("fact_count", Integer, nullable=False, default=0),
    Column("sender_count", Integer, nullable=False, default=0),
    _updated(),
)

chat_activity = Table(
    "chat_activity",
    metadata,
    Column("chat_id", String(128), primary_key=True),
    Column("last_activity_at", DateTime(timezone=True), nullable=False),
    Column("ambient_rate", Float, nullable=False, default=0.0),
    _updated(),
)

recall_state = Table(
    "recall_state",
    metadata,
    Column("chat_id", String(128), primary_key=True),
    Column("next_due_at", DateTime(timezone=True)),
    Column("override_until", DateTime(timezone=True)),
    _updated(),
)

pull_consent = Table(
    "pull_consent",
    metadata,
    Column("user_id", String(128), primary_key=True),
    Column("enabled", Boolean, nullable=False, default=False),
    Column("last_pulled_at", DateTime(timezone=True)),
    _updated(),
)

typing_status = Table(
    "typing_status",
    metadata,
    Column("user_id", String(128), primary_key=True),
    Column("at", DateTime(timezone=True), nullable=False),
)

slow_interrupt = Table(
    "slow_interrupt",
    metadata,
    Column("chat_id", String(128), primary_key=True),
    Column("enabled", Boolean, nullable=False, default=False),
    Column("last_at", DateTime(timezone=True)),
    _updated(),
)

sticker_learning = Table(
    "sticker_learning",
    metadata,
    Column("chat_id", String(128), primary_key=True),
    Column("enabled", Boolean, nullable=False, default=False),
    _updated(),
)

learned_sticker = Table(
    "learned_sticker",
    metadata,
    _pk(),
    _chat(),
    Column("sticker_ref", String(512), nullable=False),
    Column("meaning", Text, nullable=False),
    _created(),
    UniqueConstraint("chat_id", "sticker_ref", name="uq_sticker_chat_ref"),
)

delegate_task = Table(
    "delegate_task",
    metadata,
    _pk(),
    _chat(),
    Column("prompt", Text, nullable=False),
    Column("origin_round_id", String(32)),
    Column("forget_version", Integer),
    Column("state", String(16), nullable=False, default="running"),
    Column("pending_state", String(16)),
    Column("preemptible", Boolean, nullable=False, server_default="false"),
    Column("owner_id", String(64)),
    Column("lease_until", DateTime(timezone=True)),
    Column("cancel_requested", Boolean, nullable=False, server_default=false()),
    Column("result", Text),
    Column("cost_tokens", Integer),
    Column("cost_cache_read", Integer),
    Column("cost_cache_creation", Integer),
    Column("cost_settled_at", DateTime(timezone=True)),
    _created(),
    _updated(),
    Index(
        "uq_delegate_running_chat",
        "chat_id",
        unique=True,
        sqlite_where=text("state = 'running'"),
        postgresql_where=text("state = 'running'"),
    ),
)


def pending_cost_clause(table: Table):
    """待记账行的唯一判定：任一成本列非 NULL（包括显式零值）。"""
    return or_(
        table.c.cost_tokens.is_not(None),
        table.c.cost_cache_read.is_not(None),
        table.c.cost_cache_creation.is_not(None),
    )


guardian = Table(
    "guardian",
    metadata,
    Column("user_id", String(64), primary_key=True),
    _created(),
)

trial_whitelist = Table(
    "trial_whitelist",
    metadata,
    Column("chat_id", String(128), primary_key=True),
    _created(),
)

reflection_state = Table(
    "reflection_state",
    metadata,
    Column("id", String(16), primary_key=True),
    Column("last_run_at", DateTime(timezone=True)),
    _updated(),
)

proactivity_offset = Table(
    "proactivity_offset",
    metadata,
    Column("chat_id", String(128), primary_key=True),
    Column("offset", Float, nullable=False, default=0.0),
    _updated(),
)

proactive_attempt = Table(
    "proactive_attempt",
    metadata,
    _pk(),
    _chat(),
    Column("round_id", String(32), index=True),
    Column("sent_at", DateTime(timezone=True), nullable=False),
    Column("outcome", String(16)),
    Column("outcome_at", DateTime(timezone=True)),
    Column("reflected", Boolean, nullable=False, default=False),
    _created(),
    Index("ix_attempt_chat_sent", "chat_id", "sent_at"),
)

unanswered = Table(
    "unanswered",
    metadata,
    _pk(),
    _chat(),
    Column("message_id", String(128), nullable=False),
    Column("sent_at", DateTime(timezone=True), nullable=False),
    Column("stage", Integer, nullable=False, default=0),
    Column("answered_at", DateTime(timezone=True)),
    _created(),
)

chat_setting = Table(
    "chat_setting",
    metadata,
    Column("chat_id", String(128), primary_key=True),
    Column("key", String(32), primary_key=True),
    Column("value", Text, nullable=False, default=""),
    _updated(),
)
