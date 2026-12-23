"""聊天管理命令与测试模式门（从 entry_reactive 拆出）。"""

from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime
from pathlib import Path

from nonebot import on_command, on_message, on_notice
from nonebot.adapters import Event
from nonebot.adapters.onebot.v11 import Bot
from nonebot.internal.matcher import Matcher

import dxkuma_agent.entry_reactive as er
from dxkuma_agent.adapters.onebot11 import CAPABILITIES
from dxkuma_agent.adapters.onebot12 import normalize
from dxkuma_agent.domain import ChatKey, Scope
from dxkuma_agent.ops.audit_view import render as render_audit
from dxkuma_agent.ops.audit_view import render_jsonl
from dxkuma_agent.ops.cost import render as render_cost
from dxkuma_agent.ops.explain import explain
from dxkuma_agent.ops.health import collect as collect_health
from dxkuma_agent.ops.health import render as render_health
from dxkuma_agent.ops.health_digest import render as render_health_digest
from dxkuma_agent.ops.model_probe import probe as probe_model
from dxkuma_agent.ops.why_query import render as render_why_query
from dxkuma_agent.ops.why_query import render_offline
from dxkuma_agent.runner.workspace import remove as remove_workspace
from dxkuma_agent.storage.affect import SqlAffect

logger = logging.getLogger(__name__)

trial_message_gate = on_message(priority=1, block=False)
trial_notice_gate = on_notice(priority=1, block=False)
forget_cmd = on_command("forget", priority=5)
why_cmd = on_command("why", priority=5)
setsticker_cmd = on_command("setsticker", priority=5)
consent_cmd = on_command("consent", priority=5)
cost_cmd = on_command("cost", priority=5)
why_query_cmd = on_command("why_query", priority=5)
audit_cmd = on_command("audit", priority=5)
admin_cmd = on_command("admin", priority=5)
trial_cmd = on_command("trial", priority=5)
revoke_cmd = on_command("revoke", priority=5)
slow_cmd = on_command("setslowinterrupt", priority=5)
diagnose_cmd = on_command("diagnose", priority=5)
setmodel_cmd = on_command("setmodel", priority=5)
settool_cmd = on_command("settool", priority=5)
reloadprompt_cmd = on_command("reloadprompt", priority=5)


def _event_chat(event: Event) -> ChatKey | None:
    raw = event.model_dump()
    actor = str(raw.get("user_id") or "")
    if not actor:
        return None
    group_id = raw.get("group_id")
    scope = Scope.GROUP if group_id else Scope.PRIVATE
    return ChatKey("onebot12", scope, str(group_id or actor))


async def _trial_allows(chat: ChatKey, sender_id: str) -> bool:
    """测试模式关闭时全放行；开启时只放行管理员私聊与白名单（异常 fail-closed）。"""
    if not er.SETTINGS.trial_mode:
        return True
    try:
        if chat.scope is Scope.PRIVATE and await er._is_admin(sender_id):
            return True
        if er._trial is None:
            return False
        return await er._trial.exists(str(chat))
    except Exception:
        logger.warning("trial 白名单查询失败，按拒绝处理", exc_info=True)
        return False


def _parse_trial_target(tokens: list[str]) -> str | None:
    if len(tokens) == 1 and tokens[0].count(":") >= 2:
        try:
            chat = ChatKey.parse(tokens[0])
        except ValueError:
            return None
        return str(chat) if chat.native_id.isdigit() else None
    if len(tokens) == 2 and tokens[0] in {"group", "private"}:
        scope, native_id = tokens
        if native_id.isdigit() and len(native_id) <= 32:
            return f"onebot12:{scope}:{native_id}"
    return None


@trial_message_gate.handle()
async def _gate_trial_message(bot: Bot, event: Event, matcher: Matcher) -> None:
    inbound = normalize(er.to_onebot12(event))
    if inbound is None or await _trial_allows(inbound.chat, inbound.sender_id):
        return
    matcher.stop_propagation()
    await matcher.finish()


@trial_notice_gate.handle()
async def _gate_trial_notice(bot: Bot, event: Event, matcher: Matcher) -> None:
    chat = _event_chat(event)
    if chat is None:
        return
    actor = str(event.model_dump().get("user_id") or "")
    if await _trial_allows(chat, actor):
        return
    matcher.stop_propagation()
    await matcher.finish()


@forget_cmd.handle()
async def _on_forget(bot: Bot, event: Event) -> None:
    inbound = normalize(er.to_onebot12(event))
    if inbound is None:
        return
    if inbound.chat.scope is not Scope.PRIVATE:
        await forget_cmd.finish("私聊里发 /forget 才有效。")
    if er._db is None or er._vectors is None:
        await forget_cmd.finish("还没准备好。")
    await er.forget_chat(er._db, er._vectors, str(inbound.chat))
    if er.SETTINGS.workspace_isolation:
        await asyncio.to_thread(
            remove_workspace, er.SETTINGS.workspace_root, inbound.chat
        )
    await forget_cmd.finish(
        "清掉了本会话的短期上下文；画像和长期记忆只是降权，不物理删除。"
    )


@why_cmd.handle()
async def _on_why(bot: Bot, event: Event) -> None:
    inbound = normalize(er.to_onebot12(event))
    if inbound is None:
        return
    if inbound.chat.scope is not Scope.PRIVATE:
        await why_cmd.finish("私聊里发 /why 才有效。")
    if er._decisions is None:
        await why_cmd.finish("还没准备好。")
    row = await er._decisions.latest(str(inbound.chat))
    if row is None:
        await why_cmd.finish("本会话还没有决策记录。")
    await why_cmd.finish(explain(row))


@revoke_cmd.handle()
async def _on_revoke(bot: Bot, event: Event) -> None:
    inbound = normalize(er.to_onebot12(event))
    if inbound is None:
        return
    if inbound.chat.scope is not Scope.PRIVATE and not await er._is_admin(
        inbound.sender_id
    ):
        await revoke_cmd.finish("群里只有监护人能撤回。")
    if er._service is None:
        await revoke_cmd.finish("还没准备好。")
    sent_log = er._service.sent_log
    message_id = inbound.reply_to or await sent_log.latest_message(str(inbound.chat))
    if not message_id:
        await revoke_cmd.finish("没有可撤回的消息。")
    rec = await sent_log.by_message(message_id)
    if rec is None or rec.chat_id != str(inbound.chat):
        await revoke_cmd.finish("只能撤回本会话里我发出的消息。")
    if rec.recalled:
        await revoke_cmd.finish("这条已经撤回过了。")
    sent_at = rec.sent_at
    if sent_at.tzinfo is None:
        sent_at = sent_at.replace(tzinfo=UTC)
    if (
        datetime.now(UTC) - sent_at
    ).total_seconds() > er.SETTINGS.recall_window_seconds:
        await revoke_cmd.finish("超出撤回窗口。")
    if er._executor is not None and not er._executor.allow_recall(str(inbound.chat)):
        await revoke_cmd.finish("撤回太频繁，先不发。")
    try:
        await bot.call_api("delete_msg", message_id=message_id)
    except Exception:
        await revoke_cmd.finish("撤回失败（可能超时或平台不支持）。")
    await sent_log.mark_recalled(rec.key)
    await revoke_cmd.finish("已撤回。")


@slow_cmd.handle()
async def _on_setslowinterrupt(bot: Bot, event: Event) -> None:
    inbound = normalize(er.to_onebot12(event))
    if inbound is None:
        return
    if inbound.chat.scope is not Scope.GROUP:
        await slow_cmd.finish("在群里发 /setslowinterrupt on|off。")
    if not await er._is_group_admin(bot, inbound.chat.native_id, inbound.sender_id):
        await slow_cmd.finish("只有群管理员/群主能开关插句嘴。")
    if er._slow is None:
        await slow_cmd.finish("还没准备好。")
    arg = event.get_plaintext().strip().split(maxsplit=1)
    value = arg[1].strip().lower() if len(arg) > 1 else ""
    if value not in {"on", "off"}:
        await slow_cmd.finish("用法：/setslowinterrupt on|off")
    await er._slow.set_enabled(str(inbound.chat), value == "on")
    if value == "on":
        await slow_cmd.finish(
            "已开启：被 @/回复后 "
            f"{int(er.SETTINGS.slow_interrupt_window_seconds)} 秒窗口内，"
            "会读群里的非 @ 消息并判断要不要插句嘴；未被接话的内容不留存。"
        )
    await slow_cmd.finish("已关闭。")


@setsticker_cmd.handle()
async def _on_setsticker(bot: Bot, event: Event) -> None:
    inbound = normalize(er.to_onebot12(event))
    if inbound is None:
        return
    if inbound.chat.scope is not Scope.PRIVATE and not await er._is_admin(
        inbound.sender_id
    ):
        await setsticker_cmd.finish("群里只有监护人能开关贴纸学习。")
    if er._stickers is None:
        await setsticker_cmd.finish("还没准备好。")
    arg = event.get_plaintext().strip().split(maxsplit=1)
    value = arg[1].strip().lower() if len(arg) > 1 else ""
    if value not in {"on", "off"}:
        await setsticker_cmd.finish("用法：/setsticker on|off")
    if value == "on" and not CAPABILITIES.sticker:
        await setsticker_cmd.finish("当前平台没声明贴纸能力，先不开。")
    await er._stickers.set_enabled(str(inbound.chat), value == "on")
    if value == "on":
        await setsticker_cmd.finish(
            "开始学习本会话里的贴纸（采集的是他人发的内容，识别结果留在本会话）。"
        )
    await setsticker_cmd.finish("已停止学习贴纸。")


@setmodel_cmd.handle()
async def _on_setmodel(bot: Bot, event: Event) -> None:
    inbound = normalize(er.to_onebot12(event))
    if inbound is None:
        return
    if inbound.chat.scope is Scope.GROUP:
        allowed = await er._is_group_admin(
            bot, inbound.chat.native_id, inbound.sender_id
        )
    else:
        allowed = await er._is_admin(inbound.sender_id)
    if not allowed:
        await setmodel_cmd.finish("只有管理员能切模型。")
    if er._chat_settings is None or er._audit is None:
        await setmodel_cmd.finish("还没准备好。")
    parts = (inbound.text or "").strip().split(maxsplit=1)
    name = parts[1].strip() if len(parts) > 1 else ""
    if not name:
        await setmodel_cmd.finish("用法：/setmodel <模型名>（default 恢复默认）")
    if name.casefold() in {"default", "off"}:
        await er._chat_settings.set_model(str(inbound.chat), None)
        await er._audit.write("model_reset", chat_id=str(inbound.chat))
        await setmodel_cmd.finish("已恢复默认模型。")
    await er._chat_settings.set_model(str(inbound.chat), name)
    await er._audit.write(
        "model_set", chat_id=str(inbound.chat), model=name, by=inbound.sender_id
    )
    await setmodel_cmd.finish(
        f"本会话已切到 {name}。注意 DXKUMA_MODEL_MEDIA_KINDS 不会跟着变："
        "多模态能力是绑在主模型身份上的静态声明，需要手动改。"
    )


@settool_cmd.handle()
async def _on_settool(bot: Bot, event: Event) -> None:
    inbound = normalize(er.to_onebot12(event))
    if inbound is None:
        return
    if inbound.chat.scope is Scope.GROUP:
        allowed = await er._is_group_admin(
            bot, inbound.chat.native_id, inbound.sender_id
        )
    else:
        allowed = await er._is_admin(inbound.sender_id)
    if not allowed:
        await settool_cmd.finish("只有管理员能开关工具。")
    if er._chat_settings is None or er._tool_registry is None or er._audit is None:
        await settool_cmd.finish("还没准备好。")
    parts = (inbound.text or "").strip().split(maxsplit=2)
    name = parts[1].strip() if len(parts) > 1 else ""
    value = parts[2].strip().lower() if len(parts) > 2 else ""
    if not name or value not in {"on", "off"}:
        await settool_cmd.finish("用法：/settool <工具名> on|off")
    if name not in er._tool_registry.names():
        await settool_cmd.finish(f"没有这个外部工具：{name}")
    await er._chat_settings.set_tool(str(inbound.chat), name, enabled=value == "on")
    await er._audit.write(
        "tool_toggled",
        chat_id=str(inbound.chat),
        tool=name,
        enabled=value == "on",
        by=inbound.sender_id,
    )
    await settool_cmd.finish(f"已{'开启' if value == 'on' else '关闭'}工具 {name}。")


@reloadprompt_cmd.handle()
async def _on_reloadprompt(bot: Bot, event: Event) -> None:
    inbound = normalize(er.to_onebot12(event))
    if inbound is None:
        return
    if not await er._is_admin(inbound.sender_id):
        await reloadprompt_cmd.finish("只有监护人能重载人格。")
    if er._executor is None:
        await reloadprompt_cmd.finish("还没准备好。")
    if not er.SETTINGS.persona_path:
        await reloadprompt_cmd.finish("没配人格文件。")
    er._executor.reload_persona()
    if er._audit is not None:
        await er._audit.write("persona_reloaded", by=inbound.sender_id)
    await reloadprompt_cmd.finish("人格提示已重载，下一回合生效。")


@diagnose_cmd.handle()
async def _on_diagnose(bot: Bot, event: Event) -> None:
    inbound = normalize(er.to_onebot12(event))
    if inbound is None:
        return
    if not await er._is_admin(inbound.sender_id):
        await diagnose_cmd.finish("只有监护人能看健康检查。")
    if er._db is None:
        await diagnose_cmd.finish("还没准备好。")
    parts = (inbound.text or "").strip().split(maxsplit=1)
    sub = parts[1].strip().lower() if len(parts) > 1 else ""
    if sub == "digest":
        rows = await er._audit.recent(7, kind="health_digest") if er._audit else []
        await diagnose_cmd.finish(render_health_digest(rows))
    if sub == "model":
        state, ms = await probe_model(
            cc_bin=er.SETTINGS.cc_bin,
            model=er.SETTINGS.model,
            sandbox=er.SETTINGS.sandbox,
        )
        if er._audit is not None:
            await er._audit.write("model_probe", state=state, ms=ms)
        await diagnose_cmd.finish(f"主模型：{state}（{ms} ms）")
    try:
        signals = await collect_health(
            er._db,
            er.SETTINGS.health,
            skills=er._skills,
            vectors=er._vectors,
            skill_collection=er.SETTINGS.skill_collection,
            embedding_model=er.SETTINGS.embedding_model,
        )
    except Exception as exc:
        await diagnose_cmd.finish(f"健康检查失败：{type(exc).__name__}（详情见日志）")
    if er._audit is not None:
        for sig in signals:
            if sig.triggered:
                await er._audit.write("health_signal", name=sig.name, value=sig.value)
    await diagnose_cmd.finish(render_health(signals))


@consent_cmd.handle()
async def _on_consent(bot: Bot, event: Event) -> None:
    inbound = normalize(er.to_onebot12(event))
    if inbound is None:
        return
    if inbound.chat.scope is not Scope.PRIVATE:
        await consent_cmd.finish("私聊里发 /consent on|off 才有效。")
    arg = event.get_plaintext().strip().split(maxsplit=1)
    value = arg[1].strip().lower() if len(arg) > 1 else ""
    if value not in {"on", "off"}:
        await consent_cmd.finish("用法：/consent on|off")
    from dxkuma_agent.storage.pull import SqlPull

    if er._db is None:
        await consent_cmd.finish("还没准备好。")
    await SqlPull(er._db).set(inbound.sender_id, value == "on")
    if value == "on":
        await consent_cmd.finish(
            "同意后我会偶尔拉取你其他平台的公开资料写进画像；发 /consent off 随时撤回。"
        )
    await consent_cmd.finish("已撤回跨平台拉取同意（已写入的画像保留）。")


@cost_cmd.handle()
async def _on_cost(bot: Bot, event: Event) -> None:
    inbound = normalize(er.to_onebot12(event))
    if inbound is None:
        return
    if inbound.chat.scope is not Scope.PRIVATE:
        await cost_cmd.finish("私聊里发 /cost 才有效。")
    if er._cost is None:
        await cost_cmd.finish("还没准备好。")
    caps = {
        "reply": er.SETTINGS.cost_cap_reply,
        "proactive": er.SETTINGS.cost_cap_proactive,
        "reflection": er.SETTINGS.cost_cap_reflection,
        "multimodal": er.SETTINGS.cost_cap_multimodal,
        "embedding": er.SETTINGS.cost_cap_embedding,
        "delegate": er.SETTINGS.cost_cap_delegate,
        "tts": er.SETTINGS.cost_cap_tts,
    }
    # 监护人可以看全局代次明细；其他私聊用户只看当前会话，避免泄露
    # 其他会话的执行代次与资源用量。
    generation_chat = (
        None if await er._is_admin(inbound.sender_id) else str(inbound.chat)
    )
    await cost_cmd.finish(
        render_cost(
            await er._cost.summary(),
            caps,
            month=await er._cost.summary(days=30),
            tokens=await er._cost.token_summary(),
            cache=await er._cost.cache_summary(),
            delegate_generations=await er._cost.delegate_generations(
                chat_id=generation_chat
            ),
        )
    )


@why_query_cmd.handle()
async def _on_why_query(bot: Bot, event: Event) -> None:
    inbound = normalize(er.to_onebot12(event))
    if inbound is None:
        return
    if inbound.chat.scope is not Scope.PRIVATE:
        await why_query_cmd.finish("私聊里发 /why_query 才有效。")
    if er._memory is None or er._weights is None or er._service is None:
        await why_query_cmd.finish("检索还没准备好。")
    tail = event.get_plaintext().strip()
    tail = tail.split(maxsplit=1)[1] if len(tail.split(maxsplit=1)) > 1 else ""
    if not tail:
        await why_query_cmd.finish("用法：/why_query <query> [@valence,energy]")
    query, _, mood_raw = tail.partition(" @")
    if er._embedder is None:
        rows = await er._memory.search_text(
            inbound.chat,
            inbound.sender_id,
            query,
            pool=er.SETTINGS.recall_candidate_pool,
        )
        await why_query_cmd.finish(render_offline(rows))
    mood = None
    if mood_raw:
        try:
            v, e = [float(x) for x in mood_raw.split(",")]
            mood = (v, e)
        except ValueError:
            mood = None
    if mood is None and er._db is not None:
        state = await SqlAffect(er._db, params=er.SETTINGS.affect).effective_fast(
            str(inbound.chat),
            start_hour=er.SETTINGS.circadian_start_hour,
            end_hour=er.SETTINGS.circadian_end_hour,
            amount=er.SETTINGS.circadian_amount,
        )
        mood = (state.valence, state.energy)
    if er._cost is not None:
        if await er._cost.over("embedding", er.SETTINGS.cost_cap_embedding):
            if er._audit is not None:
                await er._audit.write(
                    "cost_rejected",
                    chat_id=str(inbound.chat),
                    pool="embedding",
                    path="why_query",
                )
            rows = await er._memory.search_text(
                inbound.chat,
                inbound.sender_id,
                query,
                pool=er.SETTINGS.recall_candidate_pool,
            )
            await why_query_cmd.finish(render_offline(rows))
            return
        await er._cost.add("embedding", chat_id=str(inbound.chat))
    try:
        from dxkuma_agent.memory.embedding import embed_meter

        with embed_meter() as meter:
            vector = (await er._embedder.embed([query[:200]]))[0]
        if meter[0] and er._cost is not None:
            await er._cost.add(
                "embedding", amount=0.0, tokens=meter[0], chat_id=str(inbound.chat)
            )
    except Exception:
        rows = await er._memory.search_text(
            inbound.chat,
            inbound.sender_id,
            query,
            pool=er.SETTINGS.recall_candidate_pool,
        )
        await why_query_cmd.finish(render_offline(rows))
    rows = await er._memory.explain_recall(
        inbound.chat,
        inbound.sender_id,
        vector,
        pool=er.SETTINGS.recall_candidate_pool,
        weights=er._weights,
        current_mood=mood,
    )
    await why_query_cmd.finish(render_why_query(rows))


@audit_cmd.handle()
async def _on_audit(bot: Bot, event: Event) -> None:
    from datetime import UTC, datetime

    inbound = normalize(er.to_onebot12(event))
    if inbound is None:
        return
    if inbound.chat.scope is not Scope.PRIVATE:
        await audit_cmd.finish("私聊里发 /audit 才有效。")
    if not await er._is_admin(inbound.sender_id):
        await audit_cmd.finish("只有监护人能看审计。")
    if er._audit is None:
        await audit_cmd.finish("还没准备好。")
    tokens = event.get_plaintext().strip().split()[1:]
    export = bool(tokens and tokens[0] == "export")
    if export:
        tokens = tokens[1:]
    limit, chat_id, kind = 50, None, None
    for token in tokens:
        if token.startswith("chat="):
            chat_id = token[5:].strip() or None
        elif token.startswith("kind="):
            value = token[5:].strip()
            if (
                value
                and len(value) <= 32
                and all(c.isalnum() or c == "_" for c in value)
            ):
                kind = value
        else:
            try:
                limit = int(token)
            except ValueError:
                pass
    limit = max(1, min(200, limit))
    rows = await er._audit.recent(limit, chat_id=chat_id, kind=kind)
    if export:
        folder = Path(er.SETTINGS.audit_export_dir)
        name = datetime.now(UTC).strftime("audit-%Y%m%d-%H%M%S.jsonl")
        payload = render_jsonl(rows)

        def _write() -> Path:
            folder.mkdir(parents=True, exist_ok=True)
            path = folder / name
            path.write_text(payload, encoding="utf-8")
            return path

        path = await asyncio.to_thread(_write)
        await audit_cmd.finish(f"已导出 {len(rows)} 条到 {path}")
    await audit_cmd.finish(render_audit(rows))


@admin_cmd.handle()
async def _on_admin(bot: Bot, event: Event) -> None:
    inbound = normalize(er.to_onebot12(event))
    if inbound is None:
        return
    if inbound.chat.scope is not Scope.PRIVATE:
        await admin_cmd.finish("私聊里发 /admin 才有效。")
    if er._guardians is None or er._audit is None:
        await admin_cmd.finish("还没准备好。")
    if not await er._is_admin(inbound.sender_id):
        await admin_cmd.finish("只有监护人能改名单。")
    args = event.get_plaintext().strip().split(maxsplit=2)
    sub = args[1].lower() if len(args) > 1 else "list"
    if sub == "list":
        ids = await er._guardians.all()
        await admin_cmd.finish(
            "监护人：" + ", ".join(ids)
            if ids
            else "名单为空：当前任何人可管理，先 add 一个锁定。"
        )
    if sub not in {"add", "remove"} or len(args) < 3:
        await admin_cmd.finish("用法：/admin [list|add <qq>|remove <qq>]")
    user_id = args[2].strip()
    if not user_id.isdigit() or len(user_id) > 32:
        await admin_cmd.finish("user_id 应为数字 QQ。")
    if sub == "add":
        await er._guardians.add(user_id)
        await er._audit.write("guardian_added", user_id=user_id, by=inbound.sender_id)
        await admin_cmd.finish(f"已加入监护人：{user_id}")
    removed = await er._guardians.remove(user_id)
    await er._audit.write("guardian_removed", user_id=user_id, by=inbound.sender_id)
    await admin_cmd.finish("已移除。" if removed else "本来就不在名单里。")


@trial_cmd.handle()
async def _on_trial(bot: Bot, event: Event) -> None:
    inbound = normalize(er.to_onebot12(event))
    if inbound is None:
        return
    if inbound.chat.scope is not Scope.PRIVATE:
        await trial_cmd.finish("私聊里发 /trial 才有效。")
    if er._trial is None or er._audit is None:
        await trial_cmd.finish("还没准备好。")
    if not await er._is_admin(inbound.sender_id):
        await trial_cmd.finish("只有监护人能改白名单。")
    parts = event.get_plaintext().strip().split()
    sub = parts[1].lower() if len(parts) > 1 else "list"
    if sub == "list":
        items = await er._trial.all()
        lines = [
            "测试模式："
            f"{'开' if er.SETTINGS.trial_mode else '关'}（DXKUMA_TRIAL_MODE）。"
            f"白名单 {len(items)} 个。"
        ]
        lines.extend(items[:50])
        if not er.SETTINGS.trial_mode:
            lines.append("当前未启用；名单先保留。")
        lines.append(
            "用法：/trial [list|add group <群号>|add private <qq>|"
            "add <platform:scope:id>|remove ...]"
        )
        await trial_cmd.finish("\n".join(lines))
    target = _parse_trial_target(parts[2:])
    if sub not in {"add", "remove"} or target is None:
        await trial_cmd.finish(
            "用法：/trial add group <群号> | add private <qq> | "
            "add <platform:scope:id> | remove <同上>"
        )
    if sub == "add":
        await er._trial.add(target)
        await er._audit.write("trial_added", chat_id=target, by=inbound.sender_id)
        await trial_cmd.finish(f"已加入测试白名单：{target}")
    removed = await er._trial.remove(target)
    await er._audit.write("trial_removed", chat_id=target, by=inbound.sender_id)
    await trial_cmd.finish("已移除。" if removed else "本来就不在名单里。")
