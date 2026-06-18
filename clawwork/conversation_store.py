"""ClawWork 自管 per-conversation history store。

替代 Hermes /v1/responses 的 conversation 自动 threading + truncation:auto，
解决 tool_call_id not found 类问题。配合 SummaryWorker 实现 "summary + tail"
模式，类似 Hermes 内置 compression 但在 ClawWork 这边可控。

主要 API：
    store = ConversationHistoryStore()
    seq_after = store.append(conv_key, [msg1, msg2, ...])      # 追加消息
    summary, tail_msgs = store.get_for_request(conv_key, tail=120)
    store.clear(conv_key)                                       # /new 时
    total = store.count(conv_key)
    n_for_summary = store.unsummarized_count(conv_key)          # summary 触发条件
    store.save_summary(conv_key, summary, covers_seq_max)
    store.record_summary_failure(conv_key, error, cooldown_seconds=60)

Message 形态（与 OpenAI Chat Completions 兼容）：
    {"role": "user", "content": "..."}
    {"role": "assistant", "content": "...", "tool_calls": [{"id": "x", ...}]}
    {"role": "tool", "tool_call_id": "x", "content": "...", "name": "..."}
"""
from __future__ import annotations

import json
import logging
import threading
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError

from clawwork.database import get_db
from clawwork.models import ConversationSummary, ManagedConversationHistory

logger = logging.getLogger(__name__)


class ConversationHistoryStore:
    """Per-conversation message store + smart truncate to assemble request payload."""

    def __init__(self):
        # 同一 conv 的 append 串行化，避免 seq_no race
        self._locks: dict[str, threading.Lock] = {}
        self._locks_master = threading.Lock()

    # ─── 内部锁 ────────────────────────────────────────────────────
    def _conv_lock(self, conv_key: str) -> threading.Lock:
        with self._locks_master:
            if conv_key not in self._locks:
                self._locks[conv_key] = threading.Lock()
            return self._locks[conv_key]

    # ─── 写 ────────────────────────────────────────────────────────
    def append(self, conv_key: str, messages: list[dict]) -> int:
        """追加 messages（按入参顺序），返回最后一条的 seq_no。"""
        if not messages:
            return self._max_seq_no(conv_key)

        with self._conv_lock(conv_key):
            with get_db() as db:
                # 拿当前 max seq_no
                row = db.execute(
                    select(func.max(ManagedConversationHistory.seq_no)).where(
                        ManagedConversationHistory.conversation_key == conv_key
                    )
                ).scalar()
                next_seq = (row or 0) + 1

                for m in messages:
                    db.add(ManagedConversationHistory(
                        conversation_key=conv_key,
                        seq_no=next_seq,
                        role=m.get("role", "user"),
                        content=_serialize_content(m.get("content")),
                        tool_calls=json.dumps(m["tool_calls"], ensure_ascii=False)
                                   if m.get("tool_calls") else None,
                        tool_call_id=m.get("tool_call_id"),
                        tool_name=m.get("name") or m.get("tool_name"),
                    ))
                    next_seq += 1

                try:
                    db.commit()
                except IntegrityError as e:
                    db.rollback()
                    logger.error(f"append({conv_key}) integrity error: {e}")
                    raise
                return next_seq - 1

    # ─── 读：构造请求用的 history ─────────────────────────────────
    def get_for_request(self, conv_key: str, tail: int = 120,
                        render_for_hermes: bool = True) -> tuple[str | None, list[dict]]:
        """取最近 tail 条 + smart truncate 配对完整。

        render_for_hermes=True 时把 tool_calls / role=tool 消息扁平化成
        {role: user|assistant, content: str}，好过 Hermes /v1/responses 的
        conversation_history 校验（只接受 role+content 字符串）。
        """
        with get_db() as db:
            # 全量按 seq 拿（再切 tail），少量数据 OK；tail+少量 tool_call 修复
            rows = db.execute(
                select(ManagedConversationHistory)
                .where(ManagedConversationHistory.conversation_key == conv_key)
                .order_by(ManagedConversationHistory.seq_no.asc())
            ).scalars().all()
            all_msgs = [_row_to_message(r) for r in rows]

        if not all_msgs:
            return None, []

        # 不再把 conversation_summary 注入请求，也不再用 summary 覆盖范围裁掉旧消息。
        # 请求上下文只看真实最近 tail 条，避免过期任务摘要长期污染当前 Agent。
        if len(all_msgs) <= tail:
            tail_msgs = all_msgs
        else:
            tail_msgs = all_msgs[-tail:]

        # smart truncate：找合法起点，避免 tool_call_id not found
        cleaned = _smart_truncate(tail_msgs)

        # 去掉 _seq_no 内部字段
        for m in cleaned:
            m.pop("_seq_no", None)
        if render_for_hermes:
            cleaned = _render_for_hermes(cleaned)
        return None, cleaned

    # ─── 计数 ─────────────────────────────────────────────────────
    def count(self, conv_key: str) -> int:
        with get_db() as db:
            row = db.execute(
                select(func.count()).select_from(ManagedConversationHistory).where(
                    ManagedConversationHistory.conversation_key == conv_key
                )
            ).scalar()
            return int(row or 0)

    def unsummarized_count(self, conv_key: str) -> int:
        """返回"超出当前 summary 覆盖范围"的消息数（含 tail）。"""
        with get_db() as db:
            sum_row = db.execute(
                select(ConversationSummary).where(
                    ConversationSummary.conversation_key == conv_key
                )
            ).scalar_one_or_none()
            covers = sum_row.covers_seq_max if sum_row else 0
            row = db.execute(
                select(func.count()).select_from(ManagedConversationHistory).where(
                    ManagedConversationHistory.conversation_key == conv_key,
                    ManagedConversationHistory.seq_no > covers,
                )
            ).scalar()
            return int(row or 0)

    def _max_seq_no(self, conv_key: str) -> int:
        with get_db() as db:
            row = db.execute(
                select(func.max(ManagedConversationHistory.seq_no)).where(
                    ManagedConversationHistory.conversation_key == conv_key
                )
            ).scalar()
            return int(row or 0)

    # ─── /new 清理 ───────────────────────────────────────────────
    def clear(self, conv_key: str) -> int:
        """清掉 conversation 全部 history + summary，返回删的 history 行数。"""
        with self._conv_lock(conv_key):
            with get_db() as db:
                deleted = db.query(ManagedConversationHistory).filter_by(
                    conversation_key=conv_key
                ).delete()
                db.query(ConversationSummary).filter_by(
                    conversation_key=conv_key
                ).delete()
                db.commit()
                return deleted

    # ─── summary 持久化 ─────────────────────────────────────────
    def get_summary_state(self, conv_key: str) -> ConversationSummary | None:
        with get_db() as db:
            return db.execute(
                select(ConversationSummary).where(
                    ConversationSummary.conversation_key == conv_key
                )
            ).scalar_one_or_none()

    def save_summary(self, conv_key: str, summary: str, covers_seq_max: int) -> None:
        with get_db() as db:
            existing = db.execute(
                select(ConversationSummary).where(
                    ConversationSummary.conversation_key == conv_key
                )
            ).scalar_one_or_none()
            if existing:
                existing.summary = summary
                existing.covers_seq_max = covers_seq_max
                existing.attempts = 0
                existing.last_failure = None
                existing.cooldown_until = None
                existing.generated_at = datetime.now()
            else:
                db.add(ConversationSummary(
                    conversation_key=conv_key,
                    summary=summary,
                    covers_seq_max=covers_seq_max,
                    attempts=0,
                ))
            db.commit()

    def record_summary_failure(self, conv_key: str, error: str,
                               cooldown_seconds: int = 60) -> None:
        with get_db() as db:
            existing = db.execute(
                select(ConversationSummary).where(
                    ConversationSummary.conversation_key == conv_key
                )
            ).scalar_one_or_none()
            cooldown_until = datetime.now() + timedelta(seconds=cooldown_seconds)
            if existing:
                existing.attempts += 1
                existing.last_failure = error[:2000]
                existing.cooldown_until = cooldown_until
                existing.generated_at = datetime.now()
            else:
                db.add(ConversationSummary(
                    conversation_key=conv_key,
                    summary="",
                    covers_seq_max=0,
                    attempts=1,
                    last_failure=error[:2000],
                    cooldown_until=cooldown_until,
                ))
            db.commit()

    def get_messages_in_range(self, conv_key: str, seq_lo: int, seq_hi: int) -> list[dict]:
        """取 [seq_lo, seq_hi]（含两端）范围的 messages（给 summary 生成用）。"""
        with get_db() as db:
            rows = db.execute(
                select(ManagedConversationHistory)
                .where(
                    ManagedConversationHistory.conversation_key == conv_key,
                    ManagedConversationHistory.seq_no >= seq_lo,
                    ManagedConversationHistory.seq_no <= seq_hi,
                )
                .order_by(ManagedConversationHistory.seq_no.asc())
            ).scalars().all()
            msgs = [_row_to_message(r) for r in rows]
            for m in msgs:
                m.pop("_seq_no", None)
            return msgs


# ────────────────────────────────────────────────────────────────
# 内部 helper
# ────────────────────────────────────────────────────────────────

def _row_to_message(r: ManagedConversationHistory) -> dict:
    """DB row → OpenAI Chat 格式 message。带内部 _seq_no 字段供截断算法用。"""
    m: dict[str, Any] = {"role": r.role, "_seq_no": r.seq_no}
    if r.content is not None:
        m["content"] = r.content
    if r.tool_calls:
        try:
            m["tool_calls"] = json.loads(r.tool_calls)
        except (json.JSONDecodeError, ValueError):
            m["tool_calls"] = []
    if r.tool_call_id:
        m["tool_call_id"] = r.tool_call_id
    if r.tool_name:
        m["name"] = r.tool_name
    return m


def _serialize_content(content: Any) -> str | None:
    """content 可能是字符串 / dict（multi-modal）/ None。统一存字符串。"""
    if content is None:
        return None
    if isinstance(content, str):
        return content
    return json.dumps(content, ensure_ascii=False)


def _smart_truncate(messages: list[dict]) -> list[dict]:
    """从 head 找合法起点：第一个 user 或 没带 tool_calls 的 assistant。

    保证返回的序列里所有 role=tool 都能找到对应的 assistant.tool_calls[x].id，
    避免 LLM API 报 tool_call_id not found。
    """
    if not messages:
        return []
    for i, m in enumerate(messages):
        if m["role"] == "user":
            return messages[i:]
        if m["role"] == "assistant" and not m.get("tool_calls"):
            return messages[i:]
    # 全是 tool 或带 tool_calls 的 assistant —— 极端兜底，返回空，Agent 从零开始
    return []


def _render_for_hermes(messages: list[dict]) -> list[dict]:
    """直接透传 rich messages（含 tool_calls / tool_call_id / role=tool / name）。

    Hermes api_server.py 已打 Haitang patch（accept-rich-history.patch），
    /v1/responses 的 conversation_history 会保留 tool_calls/tool_call_id/name。
    我们只剥掉内部 _seq_no 字段，其余原样透传，模型看到的是真原生
    OpenAI-Chat 结构，不会"模仿" `[调用工具 X]` 之类的扁平化语法当作输出。
    """
    out: list[dict] = []
    for m in messages:
        clean = {k: v for k, v in m.items() if k != "_seq_no" and v is not None}
        # role=assistant tool_calls-only 也允许 content="" 占位，避免 LLM 误解
        if "content" not in clean:
            clean["content"] = ""
        out.append(clean)
    return out


# 单例（进程内共享）
_default_store: ConversationHistoryStore | None = None


def get_history_store() -> ConversationHistoryStore:
    global _default_store
    if _default_store is None:
        _default_store = ConversationHistoryStore()
    return _default_store
