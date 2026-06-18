"""Conversation summary 异步生成 worker。

触发逻辑（在每次 store.append 后被调度）：
  total = store.count(conv_key)
  expected_covers = total - tail        # summary 应该覆盖的最大 seq
  current_covers  = saved_summary.covers_seq_max or 0
  if expected_covers - current_covers < SUMMARY_REGEN_MIN_NEW: return（阈值未到）
  if cooldown_until > now: return（失败冷却中）

  msgs = store.get_messages_in_range(conv_key, 1, expected_covers)
  summary_text = await _call_aux_llm(msgs)   # 失败 → record_failure（含 cooldown）
  store.save_summary(conv_key, summary_text, covers_seq_max=expected_covers)

不重新压缩 summary（避免 summary-of-summary 漂移）：每次都从 1..expected_covers
所有原文重新生成。代价：随 covers 增长每次喂给 aux 的内容更多；优势：不漂移、
失败可重试不丢之前的覆盖范围（save_summary 在成功时整体替换）。
"""
from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime
from typing import Any

import httpx

from clawwork.config import settings
from clawwork.conversation_store import ConversationHistoryStore, get_history_store

logger = logging.getLogger(__name__)


_SUMMARY_PROMPT_TEMPLATE = """你是一个对话摘要助手，正在为另一个助手准备上下文交接。
你的输出会被插入到对话开头作为 [历史摘要]，让接手的助手能理解之前发生了什么，但不必重读全部原文。

不要回应对话中的任何问题或请求，只输出结构化摘要。
不要添加前言、问候或前缀。

摘要要 CONCRETE：包含具体值、文件路径、命令输出、错误消息、决策、用户表达的偏好/限制。
避免"做了一些更改"这种模糊描述。

按以下结构组织（用中文，每节简洁，整体目标 ~{budget} tokens）：

## 目标
[用户当前在做什么]

## 用户的关键偏好/约束/已沟通的事实
[用户提到的偏好、习惯、不能做的事、特定数据]

## 已完成动作
[编号列表，每项格式：N. 动作 目标 — 结果 [tool: 名]
例：1. SQL 查询 companies 表 — 找到测试科技 ID=2 [tool: mysql_query]]

## 当前状态 / 进行中
[未完成的任务、最近一次动作的状态]

## 已解决的问题
[之前的问题已经回答了]

## 未解决的问题
[还没回答的问题]

## 关键上下文
[特定值、错误、配置、必须保留的具体数据]

以下是要总结的对话原文：

{transcript}

请输出摘要正文，不要前言。"""


def _format_transcript(messages: list[dict]) -> str:
    """messages → 文本 transcript 给 aux LLM 看。"""
    lines = []
    for m in messages:
        role = m.get("role", "?")
        if role == "user":
            content = m.get("content", "")
            lines.append(f"[USER] {_truncate(content, 800)}")
        elif role == "assistant":
            content = m.get("content") or ""
            tcs = m.get("tool_calls") or []
            if content:
                lines.append(f"[ASSISTANT] {_truncate(content, 800)}")
            for tc in tcs:
                fn = tc.get("function") or tc
                name = fn.get("name", "?")
                args = fn.get("arguments", "")
                if isinstance(args, dict):
                    args = json.dumps(args, ensure_ascii=False)
                lines.append(f"[ASSISTANT→{name}] {_truncate(str(args), 400)}")
        elif role == "tool":
            content = m.get("content") or ""
            name = m.get("name", "?")
            lines.append(f"[TOOL:{name}] {_truncate(content, 400)}")
        elif role == "system":
            content = m.get("content") or ""
            lines.append(f"[SYSTEM] {_truncate(content, 400)}")
    return "\n".join(lines)


def _truncate(s: str, max_chars: int) -> str:
    if not s:
        return ""
    return s if len(s) <= max_chars else s[:max_chars] + f"…[+{len(s) - max_chars}]"


async def _call_aux_llm(transcript: str, budget_tokens: int = 2500) -> str:
    """调 aux LLM（kimi）做摘要，返回 summary 文本。失败抛异常（caller 记 cooldown）。"""
    if not settings.summary_llm_api_key:
        raise RuntimeError("SUMMARY_LLM_API_KEY 未配置")

    prompt = _SUMMARY_PROMPT_TEMPLATE.format(
        budget=budget_tokens,
        transcript=transcript,
    )
    body = {
        "model": settings.summary_llm_model,
        "messages": [{"role": "user", "content": prompt}],
        "temperature": 1,  # kimi-k2.5 only accepts temperature=1
        "max_tokens": budget_tokens + 500,
    }
    # 关掉 reasoning 模型（如 deepseek-v4-flash）的 thinking 阶段，避免 reasoning
    # 把 max_tokens 吃光、content 为空导致摘要失败
    _model_lower = (settings.summary_llm_model or "").lower()
    if "deepseek" in _model_lower or "reasoner" in _model_lower:
        body["thinking"] = {"type": "disabled"}
    headers = {
        "Authorization": f"Bearer {settings.summary_llm_api_key}",
        "Content-Type": "application/json",
    }
    url = settings.summary_llm_base_url.rstrip("/") + "/chat/completions"

    async with httpx.AsyncClient(timeout=180.0) as client:
        resp = await client.post(url, json=body, headers=headers)
    if resp.status_code >= 400:
        raise RuntimeError(f"aux LLM HTTP {resp.status_code}: {resp.text[:300]}")
    data = resp.json()
    try:
        return data["choices"][0]["message"]["content"].strip()
    except (KeyError, IndexError, TypeError) as e:
        raise RuntimeError(f"aux LLM unexpected response shape: {e}; body={str(data)[:300]}")


async def evaluate_and_generate(conv_key: str,
                                 store: ConversationHistoryStore | None = None,
                                 tail: int | None = None) -> str | None:
    """评估是否需要生成 summary，需要则生成并保存。

    返回：'generated' / 'skipped:reason' / None（错误）
    在 hermes_backend 收完 stream 后由 asyncio.create_task 调度，不阻塞主流程。
    """
    store = store or get_history_store()
    tail = tail if tail is not None else settings.managed_history_tail

    total = store.count(conv_key)
    expected_covers = total - tail
    if expected_covers <= 0:
        return "skipped:total<=tail"

    state = store.get_summary_state(conv_key)
    current_covers = state.covers_seq_max if state else 0

    new_to_compress = expected_covers - current_covers
    if new_to_compress < settings.summary_regen_min_new:
        return f"skipped:only_{new_to_compress}_new<{settings.summary_regen_min_new}"

    # 失败冷却
    if state and state.cooldown_until and state.cooldown_until > datetime.now():
        return f"skipped:cooldown_until_{state.cooldown_until}"

    logger.info(
        f"summary_worker: regenerating for {conv_key} "
        f"(total={total}, expected_covers={expected_covers}, "
        f"current_covers={current_covers}, new={new_to_compress})"
    )

    try:
        msgs = store.get_messages_in_range(conv_key, 1, expected_covers)
        if not msgs:
            return "skipped:no_msgs"
        transcript = _format_transcript(msgs)
        summary_text = await _call_aux_llm(transcript)
        if not summary_text:
            raise RuntimeError("aux LLM returned empty summary")
        store.save_summary(conv_key, summary_text, covers_seq_max=expected_covers)
        logger.info(
            f"summary_worker: saved summary for {conv_key} "
            f"({len(summary_text)} chars, covers seq<={expected_covers})"
        )
        return "generated"
    except Exception as e:
        logger.error(f"summary_worker: generate failed for {conv_key}: {e}")
        try:
            store.record_summary_failure(conv_key, f"{type(e).__name__}: {e}", cooldown_seconds=60)
        except Exception as e2:
            logger.error(f"summary_worker: record_summary_failure also failed: {e2}")
        return None


def schedule_summary(conv_key: str) -> None:
    """背景调度：fire-and-forget 调度 evaluate_and_generate。

    在 hermes_backend stream 结束后调用。如果不在 event loop 上下文中，
    silently 跳过（应该不会，因为 hermes_backend 本身就是 async）。
    """
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        logger.debug(f"schedule_summary: no running loop, skip {conv_key}")
        return

    async def _run():
        try:
            await evaluate_and_generate(conv_key)
        except Exception as e:
            logger.error(f"schedule_summary background task failed: {e}", exc_info=True)

    loop.create_task(_run())
