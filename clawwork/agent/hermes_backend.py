"""
Hermes Agent 后端

调用 Hermes Gateway HTTP API（:8642），使用 /v1/responses stream=true SSE 流式。

B v2 模式（USE_MANAGED_HISTORY=true）：
  ClawWork 自管 per-conversation history + LLM summary，不依赖 Hermes
  conversation 参数。每次请求：
    summary, tail = store.get_for_request(conv_key, tail=120)
    payload.conversation_history = [system_summary?] + flatten(tail)
  SSE 结束后把新增 user/assistant/tool 消息 append 到 store，
  并 schedule_summary() 异步触发摘要生成（不阻塞主流程）。

B v1 回退（USE_MANAGED_HISTORY=false）：
  旧路径——payload.conversation + truncation:"auto"，Hermes 管 session。
"""
import asyncio
import base64
import mimetypes
import hashlib
import json
import logging
import os
import re
import time
from datetime import datetime, timezone
from typing import Any, Callable, Coroutine, Optional, Tuple


class SSEIdleTimeout(Exception):
    """SSE 流在 idle_timeout 秒内没有任何新事件，视为 Agent 卡死。"""
    pass

import httpx

from clawwork.agent.base import AgentBackend
from clawwork.config import settings
from clawwork.conversation_store import get_history_store
from clawwork.summary_worker import schedule_summary

logger = logging.getLogger(__name__)

# on_progress callback 类型：async def callback(event_type: str, data: dict) -> None
ProgressCallback = Optional[Callable[[str, dict], Coroutine[Any, Any, None]]]

_MONITOR_URL = os.environ.get("MONITOR_EVENTS_URL", "http://127.0.0.1:9300/api/events")
_REDACTION_TABLE = os.environ.get("BYHT_INVEST_REDACTION_TABLE", "byht_invest_api_sensitive_fields")
_REDACTION_CACHE_TTL = int(os.environ.get("LLM_REDACTION_CACHE_TTL", "60"))
_REDACTION_BLOCK = os.environ.get("LLM_REDACTION_BLOCK", "1") not in {"0", "false", "False", "no"}
_redaction_cache: tuple[float, list[str]] | None = None

_DEFAULT_SENSITIVE_FIELDS = [
    "total_valuation",
    "financing_valuation",
    "sum_financing_amount_rmb",
    "sum_financing_amount",
    "partner_names",
    "partner_name",
    "partner_uids",
    "partner_uid",
    "majordomo_names",
    "majordomo_name",
    "majordomo_uids",
    "majordomo_uid",
    "fund_invest_amount",
    "invest_amount",
    "investment_amount",
    "new_hold_proportion",
    "new_proportion",
    "hold_proportion",
    "holding_proportion",
    "shareholding_ratio",
]


_SUMMARY_PREAMBLE = (
    "以下是此对话之前的历史摘要（由辅助模型生成，用于让你快速获取上下文）。"
    "不要在回复里重复摘要内容，只把它作为背景理解，继续回答用户最新的消息。\n\n"
)


# Tool result 持久化时的截断阈值。tool result 留 history 只是让 LLM 知道
# 之前调用过、结果大概长啥样，不需要完整数据。超过此长度按"前段保留 + 截断标记"压缩。
_TOOL_RESULT_TRUNCATE_THRESHOLD = 4000   # 字符
_TOOL_RESULT_KEEP_HEAD = 2000            # 保留前 N 字符
_MAX_INLINE_IMAGE_BYTES = int(os.environ.get("HERMES_INLINE_IMAGE_MAX_BYTES", str(8 * 1024 * 1024)))


def _detect_image_mime(path: str) -> str:
    guessed = mimetypes.guess_type(path)[0]
    if guessed and guessed.startswith("image/"):
        return guessed
    try:
        with open(path, "rb") as f:
            head = f.read(16)
    except Exception:
        return "image/jpeg"
    if head.startswith(bytes.fromhex("89504e470d0a1a0a")):
        return "image/png"
    if head.startswith(bytes.fromhex("ffd8ff")):
        return "image/jpeg"
    if head.startswith(b"GIF87a") or head.startswith(b"GIF89a"):
        return "image/gif"
    if head.startswith(b"RIFF") and head[8:12] == b"WEBP":
        return "image/webp"
    return "image/jpeg"


def _image_path_to_data_url(path: str) -> tuple[str | None, str | None]:
    """Return (data_url, error) for a local image path."""
    try:
        p = os.path.abspath(path)
        if not os.path.isfile(p):
            return None, "not_found"
        size = os.path.getsize(p)
        if size > _MAX_INLINE_IMAGE_BYTES:
            return None, f"too_large:{size}"
        mime = _detect_image_mime(p)
        with open(p, "rb") as f:
            encoded = base64.b64encode(f.read()).decode("ascii")
        return f"data:{mime};base64,{encoded}", None
    except Exception as exc:
        return None, str(exc)[:200]


def _build_response_input(full_input: str, image_paths: Optional[list[str]]) -> tuple[Any, list[str]]:
    """Build OpenAI Responses input. Attach images as data URLs when possible."""
    if not image_paths:
        return full_input, []
    content: list[dict[str, Any]] = [{"type": "input_text", "text": full_input}]
    skipped: list[str] = []
    for path in image_paths:
        data_url, err = _image_path_to_data_url(path)
        if data_url:
            content.append({"type": "input_image", "image_url": data_url})
        else:
            skipped.append(f"{path} ({err})")
    if len(content) == 1:
        return full_input, skipped
    return [{"role": "user", "content": content}], skipped


def _maybe_truncate_tool_output(content: str) -> str:
    """tool result 太长时截断，保留前段 + 标记。"""
    if not content or not isinstance(content, str):
        return content
    n = len(content)
    if n <= _TOOL_RESULT_TRUNCATE_THRESHOLD:
        return content
    return (
        content[:_TOOL_RESULT_KEEP_HEAD]
        + f"\n\n…[已截断 {n - _TOOL_RESULT_KEEP_HEAD} 字符，"
        f"仅保留前 {_TOOL_RESULT_KEEP_HEAD} 字符供 LLM 知道此次调用结果，"
        f"如需完整数据请重新查询。]"
    )


async def _emit_monitor(event_type: str, instance: str, **fields) -> None:
    """Fire-and-forget 向 Monitor 推送一条事件。失败不影响主流程。"""
    payload = {
        "event_type": event_type,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "instance": instance,
        "platform": "feishu",
        **fields,
    }
    try:
        async with httpx.AsyncClient(timeout=2.0) as client:
            await client.post(_MONITOR_URL, json=payload)
    except Exception as e:
        logger.debug(f"monitor emit failed: {e}")


def _load_sensitive_fields() -> list[str]:
    """Read enabled BYHT redaction fields from MySQL, falling back safely."""
    global _redaction_cache

    now = time.monotonic()
    if _redaction_cache and now - _redaction_cache[0] < _REDACTION_CACHE_TTL:
        return _redaction_cache[1]

    fields = _DEFAULT_SENSITIVE_FIELDS
    try:
        import pymysql
        import pymysql.cursors

        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", _REDACTION_TABLE):
            raise RuntimeError(f"invalid redaction table name: {_REDACTION_TABLE}")
        password = os.environ.get("MYSQL_PASSWORD", "")
        if not password:
            raise RuntimeError("MYSQL_PASSWORD is not set")

        conn = pymysql.connect(
            host=os.environ.get("MYSQL_HOST", "127.0.0.1"),
            port=int(os.environ.get("MYSQL_PORT", "3306")),
            user=os.environ.get("MYSQL_USER", "root"),
            password=password,
            database=os.environ.get("MYSQL_DB", "haitang"),
            charset="utf8mb4",
            cursorclass=pymysql.cursors.DictCursor,
        )
        try:
            with conn.cursor() as cur:
                cur.execute(f"SELECT DISTINCT api_field FROM {_REDACTION_TABLE} WHERE enabled=1")
                loaded = [str(row["api_field"]) for row in cur.fetchall() if row.get("api_field")]
            if loaded:
                fields = loaded
        finally:
            conn.close()
    except Exception as exc:
        logger.debug("redaction field load fallback: %s", exc)

    _redaction_cache = (now, fields)
    return fields


def _field_pattern(field: str) -> re.Pattern:
    escaped = re.escape(field)
    return re.compile(
        rf"(?P<prefix>[\"']?{escaped}[\"']?\s*[:=]\s*)"
        rf"(?P<value>(?![\"']?\*\*\*[\"']?)(?:\"[^\"]*\"|'[^']*'|\[[^\]]*\]|\{{[^}}]*\}}|[^,\s}}\]]+))",
        re.IGNORECASE,
    )


def _masked_pattern(field: str) -> re.Pattern:
    escaped = re.escape(field)
    return re.compile(rf"[\"']?{escaped}[\"']?\s*[:=]\s*[\"']?\*\*\*[\"']?", re.IGNORECASE)


def _scan_redaction(text: str, fields: list[str]) -> tuple[list[dict], int, str]:
    leaks: list[dict] = []
    masked_count = 0
    redacted = text
    for field in fields:
        masked_count += len(_masked_pattern(field).findall(text))
        pattern = _field_pattern(field)
        for match in pattern.finditer(text):
            leaks.append({"field": field, "offset": match.start()})
        redacted = pattern.sub(lambda m: f"{m.group('prefix')}***", redacted)
    return leaks, masked_count, redacted


async def _audit_llm_redaction(instance: str, user_id: str, session_id: str, payload: dict) -> dict:
    fields = _load_sensitive_fields()
    input_text = str(payload.get("input", ""))
    instructions = str(payload.get("instructions", ""))
    checked_text = f"{instructions}\n{input_text}"
    leaks, masked_count, redacted_text = _scan_redaction(checked_text, fields)
    redacted_payload = dict(payload)
    redacted_payload["input"] = redacted_text[-4000:]
    redacted_payload["instructions"] = "[redacted audit context]"
    payload_sha256 = hashlib.sha256(
        json.dumps(redacted_payload, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")
    ).hexdigest()
    leak_fields = sorted({item["field"] for item in leaks})
    event_type = "llm:redaction_blocked" if leaks else "llm:redaction_check"
    status = "blocked" if leaks else "passed"
    sample = redacted_text[:1000]

    await _emit_monitor(
        event_type,
        instance,
        user_id=user_id,
        session_id=session_id,
        status=status,
        policy_version=f"{_REDACTION_TABLE}@enabled",
        checked_fields=fields,
        masked_count=masked_count,
        leak_count=len(leaks),
        leak_fields=leak_fields,
        payload_sha256=payload_sha256,
        sample_redacted=sample,
    )
    return {
        "status": status,
        "leak_count": len(leaks),
        "leak_fields": leak_fields,
        "masked_count": masked_count,
        "payload_sha256": payload_sha256,
    }


class HermesBackend(AgentBackend):
    """Hermes Agent 后端（SSE 流式，Hermes 管理 session）"""

    async def call(
        self,
        user_id: str,
        message: str,
        agent: Optional[str] = None,
        channel: Optional[str] = None,
        *,
        open_id: Optional[str] = None,
        chat_id: Optional[str] = None,
        chat_type: Optional[str] = None,
        image_paths: Optional[list[str]] = None,
        is_admin: bool = False,
        on_progress: ProgressCallback = None,
        conv_key: Optional[str] = None,
        include_history: bool = True,
        history_tail: Optional[int] = None,
    ) -> Tuple[str, bool]:
        if not settings.hermes_gateway_url and not settings.hermes_contact_gateway_url:
            raise Exception(
                "Hermes backend is selected but HERMES_GATEWAY_URL is not configured"
            )

        reply_text, has_tool_calls = await self._call_gateway_stream(
            user_id, message, agent,
            channel=channel,
            open_id=open_id,
            chat_id=chat_id,
            chat_type=chat_type,
            image_paths=image_paths,
            is_admin=is_admin,
            on_progress=on_progress,
            conv_key=conv_key,
            include_history=include_history,
            history_tail=history_tail,
        )
        return reply_text, has_tool_calls

    async def _call_gateway_stream(
        self,
        user_id: str,
        message: str,
        agent: Optional[str] = None,
        *,
        channel: Optional[str] = None,
        open_id: Optional[str] = None,
        chat_id: Optional[str] = None,
        chat_type: Optional[str] = None,
        image_paths: Optional[list[str]] = None,
        is_admin: bool = False,
        on_progress: ProgressCallback = None,
        conv_key: Optional[str] = None,
        include_history: bool = True,
        history_tail: Optional[int] = None,
    ) -> Tuple[str, bool]:
        """Hermes Gateway /v1/responses SSE 流式调用"""
        # 根据 is_admin 路由到不同的 Hermes 实例
        if is_admin or not settings.hermes_contact_gateway_url:
            gateway_url = settings.hermes_gateway_url
            gateway_token = settings.hermes_gateway_token
        else:
            gateway_url = settings.hermes_contact_gateway_url
            gateway_token = settings.hermes_contact_gateway_token

        url = f"{gateway_url.rstrip('/')}/v1/responses"
        headers = {"Content-Type": "application/json"}
        if gateway_token:
            headers["Authorization"] = f"Bearer {gateway_token}"

        # 构造稳定的 conversation 名称（channel 作为命名空间前缀，避免
        # 同一 open_id 在不同 channel 碰撞）。channel 层可以传 conv_key 覆盖，
        # 比如 dingtalk 群聊想用群共享 key（不带 sender_id 后缀）。
        effective_open_id = open_id or user_id.removeprefix(f"{channel or 'feishu'}_")
        if conv_key:
            conversation = conv_key
        else:
            ns = channel or "feishu"
            if chat_id:
                conversation = f"{ns}:group:{chat_id}:{effective_open_id}"
            else:
                conversation = f"{ns}:dm:{effective_open_id}"

        # 构造 input：图片前缀 + 用户文字
        input_parts = []
        if image_paths:
            for path in image_paths:
                input_parts.append(f"[The user sent an image, saved at: {path}]")
        input_parts.append(message)
        full_input = "\n".join(input_parts)

        # 构造 instructions
        ctx_lines = [
            f"sender_open_id: {effective_open_id}",
            f"is_admin: {'true' if is_admin else 'false'}",
            f"chat_type: {chat_type or 'p2p'}",
        ]
        if chat_id:
            ctx_lines.append(f"chat_id: {chat_id}")
        instructions = "[Context] " + ", ".join(ctx_lines)

        # ── B v2 managed history：ClawWork 自管 tail + summary ────────────
        use_managed = settings.use_managed_history
        store = get_history_store() if use_managed else None
        conversation_history: list[dict] = []
        if use_managed and include_history and store is not None:
            tail = history_tail if history_tail is not None else settings.managed_history_tail
            summary_text, tail_msgs = store.get_for_request(
                conversation, tail=tail, render_for_hermes=True
            )
            if summary_text:
                conversation_history.append({
                    "role": "system",
                    "content": _SUMMARY_PREAMBLE + summary_text,
                })
            conversation_history.extend(tail_msgs)

        response_input, skipped_images = _build_response_input(full_input, image_paths)
        if skipped_images:
            logger.warning(
                "Hermes image attach skipped %d path(s): %s",
                len(skipped_images),
                skipped_images[:5],
            )

        payload: dict[str, Any] = {
            "input": response_input,
            "user": user_id,
            "instructions": instructions,
            "stream": True,
        }
        if use_managed:
            payload["conversation_history"] = conversation_history
            # 不传 conversation / truncation：history 完全由 ClawWork 负责
        else:
            payload["conversation"] = conversation
            payload["truncation"] = "auto"
        if agent:
            payload["agent"] = agent

        logger.info(
            f"Hermes SSE call: user={user_id}, conv={conversation}, "
            f"images={len(image_paths or [])}, "
            f"managed_history={'on' if use_managed else 'off'}, "
            f"history_len={len(conversation_history)}"
            + (f", history_tail={history_tail}" if history_tail is not None else "")
        )

        instance = "admin" if is_admin else "contact"
        audit = await _audit_llm_redaction(instance, user_id, conversation, payload)
        if audit["leak_count"] and _REDACTION_BLOCK:
            fields = ", ".join(audit["leak_fields"]) or "unknown"
            logger.warning("Blocked Hermes call due to unredacted fields: %s", fields)
            return "检测到未脱敏敏感字段，已阻断本次 LLM 调用。请先修复脱敏规则后重试。", False

        # agent:start
        asyncio.create_task(_emit_monitor(
            "agent:start", instance,
            user_id=user_id, session_id=conversation, message=message,
        ))

        reply_parts: list[str] = []
        has_tool_calls = False
        final_text = ""
        iteration = 0

        # SSE 期间累积本轮新增的 messages（给 store.append）
        # 顺序：本轮 user → assistant(tool_calls?) → tool result → ...
        # → 最终 assistant content
        captured_msgs: list[dict] = []
        # function_call pending：call_id → {name, arguments}（等 output 出现配对）
        pending_calls: dict[str, dict] = {}

        async with httpx.AsyncClient(timeout=600) as client:
            async with client.stream("POST", url, json=payload, headers=headers) as resp:
                resp.raise_for_status()

                event_type = ""
                data_lines = []

                # SSE idle 超时：如果连续 N 秒没有任何新 line，视为 Agent 卡死，主动放弃
                idle_timeout = settings.hermes_sse_idle_seconds
                last_data_at = time.monotonic()
                line_iter = resp.aiter_lines().__aiter__()
                while True:
                    try:
                        wait_timeout = max(1.0, idle_timeout - (time.monotonic() - last_data_at))
                        raw_line = await asyncio.wait_for(line_iter.__anext__(), timeout=wait_timeout)
                    except StopAsyncIteration:
                        break
                    except asyncio.TimeoutError:
                        logger.error(
                            f"Hermes SSE data timeout after {idle_timeout}s for user={user_id} "
                            f"conv={conversation}; aborting stream"
                        )
                        raise SSEIdleTimeout(
                            f"{idle_timeout}s 内 Hermes 无有效输出"
                        )

                    if raw_line.startswith("event:"):
                        event_type = raw_line[6:].strip()
                    elif raw_line.startswith("data:"):
                        last_data_at = time.monotonic()
                        data_lines.append(raw_line[5:].strip())
                    elif raw_line == "":
                        # 空行 = 事件结束
                        if not data_lines:
                            event_type = ""
                            continue

                        data_str = "\n".join(data_lines)
                        try:
                            data = json.loads(data_str)
                        except (json.JSONDecodeError, ValueError):
                            event_type = ""
                            data_lines = []
                            continue

                        evt = data.get("type", event_type)

                        if evt == "response.output_text.delta":
                            delta = data.get("delta", "")
                            if delta:
                                reply_parts.append(delta)

                        elif evt == "response.output_item.added":
                            item = data.get("item", {})
                            if item.get("type") == "function_call":
                                has_tool_calls = True
                                tool_name = item.get("name", "")
                                iteration += 1
                                # agent:step
                                asyncio.create_task(_emit_monitor(
                                    "agent:step", instance,
                                    user_id=user_id, session_id=conversation,
                                    iteration=iteration,
                                    tool_names=[tool_name],
                                    tools=[{"name": tool_name, "call_id": item.get("call_id", "")}],
                                ))
                                if on_progress:
                                    try:
                                        await on_progress("tool.started", {
                                            "tool": tool_name,
                                            "call_id": item.get("call_id", ""),
                                        })
                                    except Exception as e:
                                        logger.debug(f"on_progress callback error: {e}")

                        elif evt == "response.output_item.done":
                            item = data.get("item", {})
                            itype = item.get("type")
                            if itype == "function_call":
                                call_id = item.get("call_id") or item.get("id") or ""
                                name = item.get("name", "")
                                args = item.get("arguments", "")
                                pending_calls[call_id] = {"name": name, "arguments": args}
                                # 记录为 assistant tool_call（一条一条，不做聚合）
                                captured_msgs.append({
                                    "role": "assistant",
                                    "content": "",
                                    "tool_calls": [{
                                        "id": call_id,
                                        "type": "function",
                                        "function": {"name": name, "arguments": args},
                                    }],
                                })
                                if on_progress:
                                    try:
                                        await on_progress("tool.completed", {
                                            "tool": name,
                                            "call_id": call_id,
                                        })
                                    except Exception as e:
                                        logger.debug(f"on_progress callback error: {e}")
                            elif itype == "function_call_output":
                                call_id = item.get("call_id") or ""
                                output = item.get("output") or ""
                                name = pending_calls.get(call_id, {}).get("name", "")
                                content_str = (output if isinstance(output, str)
                                               else json.dumps(output, ensure_ascii=False))
                                # 写 history 前先截断，避免大 tool result 撑爆 conversation
                                truncated = _maybe_truncate_tool_output(content_str)
                                if truncated is not content_str:
                                    logger.info(
                                        f"tool result truncated for history: "
                                        f"{name} {len(content_str)} -> {len(truncated)} chars"
                                    )
                                captured_msgs.append({
                                    "role": "tool",
                                    "tool_call_id": call_id,
                                    "name": name,
                                    "content": truncated,
                                })
                            elif itype == "message":
                                text_parts = []
                                for c in item.get("content", []) or []:
                                    if c.get("type") == "output_text":
                                        text_parts.append(c.get("text", ""))
                                text = "".join(text_parts)
                                if text:
                                    captured_msgs.append({
                                        "role": "assistant",
                                        "content": text,
                                    })

                        elif evt == "response.completed":
                            # 从 completed 事件中提取最终文本（兜底）
                            response_obj = data.get("response", {})
                            output = response_obj.get("output", [])
                            for item in output:
                                if item.get("type") == "message":
                                    for c in item.get("content", []):
                                        if c.get("type") == "output_text":
                                            final_text = c.get("text", "")

                        # 重置
                        event_type = ""
                        data_lines = []

        # 优先用流式 delta 拼接的结果，兜底用 completed 里的
        result = "".join(reply_parts) or final_text or "我暂时无法回答这个问题。"

        # ── B v2：把本轮 user + 捕获的 assistant/tool/assistant 写回 store ──
        if use_managed and store is not None:
            try:
                new_msgs: list[dict] = [{"role": "user", "content": full_input}]
                # 若 SSE 没补获到任何 assistant message（极端）但有最终文本，
                # 手动补一条，避免下次 history 缺失
                has_final_assistant = any(
                    m["role"] == "assistant" and m.get("content") and not m.get("tool_calls")
                    for m in captured_msgs
                )
                new_msgs.extend(captured_msgs)
                if not has_final_assistant and result and result != "我暂时无法回答这个问题。":
                    new_msgs.append({"role": "assistant", "content": result})
                store.append(conversation, new_msgs)
            except Exception as e:
                logger.error(f"managed_history append failed for {conversation}: {e}",
                             exc_info=True)
            # fire-and-forget summary 生成
            try:
                schedule_summary(conversation)
            except Exception as e:
                logger.debug(f"schedule_summary failed (non-fatal): {e}")

        return result, has_tool_calls
