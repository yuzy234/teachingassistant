"""
OpenClaw Agent 后端

从 openclaw/client.py 重构而来。
通过 InstanceManager 管理 per-user 实例，调用 /v1/responses API。
"""
import json
import logging
from pathlib import Path
import re
from typing import Optional, Tuple

import httpx

from clawwork.agent.base import AgentBackend, parse_responses_output
from clawwork.recent_turns import save_turn, get_recent_context
from clawwork.instance_manager import get_instance_manager
from clawwork.models import UserInstance
from clawwork.database import get_db

logger = logging.getLogger(__name__)

_DEBUG_CAPTURE_PATH = Path("/tmp/clawwork_openclaw_responses.jsonl")


class OpenClawBackend(AgentBackend):
    """OpenClaw /v1/responses 后端"""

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
        on_progress=None,
        history_tail: Optional[int] = None,
    ) -> Tuple[str, bool]:
        mgr = get_instance_manager()
        instance = await mgr.get_instance(user_id, channel=channel)

        if not instance or not instance.base_url:
            raise Exception(f"Cannot get OpenClaw instance for user {user_id}")

        headers = {}
        if instance.token:
            headers["Authorization"] = f"Bearer {instance.token}"
        if agent:
            headers["X-OpenClaw-Agent"] = agent

        # Inject recent conversation turns so agent remembers cross-session context
        recent_context = get_recent_context(instance.user_id)
        instructions = None
        if recent_context:
            instructions = (
                "以下是你和这位用户最近的对话记录（跨会话保留），用于帮助你记住上下文：\n\n"
                f"{recent_context}\n\n"
                "请基于这些上下文继续对话，不要重复问已经聊过的问题。"
            )

        payload = {
            "model": "default",
            "input": message,
            "stream": False,
            "user": user_id,
        }
        if instructions:
            payload["instructions"] = instructions

        async def _do_request(inst, pl):
            async with httpx.AsyncClient(timeout=300) as client:
                r = await client.post(
                    f"{inst.base_url}/v1/responses",
                    json=pl,
                    headers=headers,
                )
                r.raise_for_status()
                return r.json()

        try:
            data = await _do_request(instance, payload)
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.RemoteProtocolError) as e:
            logger.warning(f"OpenClaw connection failed for user {user_id}: {e}, attempting recovery")

            mgr._cache.pop(instance.user_id, None)

            with get_db() as db:
                inst_row = db.query(UserInstance).filter_by(user_id=str(instance.user_id)).first()
                if inst_row and inst_row.status == "running":
                    inst_row.status = "created"
                    db.commit()

            instance = await mgr.get_instance(user_id, channel=channel)
            if not instance or not instance.base_url:
                raise Exception(f"Cannot recover OpenClaw instance for user {user_id}")

            if instance.token:
                headers["Authorization"] = f"Bearer {instance.token}"
            else:
                headers.pop("Authorization", None)

            data = await _do_request(instance, payload)

        # Debug capture for financial report related messages
        if any(keyword in message for keyword in ("财务报表", "三大主表", "OCR", "ocr")):
            try:
                with _DEBUG_CAPTURE_PATH.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps({
                        "user_id": user_id,
                        "message": message,
                        "base_url": instance.base_url,
                        "response": data,
                    }, ensure_ascii=False) + "\n")
            except Exception:
                logger.exception("failed to capture raw /v1/responses payload")

        reply_text, has_tool_calls = parse_responses_output(data)

        is_error_reply = bool(re.match(r'^[45]\d{2}\s', reply_text)) and "rejected" in reply_text.lower()

        if not is_error_reply:
            save_turn(instance.user_id, message, reply_text)

        return reply_text, has_tool_calls
