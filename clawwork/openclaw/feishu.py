"""
飞书渠道

支持飞书事件订阅 + 消息卡片（原地 patch 更新状态）。

消息流：
  1. 飞书推送事件 → /channels/feishu/event
  2. 收到消息 → 发送"处理中"卡片 → 创建 Task
  3. 调用 OpenClaw → 更新 Task → patch 卡片为完成状态

飞书卡片状态变化：
  pending  → 🔄 处理中...
  done     → ✅ 已完成（含结果摘要）
  failed   → ❌ 失败
"""

import hashlib
import json
import logging
import time
from typing import Optional

import httpx

from clawwork.config import settings
from clawwork.redis_client import redis_client
from clawwork.tasks.service import create_task, update_task_status

logger = logging.getLogger(__name__)

_TOKEN_KEY = "clawwork:feishu_token"


async def get_access_token() -> str:
    """获取飞书 tenant_access_token（带 Redis 缓存）"""
    cached = redis_client.get(_TOKEN_KEY)
    if cached:
        return cached.decode() if isinstance(cached, bytes) else cached

    async with httpx.AsyncClient() as client:
        resp = await client.post(
            "https://open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal",
            json={"app_id": settings.feishu_app_id, "app_secret": settings.feishu_app_secret},
            timeout=10,
        )
        data = resp.json()

    if data.get("code") != 0:
        raise Exception(f"Feishu token error: {data.get('msg')}")

    token = data["tenant_access_token"]
    expire = data.get("expire", 7200)
    redis_client.set(_TOKEN_KEY, token, ex=expire - 300)
    return token


def verify_feishu_signature(
    timestamp: str, nonce: str, body: bytes, signature: str
) -> bool:
    """验证飞书事件签名（encrypt_key 模式）"""
    if not settings.feishu_encrypt_key:
        return True  # 未配置加密时跳过验证
    raw = settings.feishu_encrypt_key + timestamp + nonce + body.decode("utf-8")
    expected = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    return expected == signature


async def send_card(open_id: str, card_content: dict) -> str:
    """发送飞书消息卡片，返回 message_id（用于后续 patch）"""
    token = await get_access_token()
    async with httpx.AsyncClient() as client:
        resp = await client.post(
            "https://open.feishu.cn/open-apis/im/v1/messages",
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            params={"receive_id_type": "open_id"},
            json={
                "receive_id": open_id,
                "msg_type": "interactive",
                "content": json.dumps(card_content),
            },
            timeout=10,
        )
        data = resp.json()

    if data.get("code") != 0:
        logger.error(f"send_card failed: {data}")
        return ""

    return data.get("data", {}).get("message_id", "")


async def patch_card(message_id: str, card_content: dict):
    """原地更新飞书消息卡片"""
    if not message_id:
        return
    token = await get_access_token()
    async with httpx.AsyncClient() as client:
        resp = await client.patch(
            f"https://open.feishu.cn/open-apis/im/v1/messages/{message_id}",
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            json={"msg_type": "interactive", "content": json.dumps(card_content)},
            timeout=10,
        )
        data = resp.json()
    if data.get("code") != 0:
        logger.error(f"patch_card failed for {message_id}: {data}")


async def send_text_message(open_id: str, content: str):
    """发送飞书文本消息（降级用）"""
    token = await get_access_token()
    async with httpx.AsyncClient() as client:
        resp = await client.post(
            "https://open.feishu.cn/open-apis/im/v1/messages",
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            params={"receive_id_type": "open_id"},
            json={
                "receive_id": open_id,
                "msg_type": "text",
                "content": json.dumps({"text": content}),
            },
            timeout=10,
        )
        data = resp.json()
    if data.get("code") != 0:
        logger.error(f"send_text failed: {data}")


# ------------------------------------------------------------------
# Card builders
# ------------------------------------------------------------------

def _build_pending_card(title: str, task_id: str) -> dict:
    return {
        "schema": "2.0",
        "body": {
            "elements": [
                {
                    "tag": "div",
                    "text": {
                        "tag": "lark_md",
                        "content": f"**📋 {title}**\n\n状态：🔄 处理中...",
                    },
                },
                {
                    "tag": "div",
                    "text": {"tag": "plain_text", "content": f"任务 ID: {task_id}"},
                },
            ]
        },
        "header": {"title": {"tag": "plain_text", "content": "AI 任务处理中"}},
    }


def _build_done_card(title: str, result: str, task_id: str, elapsed_s: Optional[float] = None) -> dict:
    summary = result[:3000] + ("..." if len(result) > 3000 else "")
    elapsed_text = f"耗时：{int(elapsed_s)}秒" if elapsed_s else ""
    return {
        "schema": "2.0",
        "body": {
            "elements": [
                {
                    "tag": "div",
                    "text": {
                        "tag": "lark_md",
                        "content": f"**📋 {title}**\n\n状态：✅ 已完成  {elapsed_text}\n\n{summary}",
                    },
                },
                {
                    "tag": "div",
                    "text": {"tag": "plain_text", "content": f"任务 ID: {task_id}"},
                },
            ]
        },
        "header": {"title": {"tag": "plain_text", "content": "✅ 任务已完成"}},
    }


def _build_failed_card(title: str, reason: str, task_id: str) -> dict:
    return {
        "schema": "2.0",
        "body": {
            "elements": [
                {
                    "tag": "div",
                    "text": {
                        "tag": "lark_md",
                        "content": f"**📋 {title}**\n\n状态：❌ 失败\n\n原因：{reason[:100]}",
                    },
                },
                {
                    "tag": "div",
                    "text": {"tag": "plain_text", "content": f"任务 ID: {task_id}"},
                },
            ]
        },
        "header": {"title": {"tag": "plain_text", "content": "❌ 任务失败"}},
    }


# ------------------------------------------------------------------
# Event handler
# ------------------------------------------------------------------

_WORKSPACE_ID = "default"  # 单租户固定值；多租户时从请求上下文读取


def _get_user_id_by_open_id(open_id: str) -> Optional[str]:
    from clawwork.database import get_db
    from clawwork.models import UserBinding
    try:
        with get_db() as db:
            binding = db.query(UserBinding).filter_by(
                workspace_id=_WORKSPACE_ID, channel="feishu", channel_user_id=open_id
            ).first()
            return str(binding.user_id) if binding else None
    except Exception as e:
        logger.error(f"Failed to query feishu binding: {e}")
        return None


async def handle_feishu_event(event_body: dict):
    """
    处理飞书事件推送（im.message.receive_v1）。
    只处理用户发的文本消息。
    """
    header = event_body.get("header", {})
    event = event_body.get("event", {})

    event_type = header.get("event_type", "")
    if event_type != "im.message.receive_v1":
        return

    message = event.get("message", {})
    msg_type = message.get("message_type", "")
    if msg_type != "text":
        return

    sender = event.get("sender", {})
    open_id = sender.get("sender_id", {}).get("open_id", "")
    if not open_id:
        return

    try:
        content_str = message.get("content", "{}")
        content_obj = json.loads(content_str)
        text = content_obj.get("text", "").strip()
    except Exception:
        return

    if not text:
        return

    user_id = _get_user_id_by_open_id(open_id)
    if not user_id:
        # Auto-register feishu open_id as user_id (企业内部员工场景)
        # In production, map to your HR system user ID via feishu user API
        user_id = f"feishu_{open_id}"
        from clawwork.database import get_db
        from clawwork.models import UserBinding
        try:
            with get_db() as db:
                db.add(UserBinding(
                    workspace_id=_WORKSPACE_ID,
                    channel="feishu",
                    channel_user_id=open_id,
                    user_id=user_id,
                ))
                db.commit()
        except Exception:
            pass  # duplicate insert is fine

    # 1. Create task record
    task = create_task(user_id=user_id, message=text, channel="feishu")
    start_time = time.time()

    # 2. Send "processing" card
    pending_card = _build_pending_card(task.title or text, task.id)
    message_id = await send_card(open_id, pending_card)
    if message_id:
        update_task_status(task.id, "running", card_id=message_id)
    else:
        update_task_status(task.id, "running")

    # 3. Call OpenClaw
    try:
        from clawwork.openclaw.client import call_openclaw
        reply, has_tool_calls = await call_openclaw(user_id, text)
        elapsed = time.time() - start_time
        update_task_status(task.id, "done", result=reply)

        # 4a. Patch card → done
        if message_id:
            if has_tool_calls:
                done_card = _build_done_card(task.title or text, reply, task.id, elapsed)
                await patch_card(message_id, done_card)
            else:
                done_card = _build_done_card(task.title or text, "", task.id, elapsed)
                await patch_card(message_id, done_card)
                await send_text_message(open_id, reply)
        else:
            await send_text_message(open_id, reply)

    except Exception as e:
        logger.error(f"OpenClaw failed for user {user_id}: {e}")
        update_task_status(task.id, "failed", result=str(e))

        # 4b. Patch card → failed
        if message_id:
            failed_card = _build_failed_card(task.title or text, str(e), task.id)
            await patch_card(message_id, failed_card)
        else:
            await send_text_message(open_id, "抱歉，处理失败，请稍后重试。")
