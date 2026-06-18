"""
飞书渠道

消息发送和事件处理。支持 DM 和群消息。
"""

import hashlib
import json
import logging
import time
from typing import Optional

import httpx

from clawwork.config import settings
from clawwork.intent_gate import classify_text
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


# ------------------------------------------------------------------
# DM 消息发送（receive_id_type=open_id）
# ------------------------------------------------------------------

async def send_card(open_id: str, card_content: dict) -> str:
    """发送飞书消息卡片（DM），返回 message_id"""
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


async def send_text_message(open_id: str, content: str):
    """发送飞书文本消息（DM）"""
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
# 群消息发送（receive_id_type=chat_id）
# ------------------------------------------------------------------

async def send_group_text_message(chat_id: str, content: str):
    """发送飞书文本消息到群"""
    token = await get_access_token()
    async with httpx.AsyncClient() as client:
        resp = await client.post(
            "https://open.feishu.cn/open-apis/im/v1/messages",
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            params={"receive_id_type": "chat_id"},
            json={
                "receive_id": chat_id,
                "msg_type": "text",
                "content": json.dumps({"text": content}),
            },
            timeout=10,
        )
        data = resp.json()
    if data.get("code") != 0:
        logger.error(f"send_group_text failed: {data}")


async def send_group_card(chat_id: str, card_content: dict) -> str:
    """发送飞书消息卡片到群，返回 message_id"""
    token = await get_access_token()
    async with httpx.AsyncClient() as client:
        resp = await client.post(
            "https://open.feishu.cn/open-apis/im/v1/messages",
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            params={"receive_id_type": "chat_id"},
            json={
                "receive_id": chat_id,
                "msg_type": "interactive",
                "content": json.dumps(card_content),
            },
            timeout=10,
        )
        data = resp.json()

    if data.get("code") != 0:
        logger.error(f"send_group_card failed: {data}")
        return ""

    return data.get("data", {}).get("message_id", "")


# ------------------------------------------------------------------
# 通用回复（根据 chat_type 自动路由）
# ------------------------------------------------------------------

async def reply_text(open_id: str, chat_id: Optional[str], chat_type: str, content: str):
    """根据 chat_type 自动选择 DM 或群消息"""
    if chat_type == "group" and chat_id:
        await send_group_text_message(chat_id, content)
    else:
        await send_text_message(open_id, content)


async def reply_card(open_id: str, chat_id: Optional[str], chat_type: str, card_content: dict) -> str:
    """根据 chat_type 自动选择 DM 或群消息卡片"""
    if chat_type == "group" and chat_id:
        return await send_group_card(chat_id, card_content)
    else:
        return await send_card(open_id, card_content)


# ------------------------------------------------------------------
# 卡片构建
# ------------------------------------------------------------------

def _build_done_card(title: str, result: str, task_id: str, elapsed_s: Optional[float] = None, taskboard_url: str = "") -> dict:
    summary = result[:3000] + ("..." if len(result) > 3000 else "")
    elapsed_text = f"耗时：{int(elapsed_s)}秒" if elapsed_s else ""
    content = f"**📋 {title}**\n\n状态：✅ 已完成  {elapsed_text}"
    if summary:
        content += f"\n\n{summary}"
    if taskboard_url:
        content += f"\n\n[📋 查看完整任务记录]({taskboard_url})"
    return {
        "schema": "2.0",
        "body": {
            "elements": [
                {
                    "tag": "div",
                    "text": {
                        "tag": "lark_md",
                        "content": content,
                    },
                },
            ]
        },
        "header": {"title": {"tag": "plain_text", "content": "✅ 任务已完成"}},
    }


def _build_pending_card(title: str, task_id: str) -> dict:
    return {
        "schema": "2.0",
        "body": {
            "elements": [
                {
                    "tag": "div",
                    "text": {
                        "tag": "lark_md",
                        "content": f"**📋 {title}**\n\n状态：🔄 处理中...\n\n任务 ID：`{task_id}`",
                    },
                },
            ]
        },
        "header": {"title": {"tag": "plain_text", "content": "AI 任务处理中"}},
    }


# ------------------------------------------------------------------
# Event handler (legacy HTTP callback — 保留用于 wecom 等场景)
# ------------------------------------------------------------------

_WORKSPACE_ID = "default"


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
            pass

    start_time = time.time()

    try:
        decision = classify_text(text)
        if decision.route == "task":
            from clawwork.auth import create_taskboard_token
            task = create_task(user_id=user_id, message=text, channel="feishu")
            pending_card_id = await send_card(open_id, _build_pending_card(task.title or text, task.id))

            from clawwork.agent import get_agent_backend
            backend = get_agent_backend()
            reply, _ = await backend.call(user_id, text, open_id=open_id, chat_type="p2p")
            elapsed = time.time() - start_time

            taskboard_url = ""
            if settings.public_base_url:
                token = create_taskboard_token(user_id, expire_minutes=1440)
                taskboard_url = f"{settings.public_base_url.rstrip('/')}/taskboard/?token={token}"
            message_id = await send_card(
                open_id,
                _build_done_card(task.title or text, reply, task.id, elapsed, taskboard_url=taskboard_url),
            )
            update_task_status(task.id, "done", result=reply, card_id=message_id or pending_card_id or None)
        else:
            from clawwork.agent import get_agent_backend
            backend = get_agent_backend()
            reply, _ = await backend.call(user_id, text, open_id=open_id, chat_type="p2p")
            await send_text_message(open_id, reply)

    except Exception as e:
        logger.error(f"Agent call failed for user {user_id}: {e}")
        await send_text_message(open_id, "抱歉，处理失败，请稍后重试。")


async def patch_card(message_id: str, card_content: dict) -> bool:
    """原地更新飞书卡片内容"""
    if not message_id:
        return False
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
        return False
    return True


def _build_running_card(title: str, task_id: str, elapsed_s: float) -> dict:
    """处理中卡片（带已用秒数）"""
    mins, secs = divmod(int(elapsed_s), 60)
    elapsed_text = f"{mins}分{secs}秒" if mins else f"{secs}秒"
    return {
        "schema": "2.0",
        "body": {
            "elements": [
                {
                    "tag": "div",
                    "text": {
                        "tag": "lark_md",
                        "content": f"**📋 {title}**\n\n状态：⏳ 处理中，已运行 {elapsed_text}...\n\n任务 ID：`{task_id}`",
                    },
                },
            ]
        },
        "header": {"title": {"tag": "plain_text", "content": "AI 任务处理中"}},
    }
