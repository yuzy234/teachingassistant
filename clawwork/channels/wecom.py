"""
企业微信 - 微信客服渠道

消息流（两步式）：
  1. 企微推送事件回调 → /channels/wecom/callback
  2. 收到回调后，调用 sync_msg 拉取具体消息
  3. 处理消息 → 创建 Task → 调用 OpenClaw → 更新 Task → 发送回复
"""

import asyncio
import logging
import re
import time
from typing import Optional

import httpx

from clawwork.config import settings
from clawwork.redis_client import redis_client
from clawwork.tasks.service import create_task, update_task_status

logger = logging.getLogger(__name__)

# access_token 缓存
_access_token_cache = {"token": "", "expires_at": 0}

# 已处理消息 ID 去重
_processed_msgids: set[str] = set()
_DEDUP_MAX_SIZE = 5000

_CURSOR_KEY_PREFIX = "clawwork:wecom_cursor:"


def _strip_markdown(text: str) -> str:
    text = re.sub(r'```[\s\S]*?```', '', text)
    text = re.sub(r'`([^`]+)`', r'\1', text)
    text = re.sub(r'\*\*([^*]+)\*\*', r'\1', text)
    text = re.sub(r'\*([^*]+)\*', r'\1', text)
    text = re.sub(r'^#+\s+', '', text, flags=re.MULTILINE)
    text = re.sub(r'^\s*[-*]\s+', '• ', text, flags=re.MULTILINE)
    return text.strip()


async def get_access_token() -> str:
    """获取企微 API access_token（带缓存）"""
    now = time.time()
    if _access_token_cache["token"] and _access_token_cache["expires_at"] > now + 300:
        return _access_token_cache["token"]

    async with httpx.AsyncClient() as client:
        resp = await client.get(
            "https://qyapi.weixin.qq.com/cgi-bin/gettoken",
            params={"corpid": settings.wecom_corp_id, "corpsecret": settings.wecom_secret},
            timeout=10,
        )
        data = resp.json()

    if data.get("errcode", 0) != 0:
        raise Exception(f"WeChat API error: {data.get('errmsg')}")

    _access_token_cache["token"] = data["access_token"]
    _access_token_cache["expires_at"] = now + data.get("expires_in", 7200)
    return _access_token_cache["token"]


async def sync_messages(open_kfid: str, callback_token: str) -> list[dict]:
    """拉取客服消息（cursor 持久化到 Redis）"""
    token = await get_access_token()
    url = f"https://qyapi.weixin.qq.com/cgi-bin/kf/sync_msg?access_token={token}"

    cursor_key = f"{_CURSOR_KEY_PREFIX}{open_kfid}"
    cursor = redis_client.get(cursor_key) or ""
    if isinstance(cursor, bytes):
        cursor = cursor.decode()

    payload = {"open_kfid": open_kfid, "token": callback_token, "limit": 100}
    if cursor:
        payload["cursor"] = cursor

    all_messages = []
    async with httpx.AsyncClient() as client:
        while True:
            resp = await client.post(url, json=payload, timeout=15)
            data = resp.json()
            if data.get("errcode", 0) != 0:
                logger.error(f"sync_msg failed: {data}")
                break
            all_messages.extend(data.get("msg_list", []))
            next_cursor = data.get("next_cursor", "")
            if next_cursor:
                redis_client.set(cursor_key, next_cursor)
                payload["cursor"] = next_cursor
            if not data.get("has_more", 0):
                break

    return all_messages


async def send_text_message(open_kfid: str, external_userid: str, content: str) -> dict:
    token = await get_access_token()
    url = f"https://qyapi.weixin.qq.com/cgi-bin/kf/send_msg?access_token={token}"
    payload = {
        "touser": external_userid,
        "open_kfid": open_kfid,
        "msgtype": "text",
        "text": {"content": content},
    }
    async with httpx.AsyncClient() as client:
        resp = await client.post(url, json=payload, timeout=10)
        data = resp.json()
    if data.get("errcode", 0) != 0:
        logger.error(f"send_msg failed: {data}")
    return data


async def send_welcome_on_event(code: str, content: str) -> dict:
    token = await get_access_token()
    url = f"https://qyapi.weixin.qq.com/cgi-bin/kf/send_msg_on_event?access_token={token}"
    payload = {"code": code, "msgtype": "text", "text": {"content": content}}
    async with httpx.AsyncClient() as client:
        resp = await client.post(url, json=payload, timeout=10)
        data = resp.json()
    if data.get("errcode", 0) != 0:
        logger.error(f"send_msg_on_event failed: {data}")
    return data


_WORKSPACE_ID = "default"  # 单租户固定值；多租户时从请求上下文读取


def _get_user_id_by_external(external_userid: str) -> Optional[str]:
    """查找 WeChat external_userid 对应的业务 user_id"""
    from clawwork.database import get_db
    from clawwork.models import UserBinding
    try:
        with get_db() as db:
            binding = db.query(UserBinding).filter_by(
                workspace_id=_WORKSPACE_ID, channel="wecom", channel_user_id=external_userid
            ).first()
            return str(binding.user_id) if binding else None
    except Exception as e:
        logger.error(f"Failed to query wecom binding: {e}")
        return None


def _create_binding(external_userid: str, user_id: str) -> bool:
    """创建绑定关系"""
    from clawwork.database import get_db
    from clawwork.models import UserBinding
    try:
        with get_db() as db:
            binding = db.query(UserBinding).filter_by(
                workspace_id=_WORKSPACE_ID, channel="wecom", channel_user_id=external_userid
            ).first()
            if binding:
                binding.user_id = user_id
            else:
                db.add(UserBinding(
                    workspace_id=_WORKSPACE_ID,
                    channel="wecom",
                    channel_user_id=external_userid,
                    user_id=user_id,
                ))
            db.commit()
        logger.info(f"WeChat KF bound: {external_userid} -> user_id={user_id}")
        return True
    except Exception as e:
        logger.error(f"Failed to create binding: {e}")
        return False


def _extract_phone(text: str) -> Optional[str]:
    cleaned = re.sub(r"[\s\-+]", "", text)
    m = re.fullmatch(r"1[3-9]\d{9}", cleaned)
    return m.group(0) if m else None


async def handle_kf_event(open_kfid: str, callback_token: str):
    """
    处理客服事件回调：
    1. 拉取消息
    2. 过滤出用户发的文本消息
    3. 未绑定用户 → 手机号绑定流程（通过外部回调 on_bind_request）
    4. 已绑定用户 → 创建 Task → 调用 OpenClaw → 更新 Task → 发送回复
    """
    messages = await sync_messages(open_kfid, callback_token)
    logger.info(f"sync_messages returned {len(messages)} messages for {open_kfid}")

    for msg in messages:
        msgid = msg.get("msgid", "")
        if msgid:
            if msgid in _processed_msgids:
                continue
            _processed_msgids.add(msgid)
            if len(_processed_msgids) > _DEDUP_MAX_SIZE:
                _processed_msgids.clear()

        origin = msg.get("origin", 0)
        msgtype = msg.get("msgtype", "")
        external_userid = msg.get("external_userid", "")

        if msgtype == "event":
            event = msg.get("event", {})
            if event.get("event_type") == "enter_session":
                welcome_code = event.get("welcome_code", "")
                if welcome_code:
                    user_id = _get_user_id_by_external(external_userid)
                    if user_id:
                        welcome = "Hi！打声招呼我们就开始吧~ 比如你可以问我「你能做什么」。"
                    else:
                        welcome = (
                            "您好！请发送您的手机号完成账号绑定，绑定后即可使用 AI 助手服务。"
                        )
                    await send_welcome_on_event(welcome_code, welcome)
            continue

        if origin != 3 or msgtype != "text":
            continue

        content = msg.get("text", {}).get("content", "").strip()
        if not content:
            continue

        logger.info(f"KF msg [{msgid}] from {external_userid}: {content[:50]}...")

        user_id = _get_user_id_by_external(external_userid)

        if not user_id:
            # Phone number binding flow
            phone = _extract_phone(content)
            if phone:
                # Delegate user lookup to a configurable hook; default: not found
                resolved_user_id = await _resolve_user_by_phone(phone)
                if resolved_user_id:
                    _create_binding(external_userid, resolved_user_id)
                    user_id = resolved_user_id
                    await send_text_message(open_kfid, external_userid,
                                            "绑定成功！您现在可以直接发消息使用 AI 助手了~")
                else:
                    await send_text_message(open_kfid, external_userid,
                                            "未找到该手机号对应的账号，请确认手机号是否正确。")
                    continue
            else:
                await send_text_message(open_kfid, external_userid,
                                        "请发送您的手机号以完成账号绑定，绑定后即可使用 AI 助手服务。")
                continue

        # 已绑定：创建 Task → 调用 Agent → 更新 Task → 发送回复
        task = create_task(user_id=user_id, message=content, channel="wecom")

        try:
            update_task_status(task.id, "running")
            from clawwork.agent import get_agent_backend
            backend = get_agent_backend()
            reply, _ = await backend.call(user_id, content)
            update_task_status(task.id, "done", result=reply)
        except Exception as e:
            logger.error(f"Agent call failed for user {user_id}: {e}")
            update_task_status(task.id, "failed", result=str(e))
            reply = "抱歉，系统暂时无法处理您的消息，请稍后再试。"

        if reply and reply.strip() not in ("NO_REPLY", "No response from OpenClaw"):
            await send_text_message(open_kfid, external_userid, _strip_markdown(reply))


async def _resolve_user_by_phone(phone: str) -> Optional[str]:
    """
    Resolve a user_id from phone number.
    Override this in your deployment by monkeypatching or subclassing.
    Default: returns None (phone lookup not configured).
    """
    return None
