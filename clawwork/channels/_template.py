"""Channel 模板 — 复制本文件改名为 <your_channel>.py，按注释填入即可。

新增 channel 的完整步骤：
  1. cp clawwork/channels/_template.py clawwork/channels/myim.py
  2. 实现下面的 register(app) 把入站接到 _on_user_message
  3. 实现 _send_to_user 把出站消息推回去
  4. .env 里 CHANNELS_ENABLED=...,myim
  5. 重启 ClawWork

调 Hermes 的部分（B v2 自管 history + summary 触发）已经在
clawwork.agent.hermes_backend.HermesBackend 里写好，无需重复。
你只需要把 channel 拿到的「用户文本 → 唯一 conv_key」喂给 backend.call(),
再把返回的 reply 推送回 channel。
"""
from __future__ import annotations

import logging
from typing import Optional

from fastapi import FastAPI, Request

from clawwork.agent.hermes_backend import HermesBackend
from clawwork.config import settings

logger = logging.getLogger(__name__)

# Backend 单例（线程安全；HermesBackend.call 是 async）
_backend = HermesBackend()


async def register(app: FastAPI) -> None:
    """生命周期入口。挂路由 / 起后台 task / 连 WebSocket。

    本模板示范一个 HTTP webhook 入站。WS 入站参考 channels/feishu_ws.py。
    """
    app.add_api_route(
        "/channels/myim/webhook",
        _myim_webhook,
        methods=["POST"],
        name="myim_webhook",
    )
    logger.info("myim channel registered (POST /channels/myim/webhook)")


async def shutdown() -> None:
    """可选；进程退出时清理（关 WS、停 task 等）。可省略。"""
    pass


# ─── 入站（接收用户消息）─────────────────────────────────────
async def _myim_webhook(request: Request):
    """Channel 平台回调入口。解析 payload → 唤起 _on_user_message。"""
    payload = await request.json()
    # TODO: 校验签名 / token
    # TODO: 抽取 user_id / chat_id / text 字段
    user_open_id = payload.get("from_user", "")
    chat_id = payload.get("chat_id") or ""  # group/dm 区分
    text = payload.get("text", "")
    if not user_open_id or not text:
        return {"ok": False, "error": "missing user/text"}

    # fire-and-forget；channel 回调要尽快返 200，agent 回复另发
    import asyncio
    asyncio.create_task(_on_user_message(user_open_id, chat_id, text))
    return {"ok": True}


async def _on_user_message(user_open_id: str, chat_id: str, text: str) -> None:
    # 1. 唯一 conv_key —— B v2 用这个 key 取/存 history
    conv_key = f"myim:group:{chat_id}:{user_open_id}" if chat_id else f"myim:dm:{user_open_id}"

    # 2. user_id —— 跨 channel 的统一业务用户 ID（可查 UserBinding 表）
    user_id = f"myim_{user_open_id}"

    # 3. 是否管理员 —— 决定走 admin Hermes 还是 contact Hermes
    is_admin = user_open_id in settings.admin_open_ids_set

    # 4. /new slash 直接清 ClawWork managed history 不走 Hermes
    stripped = text.strip()
    if stripped in ("/new", "/clear", "/reset"):
        if settings.use_managed_history:
            from clawwork.conversation_store import get_history_store
            n = get_history_store().clear(conv_key)
            await _send_to_user(user_open_id, chat_id, f"🆕 已开新会话（清 {n} 条历史）")
        return

    # 5. 调 Hermes（B v2 history + summary 全自动）
    try:
        # conv_key 通过 chat_id 传入；hermes_backend 内会拼成 conversation_key
        reply, _has_tools = await _backend.call(
            user_id=user_id,
            message=text,
            channel="myim",
            open_id=user_open_id,
            chat_id=chat_id or None,
            chat_type="group" if chat_id else "p2p",
            is_admin=is_admin,
        )
    except Exception as e:
        logger.error(f"backend.call failed for {conv_key}: {e}", exc_info=True)
        await _send_to_user(user_open_id, chat_id, f"⚠️ Agent 处理失败：{e}")
        return

    await _send_to_user(user_open_id, chat_id, reply)


# ─── 出站（把 agent 回复推给用户）───────────────────────────
async def _send_to_user(user_open_id: str, chat_id: Optional[str], text: str) -> None:
    """把 text 发回给 channel 用户。这里只是 stub —— 实际项目接 SDK / HTTP API。"""
    logger.info(f"[myim → {user_open_id}] {text[:200]}")
    # TODO: 实际项目里：
    #   - 拿 channel access_token
    #   - 调 channel 的 send_message API
    #   - 处理失败重试
