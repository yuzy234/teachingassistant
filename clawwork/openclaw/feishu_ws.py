"""
飞书长连接模式事件处理

飞书选了「长连接」后，不需要公网 HTTP 回调地址，
由 ClawWork 主动连接飞书 WebSocket，事件通过该连接推过来。

启动方式：在 main.py lifespan 里调用 start_feishu_ws()
"""

import asyncio
import json
import logging
import time
from typing import Optional

import lark_oapi as lark
from lark_oapi.api.im.v1 import P2ImMessageReceiveV1

from clawwork.config import settings
from clawwork.tasks.service import create_task, update_task_status

logger = logging.getLogger(__name__)

_WORKSPACE_ID = "default"

# 主事件循环引用（在 start_feishu_ws 中设置）
_main_loop: Optional[asyncio.AbstractEventLoop] = None


# ------------------------------------------------------------------
# 消息事件处理（同步，lark-oapi 回调是同步的）
# ------------------------------------------------------------------

def _on_message_receive(data: P2ImMessageReceiveV1) -> None:
    """飞书消息接收回调（在 lark-oapi 的线程中执行）"""
    try:
        message = data.event.message
        sender = data.event.sender

        if message.message_type != "text":
            return

        open_id = sender.sender_id.open_id
        if not open_id:
            return

        try:
            content_obj = json.loads(message.content)
            text = content_obj.get("text", "").strip()
        except Exception:
            return

        if not text:
            return

        logger.info(f"Feishu WS message from {open_id}: {text[:50]}...")

        # 将协程提交到主事件循环（避免在已有 loop 的线程中调用 asyncio.run）
        if _main_loop and not _main_loop.is_closed():
            def _on_done(fut):
                exc = fut.exception()
                if exc:
                    logger.error(f"_handle_message raised: {exc}", exc_info=exc)
            future = asyncio.run_coroutine_threadsafe(_handle_message(open_id, text), _main_loop)
            future.add_done_callback(_on_done)
        else:
            logger.error(f"Main event loop not available (loop={_main_loop}), dropping message")

    except Exception as e:
        logger.error(f"Feishu WS message handler error: {e}", exc_info=True)


async def _handle_message(open_id: str, text: str):
    """异步消息处理主流程：Task 创建 → OpenClaw → 卡片更新"""
    logger.info(f"_handle_message started for {open_id}")
    from clawwork.database import get_db
    from clawwork.models import UserBinding
    from clawwork.channels.feishu import (
        send_card, patch_card, send_text_message,
        _build_pending_card, _build_done_card, _build_failed_card,
    )

    # 查找或自动注册用户
    user_id = _get_user_id(open_id)
    if not user_id:
        user_id = f"feishu_{open_id}"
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

    # 1. 创建任务
    task = create_task(user_id=user_id, message=text, channel="feishu")
    start_time = time.time()

    # 2. 发送"处理中"卡片
    pending_card = _build_pending_card(task.title or text, task.id)
    message_id = await send_card(open_id, pending_card)
    if message_id:
        update_task_status(task.id, "running", card_id=message_id)
    else:
        update_task_status(task.id, "running")

    # 3. 调用 OpenClaw
    try:
        from clawwork.openclaw.client import call_openclaw
        reply, has_tool_calls = await call_openclaw(user_id, text)
        elapsed = time.time() - start_time
        update_task_status(task.id, "done", result=reply)

        if message_id:
            if has_tool_calls:
                # 任务类：结果展示在卡片里
                done_card = _build_done_card(task.title or text, reply, task.id, elapsed)
                await patch_card(message_id, done_card)
            else:
                # 对话类：卡片只更新状态，内容通过文本消息发送（无字数限制）
                done_card = _build_done_card(task.title or text, "", task.id, elapsed)
                await patch_card(message_id, done_card)
                await send_text_message(open_id, reply)
        else:
            await send_text_message(open_id, reply)

    except Exception as e:
        logger.error(f"OpenClaw failed for user {user_id}: {e}")
        update_task_status(task.id, "failed", result=str(e))

        if message_id:
            failed_card = _build_failed_card(task.title or text, str(e), task.id)
            await patch_card(message_id, failed_card)
        else:
            await send_text_message(open_id, "抱歉，处理失败，请稍后重试。")


def _get_user_id(open_id: str) -> Optional[str]:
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


# ------------------------------------------------------------------
# 长连接启动（在后台线程运行）
# ------------------------------------------------------------------

def _run_ws_client():
    """在独立线程中运行飞书 WebSocket 长连接（阻塞）"""
    if not settings.feishu_app_id or not settings.feishu_app_secret:
        logger.warning("Feishu credentials not configured, skipping WS connection")
        return

    # lark_oapi.ws.client 在模块导入时捕获了当时的 event loop。
    # 如果模块在 uvicorn 启动后（即 uvloop 已运行时）被导入，
    # 其 module-level loop 变量会指向正在运行的 uvloop，
    # 导致 loop.run_until_complete() 在 executor 线程中抛出 RuntimeError。
    # 修复：用一个新的、独立的 event loop 替换 lark_oapi.ws.client.loop。
    import asyncio as _asyncio
    import lark_oapi.ws.client as _lark_ws_client
    _thread_loop = _asyncio.new_event_loop()
    _asyncio.set_event_loop(_thread_loop)
    _lark_ws_client.loop = _thread_loop

    handler = (
        lark.EventDispatcherHandler.builder("", "")
        .register_p2_im_message_receive_v1(_on_message_receive)
        .build()
    )

    cli = lark.ws.Client(
        settings.feishu_app_id,
        settings.feishu_app_secret,
        event_handler=handler,
        log_level=lark.LogLevel.INFO,
    )

    logger.info(f"Connecting to Feishu WebSocket (app_id={settings.feishu_app_id})...")
    cli.start()  # 阻塞，内部自动重连


async def start_feishu_ws():
    """在 asyncio 线程池中启动飞书长连接（非阻塞）"""
    global _main_loop
    _main_loop = asyncio.get_event_loop()
    _main_loop.run_in_executor(None, _run_ws_client)
    logger.info("Feishu WebSocket client started in background thread")
