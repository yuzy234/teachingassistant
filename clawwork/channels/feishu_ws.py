"""
飞书长连接模式事件处理（ClawWork 纯通道层）

ClawWork 接管飞书 WS，职责：
  1. 群消息支持（@bot 才处理）
  2. @mention 解析（@_user_N 替换为 @姓名(open_id)）
  3. 管理员图片累积（多张图片 → 等触发关键词 → 合并转发 Hermes-Admin）
  4. 对接人文件累积（message_id + 文件名 buffer → 拼入消息透传 Hermes-Contact）
  5. 权限控制（非管理员禁止 SQL 写操作）
  6. 回复路由（DM vs 群）
  7. /internal/send 接口（供 Hermes 实例主动发飞书消息）

不做任何业务判断（不调 LLM、不判断"发完了"、不主动转发文件）。
Hermes-Admin(:8642) 和 Hermes-Contact(:8644) 通过 A2A 互相通讯。
"""

import asyncio
import json
import logging
import os
import re
import time
from dataclasses import dataclass, field
from typing import Optional

import httpx
import lark_oapi as lark
from lark_oapi.api.im.v1 import P2ImMessageReceiveV1

from clawwork.config import settings

logger = logging.getLogger(__name__)

# 主事件循环引用（在 start_feishu_ws 中设置）
_main_loop: Optional[asyncio.AbstractEventLoop] = None


# ------------------------------------------------------------------
# Buffer
# ------------------------------------------------------------------

@dataclass
class ImageBuffer:
    """管理员专用：图片本地路径缓冲区（用于 OCR）"""
    paths: list[str] = field(default_factory=list)
    last_image_time: float = 0.0


@dataclass
class FileBuffer:
    """非管理员专用：飞书 message_id + 文件名缓冲区"""
    message_ids: list[str] = field(default_factory=list)
    file_names: list[str] = field(default_factory=list)
    last_time: float = 0.0


@dataclass
class AdminFileBuffer:
    """管理员专用：本地文件路径缓冲区（用于 skill 处理 Excel/PDF 等）"""
    paths: list[str] = field(default_factory=list)
    file_names: list[str] = field(default_factory=list)
    last_time: float = 0.0


# key = open_id（DM）或 chat_id:open_id（群）
_image_buffers: dict[str, ImageBuffer] = {}
_file_buffers: dict[str, FileBuffer] = {}
_admin_file_buffers: dict[str, AdminFileBuffer] = {}

# 过期清理阈值（10 分钟无新文件则自动清空）
_BUFFER_EXPIRE_SECONDS = 600


def _buffer_key(open_id: str, chat_id: Optional[str] = None) -> str:
    if chat_id:
        return f"{chat_id}:{open_id}"
    return open_id


def _get_or_create_buffer(key: str) -> ImageBuffer:
    now = time.time()
    buf = _image_buffers.get(key)
    if buf and (now - buf.last_image_time > _BUFFER_EXPIRE_SECONDS):
        buf.paths.clear()
    if not buf:
        buf = ImageBuffer()
        _image_buffers[key] = buf
    return buf


def _flush_buffer(key: str) -> list[str]:
    """取出并清空图片 buffer，返回路径列表（管理员 OCR 用）"""
    buf = _image_buffers.pop(key, None)
    if buf:
        return buf.paths
    return []


def _get_or_create_file_buffer(key: str) -> FileBuffer:
    now = time.time()
    buf = _file_buffers.get(key)
    if buf and (now - buf.last_time > _BUFFER_EXPIRE_SECONDS):
        buf.message_ids.clear()
        buf.file_names.clear()
    if not buf:
        buf = FileBuffer()
        _file_buffers[key] = buf
    return buf


def _get_or_create_admin_file_buffer(key: str) -> AdminFileBuffer:
    now = time.time()
    buf = _admin_file_buffers.get(key)
    if buf and (now - buf.last_time > _BUFFER_EXPIRE_SECONDS):
        buf.paths.clear()
        buf.file_names.clear()
    if not buf:
        buf = AdminFileBuffer()
        _admin_file_buffers[key] = buf
    return buf


def _flush_admin_file_buffer(key: str) -> tuple[list[str], list[str]]:
    """取出并清空管理员文件 buffer，返回 (paths, file_names)"""
    buf = _admin_file_buffers.pop(key, None)
    if buf:
        return buf.paths, buf.file_names
    return [], []


# ------------------------------------------------------------------
# /internal/send 接口（供 Hermes 实例主动发飞书消息）
# ------------------------------------------------------------------

async def handle_internal_send(request_data: dict) -> dict:
    """处理 /internal/send 请求，由 ClawWork FastAPI app 调用"""
    from clawwork.channels.feishu import reply_text, get_access_token

    action = request_data.get("action", "")
    channel = request_data.get("channel", "")

    if channel in {"wecom", "wecom_app"}:
        open_id = request_data.get("open_id", "")
        if not open_id:
            return {"error": "open_id required for wecom_app"}
        try:
            if action == "send_text":
                from clawwork.channels.wecom_app import safe_send_app_text_message

                ok = await safe_send_app_text_message(open_id, request_data.get("text", ""))
                return {"ok": ok} if ok else {"error": "wecom_app send_text failed"}
            if action == "send_file":
                from clawwork.channels.wecom_app import safe_send_app_file_message

                file_path = request_data.get("file_path", "")
                if not file_path:
                    return {"error": "file_path required"}
                ok = await safe_send_app_file_message(open_id, file_path)
                return {"ok": ok} if ok else {"error": "wecom_app send_file failed"}
            if action == "send_image":
                from clawwork.channels.wecom_app import safe_send_app_image_message

                image_path = request_data.get("image_path", "")
                if not image_path:
                    return {"error": "image_path required"}
                ok = await safe_send_app_image_message(open_id, image_path)
                return {"ok": ok} if ok else {"error": "wecom_app send_image failed"}
        except Exception as e:
            logger.error(f"internal/send wecom_app {action} error: {e}", exc_info=True)
            return {"error": str(e)}

    if channel == "wecom_external_group" and action == "wecom_external_group_result":
        msgid = str(request_data.get("msgid") or "").strip()
        sender = str(request_data.get("sender") or "").strip()
        limit = int(request_data.get("limit") or 100)
        if not msgid:
            return {"error": "msgid required"}
        if not sender:
            return {"error": "sender required"}
        try:
            from clawwork.channels.wecom_group import (
                get_external_group_message_send_result,
                get_external_group_message_task,
            )

            task = await get_external_group_message_task(msgid, limit=limit)
            send_result = await get_external_group_message_send_result(msgid, sender, limit=limit)
            return {
                "ok": True,
                "channel": "wecom_external_group",
                "msgid": msgid,
                "sender": sender,
                "task": task,
                "send_result": send_result,
            }
        except Exception as e:
            logger.error(f"internal/send wecom_external_group_result error: {e}", exc_info=True)
            return {"error": str(e)}

    if action == "send_text":
        open_id = request_data.get("open_id", "")
        text = request_data.get("text", "")
        chat_id = request_data.get("chat_id")
        chat_type = request_data.get("chat_type", "p2p")
        if not text:
            return {"error": "text required"}
        if chat_type == "group":
            if not chat_id:
                return {"error": "chat_id required for group text message"}
        elif not open_id:
            return {"error": "open_id required for p2p text message"}

        token = await get_access_token()
        receive_id = chat_id if chat_type == "group" else open_id
        receive_id_type = "chat_id" if chat_type == "group" else "open_id"
        async with httpx.AsyncClient(timeout=30) as client:
            resp = await client.post(
                "https://open.feishu.cn/open-apis/im/v1/messages",
                headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                params={"receive_id_type": receive_id_type},
                json={
                    "receive_id": receive_id,
                    "msg_type": "text",
                    "content": json.dumps({"text": text}),
                },
            )
        data = resp.json()
        if data.get("code") != 0:
            logger.error(f"internal/send send_text failed: {data}")
            return {"error": f"send failed: {data}"}
        logger.info(f"internal/send: sent text to {receive_id}")
        return {"ok": True}

    elif action == "forward_message":
        message_ids = request_data.get("message_ids", [])
        target_open_id = request_data.get("target_open_id", "")
        if not message_ids or not target_open_id:
            return {"error": "message_ids and target_open_id required"}
        token = await get_access_token()
        forwarded = 0
        async with httpx.AsyncClient(timeout=30) as client:
            for msg_id in message_ids:
                try:
                    resp = await client.post(
                        f"https://open.feishu.cn/open-apis/im/v1/messages/{msg_id}/forward",
                        headers={"Authorization": f"Bearer {token}",
                                 "Content-Type": "application/json"},
                        params={"receive_id_type": "open_id"},
                        json={"receive_id": target_open_id},
                    )
                    data = resp.json()
                    if data.get("code") == 0:
                        forwarded += 1
                        logger.info(f"internal/send: forwarded {msg_id} to {target_open_id}")
                    else:
                        logger.warning(f"internal/send: forward {msg_id} failed: {data}")
                except Exception as e:
                    logger.error(f"internal/send: forward error: {e}")
        return {"ok": True, "forwarded": forwarded}

    elif action == "send_file":
        # 上传本地文件到飞书 → 发送给指定 open_id
        open_id = request_data.get("open_id", "")
        file_path = request_data.get("file_path", "")
        chat_id = request_data.get("chat_id")
        chat_type = request_data.get("chat_type", "p2p")
        if not open_id or not file_path:
            return {"error": "open_id and file_path required"}
        if not os.path.isfile(file_path):
            return {"error": f"file not found: {file_path}"}

        token = await get_access_token()
        file_name = os.path.basename(file_path)
        # 飞书 file_type: doc / xls / ppt / pdf / mp4 / opus / stream
        ext = os.path.splitext(file_name)[1].lower()
        type_map = {
            ".xls": "xls", ".xlsx": "xls",
            ".doc": "doc", ".docx": "doc",
            ".ppt": "ppt", ".pptx": "ppt",
            ".pdf": "pdf",
            ".mp4": "mp4",
        }
        feishu_file_type = type_map.get(ext, "stream")

        try:
            # 1. 上传文件
            async with httpx.AsyncClient(timeout=120) as client:
                with open(file_path, "rb") as f:
                    upload_resp = await client.post(
                        "https://open.feishu.cn/open-apis/im/v1/files",
                        headers={"Authorization": f"Bearer {token}"},
                        data={"file_type": feishu_file_type, "file_name": file_name},
                        files={"file": (file_name, f)},
                    )
                upload_data = upload_resp.json()
                if upload_data.get("code") != 0:
                    logger.error(f"internal/send send_file upload failed: {upload_data}")
                    return {"error": f"upload failed: {upload_data}"}
                file_key = upload_data["data"]["file_key"]

                # 2. 发送 file 消息
                receive_id = chat_id if chat_type == "group" and chat_id else open_id
                receive_id_type = "chat_id" if chat_type == "group" and chat_id else "open_id"
                msg_resp = await client.post(
                    "https://open.feishu.cn/open-apis/im/v1/messages",
                    headers={"Authorization": f"Bearer {token}",
                             "Content-Type": "application/json"},
                    params={"receive_id_type": receive_id_type},
                    json={
                        "receive_id": receive_id,
                        "msg_type": "file",
                        "content": json.dumps({"file_key": file_key}),
                    },
                )
                msg_data = msg_resp.json()
                if msg_data.get("code") != 0:
                    logger.error(f"internal/send send_file msg failed: {msg_data}")
                    return {"error": f"send failed: {msg_data}"}
                logger.info(f"internal/send: sent file {file_name} to {open_id}")
                return {"ok": True, "file_key": file_key}
        except Exception as e:
            logger.error(f"internal/send send_file error: {e}", exc_info=True)
            return {"error": str(e)}

    elif action == "send_image":
        # 上传本地图片到飞书 → 发送 image 消息，客户端会直接内联展示。
        open_id = request_data.get("open_id", "")
        image_path = request_data.get("image_path", "")
        chat_id = request_data.get("chat_id")
        chat_type = request_data.get("chat_type", "p2p")
        if not image_path:
            return {"error": "image_path required"}
        if chat_type == "group" and not chat_id:
            return {"error": "chat_id required for group image message"}
        if chat_type != "group" and not open_id:
            return {"error": "open_id required for p2p image message"}
        if not os.path.isfile(image_path):
            return {"error": f"image not found: {image_path}"}

        token = await get_access_token()
        image_name = os.path.basename(image_path)

        try:
            async with httpx.AsyncClient(timeout=120) as client:
                with open(image_path, "rb") as f:
                    upload_resp = await client.post(
                        "https://open.feishu.cn/open-apis/im/v1/images",
                        headers={"Authorization": f"Bearer {token}"},
                        data={"image_type": "message"},
                        files={"image": (image_name, f)},
                    )
                upload_data = upload_resp.json()
                if upload_data.get("code") != 0:
                    logger.error(f"internal/send send_image upload failed: {upload_data}")
                    return {"error": f"upload failed: {upload_data}"}
                image_key = upload_data["data"]["image_key"]

                receive_id = chat_id if chat_type == "group" and chat_id else open_id
                receive_id_type = "chat_id" if chat_type == "group" and chat_id else "open_id"
                msg_resp = await client.post(
                    "https://open.feishu.cn/open-apis/im/v1/messages",
                    headers={"Authorization": f"Bearer {token}",
                             "Content-Type": "application/json"},
                    params={"receive_id_type": receive_id_type},
                    json={
                        "receive_id": receive_id,
                        "msg_type": "image",
                        "content": json.dumps({"image_key": image_key}),
                    },
                )
                msg_data = msg_resp.json()
                if msg_data.get("code") != 0:
                    logger.error(f"internal/send send_image msg failed: {msg_data}")
                    return {"error": f"send failed: {msg_data}"}
                logger.info(f"internal/send: sent image {image_name} to {receive_id}")
                return {"ok": True, "image_key": image_key}
        except Exception as e:
            logger.error(f"internal/send send_image error: {e}", exc_info=True)
            return {"error": str(e)}

    return {"error": f"unknown action: {action}"}


# ------------------------------------------------------------------
# 权限控制
# ------------------------------------------------------------------

_DANGEROUS_SQL_PATTERN = re.compile(
    r'\b(DELETE\s+FROM|DROP\s+TABLE|DROP\s+DATABASE|UPDATE\s+.+\s+SET|INSERT\s+INTO|TRUNCATE|ALTER\s+TABLE)\b',
    re.IGNORECASE,
)


def _is_dangerous_sql(text: str) -> bool:
    return bool(_DANGEROUS_SQL_PATTERN.search(text))


# ------------------------------------------------------------------
# @mention 解析
# ------------------------------------------------------------------

def _parse_mentions(content_text: str, mentions: list[dict], bot_open_id: str) -> str:
    """
    将 @_user_N 占位符替换为 @姓名(open_id)。
    机器人自身的 @mention 直接去掉。
    """
    if not mentions:
        return content_text

    result = content_text
    for mention in mentions:
        key = mention.get("key", "")  # e.g. "@_user_1"
        mention_open_id = mention.get("id", {}).get("open_id", "")
        name = mention.get("name", "未知")

        if not key:
            continue

        if mention_open_id == bot_open_id:
            result = result.replace(key, "").strip()
        else:
            result = result.replace(key, f"@{name}({mention_open_id})")

    return result.strip()


def _extract_post_parts(content_obj: dict) -> tuple[str, list[str]]:
    """Extract plain text and image keys from Feishu rich-text post content."""
    text_lines: list[str] = []
    image_keys: list[str] = []

    def walk(node, pieces: list[str] | None = None) -> None:
        if isinstance(node, list):
            # Feishu post content is usually a list of paragraph lists.
            if node and all(isinstance(item, dict) for item in node):
                paragraph: list[str] = []
                for item in node:
                    walk(item, paragraph)
                line = "".join(paragraph).strip()
                if line:
                    text_lines.append(line)
            else:
                for item in node:
                    walk(item, pieces)
            return

        if not isinstance(node, dict):
            return

        tag = node.get("tag")
        if tag == "text":
            text = str(node.get("text") or "")
            if pieces is not None:
                pieces.append(text)
            elif text.strip():
                text_lines.append(text.strip())
            return
        if tag == "a":
            text = str(node.get("text") or node.get("href") or "")
            if pieces is not None:
                pieces.append(text)
            elif text.strip():
                text_lines.append(text.strip())
            return
        if tag == "at":
            text = str(node.get("user_name") or node.get("name") or node.get("text") or "")
            if pieces is not None:
                pieces.append(text)
            elif text.strip():
                text_lines.append(text.strip())
            return
        if tag in {"img", "image"}:
            image_key = str(node.get("image_key") or "")
            if image_key:
                image_keys.append(image_key)
            return

        for value in node.values():
            walk(value, pieces)

    walk(content_obj.get("content", content_obj))
    # Preserve order while de-duping repeated image nodes.
    image_keys = list(dict.fromkeys(image_keys))
    return "\n".join(text_lines).strip(), image_keys


# ------------------------------------------------------------------
# 图片下载
# ------------------------------------------------------------------

async def _download_image(message_id: str, image_key: str) -> Optional[str]:
    """下载飞书图片到 IMAGE_UPLOAD_DIR，返回本地路径"""
    from clawwork.channels.feishu import get_access_token

    upload_dir = settings.image_upload_dir
    os.makedirs(upload_dir, exist_ok=True)

    filename = f"{image_key}.png"
    local_path = os.path.join(upload_dir, filename)

    try:
        token = await get_access_token()
        url = f"https://open.feishu.cn/open-apis/im/v1/messages/{message_id}/resources/{image_key}"
        async with httpx.AsyncClient(timeout=60) as client:
            resp = await client.get(
                url,
                headers={"Authorization": f"Bearer {token}"},
                params={"type": "image"},
            )
            resp.raise_for_status()
            with open(local_path, "wb") as f:
                f.write(resp.content)
        logger.info(f"Image downloaded: {local_path} ({len(resp.content)} bytes)")
        return local_path
    except Exception as e:
        logger.error(f"Failed to download image {image_key}: {e}")
        return None


async def _download_file(message_id: str, file_key: str, file_name: str) -> Optional[str]:
    """下载飞书文件到 FILE_UPLOAD_DIR（管理员上传的 Excel/PDF 等），返回本地路径"""
    from clawwork.channels.feishu import get_access_token

    upload_dir = getattr(settings, "file_upload_dir", None) or "/home/invest/workspace/uploads"
    os.makedirs(upload_dir, exist_ok=True)

    # 用原文件名（避免覆盖：加 file_key 后缀）
    safe_name = re.sub(r"[^\w\u4e00-\u9fff.\-]", "_", file_name or "file")
    local_path = os.path.join(upload_dir, f"{file_key[-12:]}_{safe_name}")

    try:
        token = await get_access_token()
        url = f"https://open.feishu.cn/open-apis/im/v1/messages/{message_id}/resources/{file_key}"
        async with httpx.AsyncClient(timeout=120) as client:
            resp = await client.get(
                url,
                headers={"Authorization": f"Bearer {token}"},
                params={"type": "file"},
            )
            resp.raise_for_status()
            with open(local_path, "wb") as f:
                f.write(resp.content)
        logger.info(f"Admin file downloaded: {local_path} ({len(resp.content)} bytes)")
        return local_path
    except Exception as e:
        logger.error(f"Failed to download file {file_key}: {e}")
        return None


# ------------------------------------------------------------------
# ACK reaction
# ------------------------------------------------------------------

async def _ack_reaction(message_id: str):
    """给消息加 OK emoji reaction 作为收到确认"""
    try:
        from clawwork.channels.feishu import get_access_token
        token = await get_access_token()
        async with httpx.AsyncClient(timeout=10) as client:
            await client.post(
                f"https://open.feishu.cn/open-apis/im/v1/messages/{message_id}/reactions",
                headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                json={"reaction_type": {"emoji_type": "OK"}},
            )
    except Exception as e:
        logger.debug(f"ACK reaction failed for {message_id}: {e}")


# ------------------------------------------------------------------
# Hermes 进度面板
# ------------------------------------------------------------------

_TOOL_DISPLAY_NAMES = {
    "skill_view": "查看 Skill",
    "skill_list": "查看 Skill",
    "skill_search": "查找 Skill",
    "mysql_query": "查询数据库",
    "mysql_schema": "查看数据库结构",
    "terminal": "执行命令",
    "tavily_search": "搜索资料",
    "tavily_extract": "读取搜索结果",
    "delegate_task": "委派任务",
    "send_text": "发送飞书消息",
    "send_file": "发送飞书文件",
    "send_image": "发送飞书图片",
}


def _tool_display_name(tool_name: str) -> str:
    """把 Hermes tool 名转换成用户能看懂的步骤名。"""
    if not tool_name:
        return "执行工具"
    if tool_name in _TOOL_DISPLAY_NAMES:
        return _TOOL_DISPLAY_NAMES[tool_name]
    if "skill" in tool_name:
        return "查看 Skill"
    if "mysql" in tool_name or "sql" in tool_name:
        return "查询数据库"
    if "terminal" in tool_name or "shell" in tool_name:
        return "执行命令"
    if "search" in tool_name or "tavily" in tool_name:
        return "搜索资料"
    return "执行工具"


def _build_progress_card(title: str, body: str, color: str = "blue") -> dict:
    return {
        "schema": "2.0",
        "header": {
            "title": {"tag": "plain_text", "content": title},
            "template": color,
        },
        "body": {
            "elements": [
                {
                    "tag": "div",
                    "text": {"tag": "lark_md", "content": body},
                }
            ]
        },
    }


def _render_progress_body(state: dict, final: bool = False) -> str:
    steps = state.get("steps") or []
    statuses = state.get("statuses") or {}
    current = state.get("current") or "等待下一步"

    if final:
        names = [step["name"] for step in steps]
        return " · ".join(names) if names else "已完成"

    lines = []
    for step in steps:
        name = step["name"]
        lines.append(f"{name}　{statuses.get(name, '等待')}")
    flow = "\n".join(lines) if lines else "准备中"
    return f"**当前**\n{current}\n\n**流程**\n{flow}"


async def _send_progress_card(
    open_id: str,
    chat_id: Optional[str],
    chat_type: str,
    card: dict,
) -> Optional[str]:
    from clawwork.channels.feishu import get_access_token

    receive_id = chat_id if chat_type == "group" else open_id
    receive_id_type = "chat_id" if chat_type == "group" else "open_id"
    if not receive_id:
        return None

    token = await get_access_token()
    async with httpx.AsyncClient(timeout=15) as client:
        resp = await client.post(
            "https://open.feishu.cn/open-apis/im/v1/messages",
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            params={"receive_id_type": receive_id_type},
            json={
                "receive_id": receive_id,
                "msg_type": "interactive",
                "content": json.dumps(card),
            },
        )
    data = resp.json()
    if data.get("code") != 0:
        logger.warning(f"Feishu progress card send failed: {data}")
        return None
    return data.get("data", {}).get("message_id")


async def _patch_progress_card(message_id: str, card: dict) -> None:
    from clawwork.channels.feishu import get_access_token

    if not message_id:
        return
    token = await get_access_token()
    async with httpx.AsyncClient(timeout=15) as client:
        resp = await client.patch(
            f"https://open.feishu.cn/open-apis/im/v1/messages/{message_id}",
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            json={"msg_type": "interactive", "content": json.dumps(card)},
        )
    data = resp.json()
    if data.get("code") != 0:
        logger.warning(f"Feishu progress card patch failed: {data}")


# ------------------------------------------------------------------
# 消息事件处理（同步回调 → 调度到 asyncio）
# ------------------------------------------------------------------

def _on_message_receive(data: P2ImMessageReceiveV1) -> None:
    """飞书消息接收回调（在 lark-oapi 的线程中执行）"""
    try:
        event = data.event
        message = event.message
        sender = event.sender

        msg_type = message.message_type
        if msg_type not in ("text", "image", "file", "post"):
            return

        open_id = sender.sender_id.open_id
        if not open_id:
            return

        # 区分 DM / 群
        chat_type = message.chat_type  # "p2p" or "group"
        chat_id = message.chat_id if chat_type == "group" else None
        message_id = message.message_id

        # 解析消息内容
        try:
            content_obj = json.loads(message.content)
        except Exception:
            return

        post_text = ""
        post_image_keys: list[str] = []
        if msg_type == "post":
            post_text, post_image_keys = _extract_post_parts(content_obj)

        # 群聊文字必须 @bot 才处理；图片/文件消息通常没有 mentions，
        # 但仍需要接收并缓存，等待用户下一条 @bot 的文字触发处理。
        if chat_type == "group" and msg_type == "text":
            mentions = message.mentions or []
            bot_open_id = settings.feishu_bot_open_id
            bot_mentioned = any(
                (m.id.open_id if m.id else "") == bot_open_id
                for m in mentions
            )
            if not bot_mentioned:
                return
        if chat_type == "group" and msg_type == "post" and not post_image_keys:
            mentions = message.mentions or []
            bot_open_id = settings.feishu_bot_open_id
            bot_mentioned = any(
                (m.id.open_id if m.id else "") == bot_open_id
                for m in mentions
            )
            if not bot_mentioned:
                return

        # ACK: 给消息加 OK reaction
        if _main_loop and not _main_loop.is_closed():
            asyncio.run_coroutine_threadsafe(_ack_reaction(message_id), _main_loop)

        is_admin = open_id in settings.admin_open_ids_set

        if msg_type == "text":
            text = content_obj.get("text", "").strip()
            if not text:
                return

            # 解析 @mention
            mentions_raw = []
            if message.mentions:
                for m in message.mentions:
                    mentions_raw.append({
                        "key": m.key,
                        "id": {"open_id": m.id.open_id if m.id else ""},
                        "name": m.name or "未知",
                    })
            text = _parse_mentions(text, mentions_raw, settings.feishu_bot_open_id)

            if not text:
                return

            logger.info(f"Feishu text [{chat_type}] from {open_id}: {text[:80]}...")
            coro = _handle_text(open_id, chat_id, chat_type, text, is_admin)

        elif msg_type == "image":
            image_key = content_obj.get("image_key", "")
            if not image_key:
                return
            role = "admin" if is_admin else "contact"
            logger.info(f"Feishu image [{chat_type}/{role}] from {open_id}: {image_key}")
            coro = _handle_image(open_id, chat_id, chat_type, message_id, image_key, is_admin)

        elif msg_type == "file":
            file_key = content_obj.get("file_key", "")
            file_name = content_obj.get("file_name", "文件")
            if not file_key:
                return
            logger.info(f"Feishu file [{chat_type}] from {open_id}: {file_name}")
            coro = _handle_file(open_id, chat_id, chat_type, message_id, file_key, file_name, is_admin)

        elif msg_type == "post":
            mentions_raw = []
            if message.mentions:
                for m in message.mentions:
                    mentions_raw.append({
                        "key": m.key,
                        "id": {"open_id": m.id.open_id if m.id else ""},
                        "name": m.name or "未知",
                    })
            text = _parse_mentions(post_text, mentions_raw, settings.feishu_bot_open_id)
            if not text and not post_image_keys:
                return
            logger.info(
                f"Feishu post [{chat_type}] from {open_id}: "
                f"text={text[:80]} images={len(post_image_keys)}"
            )
            coro = _handle_post(open_id, chat_id, chat_type, message_id, text, post_image_keys, is_admin)

        if _main_loop and not _main_loop.is_closed():
            def _on_done(fut):
                exc = fut.exception()
                if exc:
                    logger.error(f"handler raised: {exc}", exc_info=exc)
            future = asyncio.run_coroutine_threadsafe(coro, _main_loop)
            future.add_done_callback(_on_done)
        else:
            logger.error(f"Main event loop not available, dropping message")

    except Exception as e:
        logger.error(f"Feishu WS message handler error: {e}", exc_info=True)


# ------------------------------------------------------------------
# 图片消息处理
# ------------------------------------------------------------------

async def _handle_image(open_id: str, chat_id: Optional[str], chat_type: str,
                        message_id: str, image_key: str, is_admin: bool = False):
    """收到图片：下载到本地缓冲，下一条文字消息带给 Agent。"""
    from clawwork.channels.feishu import reply_text

    local_path = await _download_image(message_id, image_key)
    if not local_path:
        await reply_text(open_id, chat_id, chat_type, "图片下载失败，请重新发送。")
        return

    key = _buffer_key(open_id, chat_id)
    buf = _get_or_create_buffer(key)
    buf.paths.append(local_path)
    buf.last_image_time = time.time()
    count = len(buf.paths)

    if is_admin:
        trigger_hint = "、".join(settings.ocr_trigger_keywords_list[:3])
        await reply_text(
            open_id, chat_id, chat_type,
            f'收到第 {count} 张图片。发完请说「{trigger_hint}」等触发词开始处理。'
        )
    else:
        await reply_text(
            open_id, chat_id, chat_type,
            f'收到第 {count} 张图片，发完后告诉我一声。'
        )


async def _handle_post(open_id: str, chat_id: Optional[str], chat_type: str,
                       message_id: str, text: str, image_keys: list[str],
                       is_admin: bool = False):
    """Handle Feishu rich-text post messages, including text+inline images."""
    from clawwork.channels.feishu import reply_text

    image_paths: list[str] = []
    for image_key in image_keys:
        local_path = await _download_image(message_id, image_key)
        if local_path:
            image_paths.append(local_path)
        else:
            logger.warning(f"Post image download failed: {image_key}")

    key = _buffer_key(open_id, chat_id)

    if text.strip():
        if image_paths:
            image_lines = "\n".join(f"  - {p}" for p in image_paths)
            text = (
                f"[用户在同一条飞书富文本消息中发来 {len(image_paths)} 张图片，本地路径如下：]\n"
                f"{image_lines}\n"
                f"用户文字：{text.strip()}"
            )
        await _forward_to_hermes(open_id, chat_id, chat_type, text.strip(), image_paths, is_admin)
        return

    if image_paths:
        buf = _get_or_create_buffer(key)
        buf.paths.extend(image_paths)
        buf.last_image_time = time.time()
        await reply_text(
            open_id, chat_id, chat_type,
            f'收到第 {len(buf.paths)} 张图片，发完后告诉我一声。'
        )
        return

    await reply_text(open_id, chat_id, chat_type, "图片下载失败，请重新发送。")


async def _handle_file(open_id: str, chat_id: Optional[str], chat_type: str,
                       message_id: str, file_key: str, file_name: str,
                       is_admin: bool = False):
    """收到文件：管理员下载到本地缓冲（供 skill 用），对接人存 message_id 透传"""
    from clawwork.channels.feishu import reply_text

    if is_admin:
        local_path = await _download_file(message_id, file_key, file_name)
        if not local_path:
            await reply_text(open_id, chat_id, chat_type, f"文件 {file_name} 下载失败，请重试。")
            return
        key = _buffer_key(open_id, chat_id)
        buf = _get_or_create_admin_file_buffer(key)
        buf.paths.append(local_path)
        buf.file_names.append(file_name)
        buf.last_time = time.time()
        count = len(buf.paths)
        await reply_text(
            open_id, chat_id, chat_type,
            f'收到第 {count} 个文件（{file_name}），下一条消息告诉我要做什么。'
        )
        return

    key = _buffer_key(open_id, chat_id)
    buf = _get_or_create_file_buffer(key)
    buf.message_ids.append(message_id)
    buf.file_names.append(file_name)
    buf.last_time = time.time()
    count = len(buf.message_ids)
    await reply_text(
        open_id, chat_id, chat_type,
        f'收到第 {count} 个文件（{file_name}），发完后告诉我一声。'
    )


# ------------------------------------------------------------------
# 文字消息处理
# ------------------------------------------------------------------

async def _handle_text(open_id: str, chat_id: Optional[str], chat_type: str,
                       text: str, is_admin: bool = False):
    """处理文字消息：纯通道，拼入 buffer 状态后透传给对应 Hermes"""
    from clawwork.channels.feishu import reply_text

    # 权限控制：非管理员禁止 SQL 写操作
    if not is_admin and _is_dangerous_sql(text):
        await reply_text(
            open_id, chat_id, chat_type,
            "抱歉，您没有执行数据库写操作的权限。如需操作请联系管理员。"
        )
        return

    key = _buffer_key(open_id, chat_id)

    if not is_admin:
        # 对接人：把图片/文件缓冲拼入消息，透传给 Hermes-Contact。
        image_paths = []
        img_buf = _image_buffers.get(key)
        if img_buf and img_buf.paths:
            image_paths = _flush_buffer(key)
            image_lines = "\n".join(f"  - {p}" for p in image_paths)
            text = (
                f"[对接人已发来 {len(image_paths)} 张图片，本地路径如下：]\n"
                f"{image_lines}\n"
                f"对接人说：{text}"
            )
            logger.info(f"Injected {len(image_paths)} contact image paths into message")

        file_buf = _file_buffers.get(key)
        if file_buf and file_buf.message_ids:
            names_str = "、".join(file_buf.file_names)
            ids_str = ",".join(file_buf.message_ids)
            text = (
                f"[对接人已发来 {len(file_buf.message_ids)} 个文件]\n"
                f"文件名：{names_str}\n"
                f"飞书 message_id 列表：{ids_str}\n"
                f"对接人说：{text}"
            )
            _file_buffers.pop(key, None)
        await _forward_to_hermes(open_id, chat_id, chat_type, text, image_paths, is_admin)
        return

    # 管理员：检查 OCR 图片 buffer
    is_trigger = any(kw in text for kw in settings.ocr_trigger_keywords_list)
    image_paths = []
    img_buf = _image_buffers.get(key)
    if is_trigger and img_buf and img_buf.paths:
        image_paths = _flush_buffer(key)
        logger.info(f"Trigger keyword, flushing {len(image_paths)} images for admin {open_id}")

    # 管理员：本轮文字消息附带的"已上传文件"路径列表（Excel/PDF 等）
    admin_file_buf = _admin_file_buffers.get(key)
    if admin_file_buf and admin_file_buf.paths:
        paths, names = _flush_admin_file_buffer(key)
        file_lines = "\n".join(
            f"  - {n} → {p}" for n, p in zip(names, paths)
        )
        text = (
            f"[管理员已上传 {len(paths)} 个文件，本地路径如下：]\n"
            f"{file_lines}\n"
            f"[管理员说]：{text}"
        )
        logger.info(f"Injected {len(paths)} admin file paths into message")

    await _forward_to_hermes(open_id, chat_id, chat_type, text, image_paths, is_admin)


# ------------------------------------------------------------------
# 转发给 Hermes
# ------------------------------------------------------------------

async def _forward_to_hermes(open_id: str, chat_id: Optional[str], chat_type: str,
                             text: str, image_paths: list[str], is_admin: bool):
    """调用 Hermes 后端（SSE 流式），回复用户，实时更新工具进度"""
    from clawwork.channels.feishu import reply_text
    from clawwork.database import get_db
    from clawwork.models import UserBinding

    _WORKSPACE_ID = "default"

    # 查找或创建 user_id
    user_id = None
    try:
        with get_db() as db:
            binding = db.query(UserBinding).filter_by(
                workspace_id=_WORKSPACE_ID, channel="feishu", channel_user_id=open_id
            ).first()
            if binding:
                user_id = str(binding.user_id)
    except Exception as e:
        logger.error(f"Failed to query feishu binding: {e}")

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

    # 进度反馈状态（仅管理员可见）
    progress_state = {
        "message_id": None,
        "steps": [],
        "statuses": {},
        "current": "",
    }

    async def _update_progress_card(title: str, color: str = "blue", final: bool = False):
        if not is_admin:
            return
        body = _render_progress_body(progress_state, final=final)
        card = _build_progress_card(title, body, color=color)
        try:
            if progress_state["message_id"]:
                await _patch_progress_card(progress_state["message_id"], card)
            else:
                progress_state["message_id"] = await _send_progress_card(
                    open_id, chat_id, chat_type, card
                )
        except Exception as e:
            logger.debug(f"Feishu progress card update failed: {e}")

    async def _on_progress(event_type: str, data: dict):
        """SSE 进度回调 → 仅对管理员发飞书进度反馈"""
        if not is_admin:
            return
        tool_name = data.get("tool", "")
        display_name = _tool_display_name(tool_name)
        if event_type == "tool.started" and tool_name:
            if display_name not in progress_state["statuses"]:
                progress_state["steps"].append({"tool": tool_name, "name": display_name})
            progress_state["statuses"][display_name] = "进行中"
            progress_state["current"] = display_name
            await _update_progress_card("Agent 正在处理")
        elif event_type == "tool.completed" and tool_name:
            if display_name not in progress_state["statuses"]:
                progress_state["steps"].append({"tool": tool_name, "name": display_name})
            progress_state["statuses"][display_name] = "已完成"
            if progress_state.get("current") == display_name:
                progress_state["current"] = ""
            await _update_progress_card("Agent 正在处理")

    try:
        from clawwork.agent import get_agent_backend
        backend = get_agent_backend()
        reply, _ = await backend.call(
            user_id, text,
            channel="feishu",
            open_id=open_id,
            chat_id=chat_id,
            chat_type=chat_type,
            image_paths=image_paths,
            is_admin=is_admin,
            on_progress=_on_progress,
        )

        if progress_state.get("message_id"):
            for step in progress_state["steps"]:
                progress_state["statuses"][step["name"]] = "已完成"
            await _update_progress_card("Agent 已完成", color="green", final=True)

        if reply and reply.strip():
            await reply_text(open_id, chat_id, chat_type, reply)

    except Exception as e:
        logger.error(f"Agent call failed for {open_id}: {e}", exc_info=True)
        if progress_state.get("message_id"):
            await _update_progress_card("Agent 处理失败", color="red")
        await reply_text(open_id, chat_id, chat_type, "抱歉，处理失败，请稍后重试。")


# ------------------------------------------------------------------
# 长连接启动
# ------------------------------------------------------------------

def _run_ws_client():
    """在独立线程中运行飞书 WebSocket 长连接（阻塞）"""
    if not settings.feishu_app_id or not settings.feishu_app_secret:
        logger.warning("Feishu credentials not configured, skipping WS connection")
        return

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


# ------------------------------------------------------------------
# Channel loader 入口
# ------------------------------------------------------------------

async def register(app) -> None:
    """ClawWork channels_loader 入口：启动飞书 WS 长连接。"""
    if not settings.feishu_app_id or not settings.feishu_app_secret:
        logger.warning("Feishu credentials not configured, skip WS")
        return
    await start_feishu_ws()
    logger.info("feishu channel registered (WS started)")


async def shutdown() -> None:
    """ClawWork channels_loader 关闭钩子（飞书 WS 客户端由 lark-oapi 自管理，无显式 close）。"""
    pass
