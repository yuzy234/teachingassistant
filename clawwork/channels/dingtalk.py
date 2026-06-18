"""钉钉 channel — Stream 模式（订阅 IM 机器人消息 topic）。

订阅 `/v1.0/im/bot/messages/get`（机器人消息），所以和别的 dingtalk_stream
客户端（比如只订阅审批事件的 EventHandler）可以共存在同一个 App 下 —
不会抢同一个 topic。

消息流：
  钉钉 Stream → ChatbotHandler.process() 在 lib 内部线程
  → run_coroutine_threadsafe → _on_user_message()
  → HermesBackend.call() → 得到 reply
  → reply_text()（dingtalk_stream SDK 的便捷方法，走机器人回话）

要求 .env:
  DINGTALK_CLIENT_ID=dingxxx
  DINGTALK_CLIENT_SECRET=xxx
  DINGTALK_ROBOT_CODE=dingxxx       # 通常和 CLIENT_ID 一致
  DINGTALK_ROBOT_USER_ID=xxx        # 可选，用于判断是否 @ 自己
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import math
import mimetypes
import json
import logging
import os
import re
import secrets
import tempfile
import threading
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Optional

import httpx

from fastapi import FastAPI
from sqlalchemy import select

from clawwork.agent.hermes_backend import HermesBackend
from clawwork.config import settings
from clawwork.database import get_db
from clawwork.models import DingTalkOfferEmailAuth, DingTalkOfferMessageMap, ManagedConversationHistory

logger = logging.getLogger(__name__)

_backend = HermesBackend()
_main_loop: Optional[asyncio.AbstractEventLoop] = None
_client_thread: Optional[threading.Thread] = None

_OFFER_ID_RE = re.compile(
    r"(?:Offer\s*ID|offer_id|instance_id)\s*[:=：]\s*`?([A-Za-z0-9._:+/=\-]+)`?",
    re.IGNORECASE,
)
_EMAIL_RE = re.compile(r"[\w.+\-]+@[\w\-]+(?:\.[\w\-]+)+")
_OFFER_EMAIL_AUTH_TTL_MINUTES = 10
_ACCESS_TOKEN_CACHE = {"token": "", "expires_at": 0.0}
_CONTACT_CS_SCHEDULE_STATE: dict[str, dict] = {}
_CS_SCHEDULE_PENDING_BY_GROUP: dict[str, dict[str, Any]] = {}
_IMAGE_BUSINESS_BUFFERS: dict[str, dict[str, Any]] = {}
_IMAGE_BUSINESS_CONTEXTS: dict[str, dict[str, Any]] = {}
_DRIVER_OVERTIME_PENDING: dict[str, dict[str, Any]] = {}
_FACILITY_DUTY_PENDING: dict[str, dict[str, Any]] = {}
_COMMUNICATION_ALLOWANCE_PENDING: dict[str, dict[str, Any]] = {}
_RECENT_SENT_FILES: dict[str, list[dict[str, Any]]] = {}
_MONTH_RE = re.compile(r"(?:(20\d{2})\s*年\s*)?([1-9]|1[0-2])\s*月")
_CS_SCHEDULE_KEYWORDS = ("排班", "客服", "班表")
_OFFICE_FILE_EXTS = (".xlsx", ".xlsm", ".xls")
_IMAGE_FILE_EXTS = (".png", ".jpg", ".jpeg", ".webp", ".bmp")
_IMAGE_BUSINESS_BUFFER_TTL_SECONDS = 30 * 60
_IMAGE_BUSINESS_LABELS = {
    "司机加班截图": "driver_overtime",
    "司机加班": "driver_overtime",
    "厂务值班报表": "facility_duty_report",
    "厂务值班": "facility_duty_report",
    "通讯补贴截图": "communication_allowance",
    "通讯补贴": "communication_allowance",
    "手机通讯费": "communication_allowance",
    "电话报销": "communication_allowance",
    "话费报销": "communication_allowance",
    "话费": "communication_allowance",
}
_IMAGE_BUSINESS_PROMPT = "收到第 {count} 个文件。图片或文档发送完后，请回复业务类型，比如：司机加班、厂务值班报表、通讯补贴等。"
_IMAGE_PROGRESS_STEPS = (
    "已收到图片",
    "正在判断业务类型",
    "正在获取业务上下文",
    "正在识别图片明细",
    "正在整理结果",
    "识别完成",
)
_DRIVER_OVERTIME_COLUMNS = ["序号", "日期", "行程内容", "公里数", "加班时长", "备注"]
_DRIVER_OVERTIME_EXCEL_KEYWORDS = ("excel", "Excel", "EXCEL", "xlsx", "表格", "明细")
_FACILITY_DUTY_COLUMNS = ["序号", "姓名", "值班日期", "天数", "备注"]
_COMMUNICATION_ALLOWANCE_COLUMNS = ["序号", "部门", "姓名", "工号", "话费标准", "本月计入工资金额", "备注"]
_PENDING_IMPORT_DIR = Path(os.environ.get("DINGTALK_PENDING_IMPORT_DIR", "/home/ubuntu/clawwork-jagent/data/pending-imports"))
_RECENT_SENT_FILES_DIR = Path(os.environ.get("DINGTALK_RECENT_SENT_FILES_DIR", "/home/ubuntu/clawwork-jagent/data/recent-sent-files"))
_CHINESE_DIGITS = {
    "一": 1,
    "两": 2,
    "二": 2,
    "三": 3,
    "四": 4,
    "五": 5,
    "六": 6,
    "七": 7,
    "八": 8,
    "九": 9,
    "十": 10,
}


def _image_ocr_backend() -> str:
    return str(getattr(settings, "dingtalk_image_ocr_backend", "") or "hermes").strip().lower()


def _load_codex_openai_api_key() -> str:
    value = os.environ.get("OPENAI_API_KEY", "").strip()
    if value:
        return value
    codex_home = os.environ.get("CODEX_HOME", "").strip() or os.environ.get("DINGTALK_IMAGE_OCR_CODEX_HOME", "").strip()
    auth_path = Path(codex_home) / "auth.json" if codex_home else Path.home() / ".codex" / "auth.json"
    try:
        data = json.loads(auth_path.read_text(encoding="utf-8"))
        return str(data.get("OPENAI_API_KEY") or "").strip()
    except Exception as exc:
        logger.warning("dingtalk: codex auth load failed path=%s err=%s", auth_path, exc)
        return ""


def _pending_import_path(kind: str, key: str) -> Path:
    encoded = base64.urlsafe_b64encode(key.encode("utf-8")).decode("ascii").rstrip("=")
    return _PENDING_IMPORT_DIR / kind / f"{encoded}.json"


def _encoded_key_path(base_dir: Path, key: str) -> Path:
    encoded = base64.urlsafe_b64encode(key.encode("utf-8")).decode("ascii").rstrip("=")
    return base_dir / f"{encoded}.json"


def _save_pending_import(kind: str, key: str, data: dict[str, Any]) -> None:
    try:
        path = _pending_import_path(kind, key)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception as exc:
        logger.warning("dingtalk: save pending import failed kind=%s key=%s err=%s", kind, key, exc)


def _load_pending_import(kind: str, key: str, memory: dict[str, dict[str, Any]]) -> dict[str, Any] | None:
    pending = memory.get(key)
    if pending:
        return pending
    path = _pending_import_path(kind, key)
    if not path.exists():
        return None
    try:
        pending = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(pending, dict):
            memory[key] = pending
            return pending
    except Exception as exc:
        logger.warning("dingtalk: load pending import failed kind=%s key=%s err=%s", kind, key, exc)
    return None


def _delete_pending_import(kind: str, key: str, memory: dict[str, dict[str, Any]]) -> None:
    memory.pop(key, None)
    try:
        _pending_import_path(kind, key).unlink(missing_ok=True)
    except Exception as exc:
        logger.warning("dingtalk: delete pending import failed kind=%s key=%s err=%s", kind, key, exc)


def _clear_image_business_pending(key: str) -> list[str]:
    cleared: list[str] = []
    for kind, memory, label in (
        ("driver-overtime", _DRIVER_OVERTIME_PENDING, "司机加班"),
        ("facility-duty", _FACILITY_DUTY_PENDING, "厂务值班"),
        ("communication-allowance", _COMMUNICATION_ALLOWANCE_PENDING, "手机通讯费"),
    ):
        if key in memory or _pending_import_path(kind, key).exists():
            _delete_pending_import(kind, key, memory)
            cleared.append(label)
    if cleared:
        logger.info("dingtalk: cleared pending imports key=%s labels=%s", key, ",".join(cleared))
    return cleared


def _existing_image_business_pending(key: str) -> list[str]:
    existing: list[str] = []
    for kind, memory, label in (
        ("driver-overtime", _DRIVER_OVERTIME_PENDING, "司机加班"),
        ("facility-duty", _FACILITY_DUTY_PENDING, "厂务值班"),
        ("communication-allowance", _COMMUNICATION_ALLOWANCE_PENDING, "手机通讯费"),
    ):
        if key in memory or _pending_import_path(kind, key).exists():
            existing.append(label)
    return existing


def _remember_sent_file(key: str, file_path: str) -> None:
    if not key or not file_path:
        return
    existing = _recent_sent_files(key, limit=10)
    item = {
        "path": file_path,
        "file_name": Path(file_path).name,
        "sent_at": time.time(),
    }
    files = [item] + [entry for entry in existing if entry.get("path") != file_path]
    files = files[:10]
    _RECENT_SENT_FILES[key] = files
    try:
        _RECENT_SENT_FILES_DIR.mkdir(parents=True, exist_ok=True)
        _encoded_key_path(_RECENT_SENT_FILES_DIR, key).write_text(
            json.dumps(files, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
    except Exception as exc:
        logger.warning("dingtalk: remember sent file failed key=%s path=%s err=%s", key, file_path, exc)


def _recent_sent_files(key: str, limit: int = 5) -> list[dict[str, Any]]:
    files = _RECENT_SENT_FILES.get(key)
    if files is None:
        path = _encoded_key_path(_RECENT_SENT_FILES_DIR, key)
        if path.exists():
            try:
                loaded = json.loads(path.read_text(encoding="utf-8"))
                files = loaded if isinstance(loaded, list) else []
            except Exception as exc:
                logger.warning("dingtalk: load recent sent files failed key=%s err=%s", key, exc)
                files = []
        else:
            files = []
        _RECENT_SENT_FILES[key] = files
    now = time.time()
    valid = [
        item for item in files
        if item.get("path") and Path(str(item.get("path"))).exists() and now - float(item.get("sent_at") or 0) < 24 * 3600
    ]
    _RECENT_SENT_FILES[key] = valid[:10]
    return valid[:limit]


def _requested_file_count(text: str, default: int = 3) -> int:
    value = text or ""
    match = re.search(r"(\d{1,2})\s*(?:个|份|张)?\s*(?:文档|文件|excel|Excel|EXCEL|表格)", value)
    if match:
        return max(2, min(10, int(match.group(1))))
    for digit, number in _CHINESE_DIGITS.items():
        if re.search(rf"{digit}\s*(?:个|份|张)?\s*(?:文档|文件|Excel|excel|表格)", value):
            return number
    return default


# ─── Stream handler ─────────────────────────────────────────
class _ChatbotHandler:
    """dingtalk_stream.ChatbotHandler 的薄包装（延迟 import 避免环境未装时崩）。"""

    def __init__(self):
        import dingtalk_stream
        self._dts = dingtalk_stream

        class _Impl(dingtalk_stream.ChatbotHandler):
            async def process(inner_self, callback):
                try:
                    raw_data = callback.data if isinstance(callback.data, dict) else {}
                    msg = self._dts.ChatbotMessage.from_dict(raw_data)
                except Exception as e:
                    logger.error(f"dingtalk: parse ChatbotMessage failed: {e}")
                    return self._dts.AckMessage.STATUS_SYSTEM_EXCEPTION, "parse-error"

                text = (msg.text.content if msg.text else "").strip()
                message_type = msg.message_type or str(raw_data.get("msgtype") or "")
                file_items = _extract_dingtalk_file_items(raw_data)
                if not text and file_items:
                    names = "、".join(item.get("file_name") or "文件" for item in file_items[:5])
                    text = f"上传文件：{names}"
                sender_id = msg.sender_staff_id or msg.sender_id
                sender_nick = (getattr(msg, "sender_nick", None) or "").strip()
                conv_id = msg.conversation_id or ""
                is_group = (msg.conversation_type == "2")
                logger.info(
                    f"dingtalk: msg from {sender_id}({sender_nick}) conv={conv_id} "
                    f"type={msg.conversation_type} msgtype={message_type} msg_id={msg.message_id} "
                    f"ext_keys={list((getattr(msg, 'extensions', {}) or {}).keys())} "
                    f"file_count={len(file_items)} text={text[:80]!r}"
                )

                if not text:
                    if message_type and message_type != "text":
                        logger.info(
                            "dingtalk: non-text message without downloadable file msgtype=%s raw=%s",
                            message_type,
                            json.dumps(raw_data, ensure_ascii=False, default=str)[:2000],
                        )
                    return self._dts.AckMessage.STATUS_OK, "empty"

                # 主 event loop 里异步处理（不阻塞 Stream callback）
                if _main_loop is None:
                    logger.error("dingtalk: main loop unset, drop message")
                    return self._dts.AckMessage.STATUS_OK, "no-loop"

                asyncio.run_coroutine_threadsafe(
                    _on_user_message(inner_self, msg, sender_id, sender_nick,
                                      conv_id, is_group, text, raw_data),
                    _main_loop,
                )
                return self._dts.AckMessage.STATUS_OK, "OK"

        self.impl = _Impl()


# ─── 钉钉文件下载 ─────────────────────────────────────────────
def _extract_dingtalk_file_items(value: Any) -> list[dict]:
    """从机器人消息 payload 中提取 downloadCode/fileName。"""
    items: list[dict] = []
    seen: set[str] = set()

    def walk(node: Any):
        if isinstance(node, dict):
            code = node.get("downloadCode") or node.get("download_code")
            if code and str(code) not in seen:
                seen.add(str(code))
                items.append({
                    "download_code": str(code),
                    "file_name": str(
                        node.get("fileName") or node.get("filename") or node.get("name") or node.get("title") or "钉钉文件"
                    ),
                    "file_id": str(node.get("fileId") or node.get("file_id") or ""),
                    "space_id": str(node.get("spaceId") or node.get("space_id") or ""),
                })
            for child in node.values():
                walk(child)
        elif isinstance(node, list):
            for child in node:
                walk(child)

    walk(value)
    return items


def _safe_filename(name: str, fallback: str = "dingtalk_file") -> str:
    name = os.path.basename((name or "").strip())
    name = re.sub(r"[^A-Za-z0-9._()\-\u4e00-\u9fff]+", "_", name).strip("._")
    return name or fallback


def _is_image_file(file_name: str, path: str = "") -> bool:
    value = (file_name or path or "").lower()
    if value.endswith(_IMAGE_FILE_EXTS):
        return True
    if path:
        try:
            with open(path, "rb") as f:
                head = f.read(16)
            png = bytes.fromhex("89504e470d0a1a0a")
            jpg = bytes.fromhex("ffd8ff")
            return (
                head.startswith(jpg)
                or head.startswith(png)
                or head.startswith(b"GIF87a")
                or head.startswith(b"GIF89a")
                or (head.startswith(b"RIFF") and head[8:12] == b"WEBP")
            )
        except Exception:
            return False
    return False


def _business_buffer_key(sender_id: str, conv_id: str, is_group: bool) -> str:
    if is_group:
        return f"dingtalk:group:{conv_id}:{sender_id}"
    return f"dingtalk:dm:{sender_id}"


def _get_image_business_buffer(key: str) -> dict[str, Any]:
    now = time.time()
    buf = _IMAGE_BUSINESS_BUFFERS.get(key)
    if buf and now - float(buf.get("updated_at") or 0) > _IMAGE_BUSINESS_BUFFER_TTL_SECONDS:
        _IMAGE_BUSINESS_BUFFERS.pop(key, None)
        buf = None
    if not buf:
        buf = {"paths": [], "file_names": [], "created_at": now, "updated_at": now}
        _IMAGE_BUSINESS_BUFFERS[key] = buf
    return buf


def _append_image_business_files(key: str, files: list[dict]) -> int:
    buf = _get_image_business_buffer(key)
    for item in files:
        path = str(item.get("path") or "")
        file_name = str(item.get("file_name") or Path(path).name)
        if path and path not in buf["paths"]:
            buf["paths"].append(path)
            buf["file_names"].append(file_name)
    buf["updated_at"] = time.time()
    return len(buf["paths"])


def _select_image_business_paths(paths: list[str], file_names: list[str] | None = None) -> tuple[list[str], list[str]]:
    """Keep every distinct user-sent image for OCR.

    DingTalk may downscale some images in a multi-image message. Size alone cannot
    distinguish a preview from a real page, so only exact duplicate files are
    dropped here.
    """
    pairs: list[tuple[str, str, int, str]] = []
    names = file_names or []
    for idx, path in enumerate(paths):
        if not path or not Path(path).is_file():
            continue
        try:
            path_obj = Path(path)
            size = path_obj.stat().st_size
            digest = hashlib.sha256(path_obj.read_bytes()).hexdigest()
        except OSError:
            size = 0
            digest = f"path:{path}"
        name = names[idx] if idx < len(names) else Path(path).name
        pairs.append((path, name, size, digest))
    if len(pairs) <= 1:
        return [p for p, _, _, _ in pairs], [n for _, n, _, _ in pairs]

    deduped: list[tuple[str, str, int, str]] = []
    seen: set[str] = set()
    for item in pairs:
        if item[3] in seen:
            continue
        seen.add(item[3])
        deduped.append(item)

    dropped = len(pairs) - len(deduped)
    logger.info(
        "dingtalk: selected distinct image(s) for OCR total=%d selected=%d dropped_duplicates=%d selected_paths=%s",
        len(pairs),
        len(deduped),
        dropped,
        [path for path, _, _, _ in deduped],
    )
    return [path for path, _, _, _ in deduped], [name for _, name, _, _ in deduped]


def _flush_image_business_buffer(key: str) -> dict[str, Any]:
    buf = _IMAGE_BUSINESS_BUFFERS.pop(key, None)
    if not buf:
        return {"paths": [], "file_names": []}
    if time.time() - float(buf.get("updated_at") or 0) > _IMAGE_BUSINESS_BUFFER_TTL_SECONDS:
        logger.info("dingtalk: expired image business buffer dropped key=%s count=%s", key, len(buf.get("paths") or []))
        return {"paths": [], "file_names": []}
    selected_paths, selected_names = _select_image_business_paths(
        [str(p) for p in (buf.get("paths") or [])],
        [str(n) for n in (buf.get("file_names") or [])],
    )
    buf["paths"] = selected_paths
    buf["file_names"] = selected_names
    return buf


def _remember_image_business_context(key: str, business_label: str, business_code: str, paths: list[str]) -> None:
    valid_paths = [p for p in paths if p and Path(p).is_file()]
    if not valid_paths:
        return
    _IMAGE_BUSINESS_CONTEXTS[key] = {
        "business_label": business_label,
        "business_code": business_code,
        "paths": valid_paths,
        "updated_at": time.time(),
    }


def _get_recent_image_business_context(key: str) -> dict[str, Any] | None:
    ctx = _IMAGE_BUSINESS_CONTEXTS.get(key)
    if not ctx:
        return None
    if time.time() - float(ctx.get("updated_at") or 0) > _IMAGE_BUSINESS_BUFFER_TTL_SECONDS:
        _IMAGE_BUSINESS_CONTEXTS.pop(key, None)
        return None
    paths = [str(p) for p in (ctx.get("paths") or []) if p and Path(str(p)).is_file()]
    if not paths:
        _IMAGE_BUSINESS_CONTEXTS.pop(key, None)
        return None
    ctx["paths"] = paths
    ctx["updated_at"] = time.time()
    return ctx


def _recover_image_business_context_from_history(key: str) -> dict[str, Any] | None:
    """Recover recent image business context after service restart."""
    try:
        with get_db() as db:
            rows = (
                db.query(ManagedConversationHistory)
                .filter(ManagedConversationHistory.conversation_key == key)
                .filter(ManagedConversationHistory.role == "user")
                .order_by(ManagedConversationHistory.id.desc())
                .limit(20)
                .all()
            )
        for row in rows:
            content = row.content or ""
            if "[截图识别任务]" not in content:
                continue
            code_match = re.search(r"business_code:\s*([a-z_]+)", content)
            label_match = re.search(r"business_label:\s*([^\n]+)", content)
            paths = re.findall(r"(/home/ubuntu/clawwork-jagent/uploads-jagent/[^\s]+)", content)
            paths = [path for path in paths if Path(path).is_file()]
            code = code_match.group(1).strip() if code_match else ""
            label = label_match.group(1).strip() if label_match else _business_label_for_code(code)
            if code in {"driver_overtime", "facility_duty_report"} and paths:
                _remember_image_business_context(key, label, code, paths)
                logger.info(
                    "dingtalk: recovered image business context key=%s business=%s images=%d",
                    key,
                    code,
                    len(paths),
                )
                return _IMAGE_BUSINESS_CONTEXTS.get(key)
    except Exception as exc:
        logger.warning("dingtalk: recover image business context failed key=%s err=%s", key, exc)
    return None


def _looks_like_image_business_followup(text: str) -> bool:
    return False


def _parse_clawwork_action(text: str) -> dict[str, Any]:
    value = (text or "").strip()
    if not value:
        return {}
    match = re.search(r"\{.*\}", value, flags=re.S)
    if not match:
        return {}
    try:
        data = json.loads(match.group(0))
    except Exception:
        return {}
    if not isinstance(data, dict):
        return {}
    action = str(data.get("clawwork_action") or "").strip()
    if not action:
        return {}
    return data


def _looks_like_confirm(text: str) -> bool:
    value = re.sub(r"\s+", "", text or "")
    if not value:
        return False
    return value in {"确认", "确认无误", "无误", "没问题", "可以", "对", "是", "入库", "确认入库"} or any(
        keyword in value for keyword in ("确认入库", "确认无误", "核对无误", "没问题入库", "可以入库", "导入", "写入")
    )


async def _classify_confirm_with_llm(text: str) -> bool:
    """Hermes fallback for HR confirmation intent. Rule matching runs first."""
    if not settings.hermes_contact_gateway_url:
        return False
    payload = {
        "input": [{
            "role": "user",
            "content": [{
                "type": "input_text",
                "text": (
                    "判断用户是否在确认把上一份厂务值班核对数据入库。\n"
                    "只在明确表示确认、没问题、可以导入、同意写入时返回 true。\n"
                    "如果是在提问、修改、否认、要求重新识别、或者含糊不清，返回 false。\n"
                    "必须只返回 JSON：{\"confirmed\":true|false}\n"
                    f"用户消息：{text or ''}"
                ),
            }],
        }],
        "user": "dingtalk_facility_duty_confirm_classifier",
        "instructions": "只做确认入库意图分类，只输出 JSON。",
        "stream": False,
        "store": False,
    }
    headers = {"Content-Type": "application/json"}
    if settings.hermes_contact_gateway_token:
        headers["Authorization"] = f"Bearer {settings.hermes_contact_gateway_token}"
    url = f"{settings.hermes_contact_gateway_url.rstrip('/')}/v1/responses"
    try:
        async with httpx.AsyncClient(timeout=20) as client:
            resp = await client.post(url, json=payload, headers=headers)
            resp.raise_for_status()
            result = resp.json()
        raw = _extract_response_text(result)
        match = re.search(r"\{.*\}", raw, flags=re.S)
        data = json.loads(match.group(0) if match else raw)
        confirmed = bool(data.get("confirmed"))
        logger.info("dingtalk: facility duty confirm LLM result=%s text=%r", confirmed, text[:80])
        return confirmed
    except Exception as exc:
        logger.warning("dingtalk: facility duty confirm LLM failed: %s", exc, exc_info=True)
        return False


def _detect_image_business(text: str) -> tuple[str, str]:
    value = (text or "").strip()
    for label, code in _IMAGE_BUSINESS_LABELS.items():
        if label in value:
            if label.endswith(("截图", "报表")):
                return label, code
            return _business_label_for_code(code), code
    return "", ""


def _business_label_for_code(code: str) -> str:
    if code == "driver_overtime":
        return "司机加班截图"
    if code == "facility_duty_report":
        return "厂务值班报表"
    if code == "communication_allowance":
        return "通讯补贴截图"
    return ""


def _image_file_to_data_url(path: str) -> str:
    p = Path(path)
    raw = p.read_bytes()
    mime = mimetypes.guess_type(str(p))[0] or "image/jpeg"
    if not mime.startswith("image/"):
        mime = "image/jpeg"
    return f"data:{mime};base64," + base64.b64encode(raw).decode("ascii")


class _DingTalkProgressCard:
    """Best-effort DingTalk AI markdown card for long image recognition tasks."""

    def __init__(self, handler, incoming_msg, title: str = "图片识别处理中"):
        self.handler = handler
        self.incoming_msg = incoming_msg
        self.title = title
        self.card = None
        self.disabled = False
        self.last_step = ""

    def update(self, current_step: str, detail: str = "") -> None:
        if self.disabled:
            return
        try:
            if self.card is None:
                self.card = self.handler.ai_markdown_card_start(self.incoming_msg, title=self.title)
                if hasattr(self.card, "set_order"):
                    self.card.set_order(["msgTitle", "msgContent"])
                if not getattr(self.card, "card_instance_id", None):
                    self.disabled = True
                    logger.warning("dingtalk: progress card start returned empty card_instance_id")
                    return
            markdown = self._render(current_step, detail)
            self.card.ai_streaming(markdown=markdown, append=False)
            self.last_step = current_step
        except Exception as exc:
            self.disabled = True
            logger.warning("dingtalk: progress card update failed: %s", exc, exc_info=True)

    def finish(self, detail: str = "识别结果已生成，下面发送明细。") -> None:
        if self.disabled or self.card is None:
            return
        try:
            self.card.ai_finish(markdown=self._render("识别完成", detail))
        except Exception as exc:
            self.disabled = True
            logger.warning("dingtalk: progress card finish failed: %s", exc, exc_info=True)

    def fail(self, detail: str = "处理失败，请查看后续错误消息。") -> None:
        if self.disabled or self.card is None:
            return
        try:
            self.card.ai_finish(markdown=self._render("处理失败", detail))
        except Exception as exc:
            self.disabled = True
            logger.warning("dingtalk: progress card fail update failed: %s", exc, exc_info=True)

    def _render(self, current_step: str, detail: str = "") -> str:
        lines = [
            "### 图片识别进度",
            "",
            f"当前：{current_step}",
            "",
            "| 步骤 | 状态 |",
            "| --- | --- |",
        ]
        current_seen = False
        for step in _IMAGE_PROGRESS_STEPS:
            if current_step == "识别完成":
                status = "完成"
            elif current_step == "处理失败":
                status = "失败" if step == (self.last_step or "正在识别图片明细") else "未完成"
            elif step == current_step:
                status = "处理中"
                current_seen = True
            elif not current_seen:
                status = "完成"
            else:
                status = "等待"
            lines.append(f"| {step} | {status} |")
        if detail:
            lines.extend(["", detail[:500]])
        return "\n".join(lines)


def _extract_response_text(response: dict) -> str:
    parts: list[str] = []
    for item in response.get("output") or []:
        if item.get("type") != "message":
            continue
        for content in item.get("content") or []:
            if content.get("type") in {"output_text", "text"}:
                parts.append(str(content.get("text") or ""))
    return "".join(parts).strip()


def _wants_driver_overtime_excel(text: str) -> bool:
    value = text or ""
    return any(keyword in value for keyword in _DRIVER_OVERTIME_EXCEL_KEYWORDS)


def _wants_single_excel(text: str) -> bool:
    value = (text or "").strip()
    if not value:
        return False
    if not re.search(r"(?:合成|合并|汇总|生成|做成|整理).*?(?:一张|一个|一份|1张|1个|1份).*?(?:excel|Excel|EXCEL|表格)", value):
        return False
    return True


def _parse_driver_overtime_rows(markdown: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for raw_line in (markdown or "").splitlines():
        line = raw_line.strip()
        if not line.startswith("|") or line.count("|") < 6:
            continue
        cells = [cell.strip() for cell in line.strip("|").split("|")]
        if len(cells) < 5:
            continue
        normalized = [re.sub(r"\s+", "", cell) for cell in cells]
        joined = "".join(normalized)
        if not joined or set(joined) <= {"-", ":", "："}:
            continue
        if "序号" in joined and ("日期" in joined or "行程" in joined):
            continue
        if not re.fullmatch(r"\d+", normalized[0] or ""):
            continue
        cells = (cells + [""] * 6)[:6]
        rows.append({
            "序号": int(cells[0]),
            "日期": cells[1],
            "行程内容": cells[2],
            "公里数": _parse_number(cells[3]),
            "加班时长": _parse_number(cells[4]),
            "备注": cells[5],
        })
    return rows


def _parse_communication_allowance_rows(markdown: str) -> tuple[list[dict[str, Any]], str, str]:
    rows: list[dict[str, Any]] = []
    title = ""
    pay_date = ""
    for raw_line in (markdown or "").splitlines():
        stripped = raw_line.strip()
        if not title:
            title_match = re.search(r"员工电话报销.*|.*通讯补贴.*|.*手机通讯费.*|.*话费报销.*", stripped)
            if title_match:
                title = title_match.group(0).strip("# *")
        if not pay_date:
            pay_match = re.search(r"20\d{2}\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日", stripped)
            if pay_match and ("工资" in stripped or "发放" in stripped or "日期" in stripped):
                pay_date = pay_match.group(0)
        line = stripped
        if not line.startswith("|") or line.count("|") < 6:
            continue
        cells = [cell.strip() for cell in line.strip("|").split("|")]
        normalized = [re.sub(r"\s+", "", cell) for cell in cells]
        joined = "".join(normalized)
        if not joined or set(joined) <= {"-", ":", "："}:
            continue
        if "序号" in joined and "姓名" in joined:
            continue
        if len(cells) < 5 or not re.fullmatch(r"\d+", normalized[0] or ""):
            continue
        cells = (cells + [""] * 6)[:6]
        rows.append({
            "序号": int(cells[0]),
            "部门": cells[1],
            "姓名": cells[2],
            "话费标准": _parse_number(cells[3]),
            "本月计入工资金额": _parse_number(cells[4]),
            "备注": cells[5],
        })
    return rows, title, pay_date


def _parse_number(value: Any) -> Any:
    text = str(value or "").strip()
    if not text or "看不清" in text:
        return text
    match = re.search(r"-?\d+(?:\.\d+)?", text)
    if not match:
        return text
    number = float(match.group(0))
    if math.isfinite(number) and number.is_integer():
        return int(number)
    return number


def _is_office_excel_file(file_name: str, path: str = "") -> bool:
    value = (file_name or path or "").lower()
    return value.endswith((".xlsx", ".xlsm"))


def _positive_number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)) and math.isfinite(float(value)) and float(value) > 0:
        return float(value)
    return None


def _driver_overtime_importable_rows(rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    importable: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    for row in rows:
        if _positive_number(row.get("加班时长")) is None:
            skipped.append(row)
        else:
            importable.append(row)
    return importable, skipped


def _read_driver_overtime_review_workbook(file_path: str) -> list[dict[str, Any]]:
    from openpyxl import load_workbook

    wb = load_workbook(file_path, data_only=True)
    ws = wb.active
    header_row = 0
    headers: dict[str, int] = {}
    expected = {"序号", "日期", "行程内容", "公里数", "加班时长", "备注"}
    for row_idx in range(1, min(ws.max_row, 20) + 1):
        row_headers: dict[str, int] = {}
        for col_idx in range(1, ws.max_column + 1):
            value = re.sub(r"\s+", "", str(ws.cell(row_idx, col_idx).value or ""))
            if value in expected:
                row_headers[value] = col_idx
        if {"序号", "日期", "加班时长"}.issubset(row_headers):
            header_row = row_idx
            headers = row_headers
            break
    if not header_row:
        raise ValueError("未找到司机加班明细表头")

    rows: list[dict[str, Any]] = []
    for row_idx in range(header_row + 1, ws.max_row + 1):
        seq_raw = ws.cell(row_idx, headers["序号"]).value
        if seq_raw in (None, ""):
            continue
        seq_text = str(seq_raw).strip()
        if seq_text == "合计":
            continue
        try:
            row_no = int(float(seq_text))
        except Exception:
            continue
        item = {
            "序号": row_no,
            "日期": ws.cell(row_idx, headers.get("日期", 0)).value if headers.get("日期") else "",
            "行程内容": ws.cell(row_idx, headers.get("行程内容", 0)).value if headers.get("行程内容") else "",
            "公里数": _parse_number(ws.cell(row_idx, headers.get("公里数", 0)).value) if headers.get("公里数") else "",
            "加班时长": _parse_number(ws.cell(row_idx, headers.get("加班时长", 0)).value) if headers.get("加班时长") else "",
            "备注": ws.cell(row_idx, headers.get("备注", 0)).value if headers.get("备注") else "",
        }
        rows.append(item)
    if not rows:
        raise ValueError("司机加班核对 Excel 没有明细行")
    return rows


def _read_driver_overtime_review_metadata(file_path: str) -> tuple[str, str]:
    from openpyxl import load_workbook

    wb = load_workbook(file_path, data_only=True, read_only=True)
    ws = wb.active
    driver_name = ""
    job_no = ""
    for row in ws.iter_rows(min_row=1, max_row=min(ws.max_row, 12), values_only=True):
        values = [str(value or "").strip() for value in row]
        for idx, value in enumerate(values):
            normalized = re.sub(r"\s+", "", value)
            next_value = values[idx + 1] if idx + 1 < len(values) else ""
            if normalized == "司机" and next_value:
                driver_name = next_value.strip()
            elif normalized == "工号" and next_value:
                job_no = next_value.strip()
    return driver_name, job_no


def _extract_driver_identity_from_filename(file_name: str) -> tuple[str, str]:
    name, job_no = _extract_driver_identity(file_name)
    if name or job_no:
        return name, job_no
    match = re.search(r"司机加班明细[_-]([\u4e00-\u9fff]{2,4})(?:[_-]|\\.|$)", file_name or "")
    if match:
        return match.group(1).strip(), ""
    return "", ""


def _update_driver_overtime_pending_from_text(pending: dict[str, Any], text: str) -> list[str]:
    rows = pending.get("rows") or []
    if not rows or not text:
        return []
    updates: list[str] = []
    row_by_no = {int(row.get("序号") or idx): row for idx, row in enumerate(rows, start=1)}
    patterns = [
        r"第\s*(\d{1,3})\s*行[^，,；;\n]*?(?:加班时长|时长|加班)?\s*[:：为是]?\s*(\d+(?:\.\d+)?)\s*(?:小时|h)?",
        r"(\d{1,3})\s*行[^，,；;\n]*?(?:加班时长|时长|加班)?\s*[:：为是]?\s*(\d+(?:\.\d+)?)\s*(?:小时|h)?",
    ]
    seen_rows: set[int] = set()
    for pattern in patterns:
        for match in re.finditer(pattern, text):
            row_no = int(match.group(1))
            hours = float(match.group(2))
            if hours <= 0 or row_no not in row_by_no or row_no in seen_rows:
                continue
            seen_rows.add(row_no)
            row_by_no[row_no]["加班时长"] = int(hours) if hours.is_integer() else hours
            updates.append(f"第{row_no}行加班时长={row_by_no[row_no]['加班时长']}")
    if updates:
        pending["rows"] = rows
    return updates


def _update_driver_identity_pending_from_text(pending: dict[str, Any], text: str) -> list[str]:
    value = (text or "").strip()
    if not value:
        return []
    updates: list[str] = []
    name = ""
    job_no = ""

    name, job_no = _extract_driver_identity(value)
    if not name:
        match = re.search(r"([\u4e00-\u9fff]{2,4})\s*[，,、 ]+\s*([A-Za-z0-9._-]{2,})", value)
        if match:
            name = match.group(1).strip()
            job_no = match.group(2).strip()
    if not job_no:
        match = re.search(r"(?:工号|编号)[:：\s]*([A-Za-z0-9._-]{2,})", value)
        if match:
            job_no = match.group(1).strip()

    if name and pending.get("employee_name") != name:
        pending["employee_name"] = name
        updates.append(f"司机={name}")
    if job_no and pending.get("employee_id") != job_no:
        pending["employee_id"] = job_no
        updates.append(f"工号={job_no}")
    return updates


_IMAGE_ORDINAL_WORDS = {
    "一": 1,
    "二": 2,
    "三": 3,
    "四": 4,
    "五": 5,
    "六": 6,
    "七": 7,
    "八": 8,
    "九": 9,
    "十": 10,
}


def _parse_image_ordinal(value: str) -> int | None:
    text = (value or "").strip()
    if not text:
        return None
    if text.isdigit():
        return int(text)
    return _IMAGE_ORDINAL_WORDS.get(text)


def _update_driver_image_group_identities_from_text(pending: dict[str, Any], text: str) -> list[str]:
    groups = pending.get("image_groups") or []
    if not groups or not text:
        return []
    group_by_idx = {int(group.get("image_index") or idx): group for idx, group in enumerate(groups, start=1)}
    updates: list[str] = []
    patterns = [
        r"第\s*([一二三四五六七八九十\d]{1,3})\s*张(?:的)?(?:司机|姓名)?\s*(?:是|为|:|：)?\s*([\u4e00-\u9fff]{2,4})(?:[，,、\s]*(?:工号|编号)?\s*([A-Za-z0-9._-]{2,}))?",
        r"([一二三四五六七八九十\d]{1,3})\s*张(?:的)?(?:司机|姓名)?\s*(?:是|为|:|：)?\s*([\u4e00-\u9fff]{2,4})(?:[，,、\s]*(?:工号|编号)?\s*([A-Za-z0-9._-]{2,}))?",
    ]
    for pattern in patterns:
        for match in re.finditer(pattern, text):
            image_index = _parse_image_ordinal(match.group(1))
            if not image_index or image_index not in group_by_idx:
                continue
            group = group_by_idx[image_index]
            name = (match.group(2) or "").strip()
            job_no = (match.group(3) or "").strip()
            if name and group.get("employee_name") != name:
                group["employee_name"] = name
                updates.append(f"第{image_index}张司机={name}")
            if job_no and group.get("employee_id") != job_no:
                group["employee_id"] = job_no
                updates.append(f"第{image_index}张工号={job_no}")
    if updates:
        pending["image_groups"] = groups
    return updates


def _merge_driver_image_groups_into_pending(pending: dict[str, Any], new_groups: list[dict[str, Any]]) -> list[str]:
    if not new_groups:
        return []
    groups = pending.get("image_groups") or []
    if not groups and pending.get("rows"):
        groups = [{
            "image_index": 1,
            "rows": pending.get("rows") or [],
            "employee_name": pending.get("employee_name") or "",
            "employee_id": pending.get("employee_id") or "",
        }]
    start_index = max([int(group.get("image_index") or idx) for idx, group in enumerate(groups, start=1)] or [0])
    appended: list[str] = []
    for offset, group in enumerate(new_groups, start=1):
        copied = dict(group)
        copied["image_index"] = start_index + offset
        groups.append(copied)
        appended.append(f"第{copied['image_index']}张")
    pending["image_groups"] = groups
    pending["rows"] = [row for group in groups for row in (group.get("rows") or [])]
    pending["employee_name"] = ""
    pending["employee_id"] = ""
    pending["excel_sent"] = False
    return appended


def _apply_driver_overtime_action(pending: dict[str, Any], action: dict[str, Any]) -> list[str]:
    updates: list[str] = []
    if pending.get("image_groups"):
        updates.extend(_update_driver_image_group_identities_from_text(pending, str(action.get("message") or "")))
        driver_name = str(action.get("driver_name") or "").strip()
        employee_id = str(action.get("employee_id") or "").strip()
        groups = pending.get("image_groups") or []
        if len(groups) == 1 and driver_name:
            group = groups[0]
            if group.get("employee_name") != driver_name:
                group["employee_name"] = driver_name
                updates.append(f"第{group.get('image_index') or 1}张司机={driver_name}")
            if employee_id and group.get("employee_id") != employee_id:
                group["employee_id"] = employee_id
                updates.append(f"第{group.get('image_index') or 1}张工号={employee_id}")
            pending["image_groups"] = groups
        return updates

    driver_name = str(action.get("driver_name") or "").strip()
    employee_id = str(action.get("employee_id") or "").strip()
    if driver_name and pending.get("employee_name") != driver_name:
        pending["employee_name"] = driver_name
        updates.append(f"司机={driver_name}")
    if employee_id and pending.get("employee_id") != employee_id:
        pending["employee_id"] = employee_id
        updates.append(f"工号={employee_id}")

    rows = pending.get("rows") or []
    row_by_no = {int(row.get("序号") or idx): row for idx, row in enumerate(rows, start=1)}
    for item in action.get("row_updates") or []:
        if not isinstance(item, dict):
            continue
        try:
            row_no = int(item.get("row_no"))
        except Exception:
            continue
        row = row_by_no.get(row_no)
        if not row:
            continue
        if _positive_number(item.get("overtime_hours")) is not None:
            hours = _positive_number(item.get("overtime_hours"))
            row["加班时长"] = int(hours) if float(hours).is_integer() else hours
            updates.append(f"第{row_no}行加班时长={row['加班时长']}")
        if isinstance(item.get("kilometers"), (int, float)) and not isinstance(item.get("kilometers"), bool):
            km = float(item.get("kilometers"))
            if math.isfinite(km) and km >= 0:
                row["公里数"] = int(km) if km.is_integer() else km
                updates.append(f"第{row_no}行公里数={row['公里数']}")
    if rows:
        pending["rows"] = rows
    return updates


async def _classify_driver_overtime_pending_action(
    text: str,
    pending: dict[str, Any],
    reply_context: str = "",
) -> dict[str, Any]:
    if not settings.hermes_contact_gateway_url:
        return {}
    rows = pending.get("rows") or []
    importable, skipped = _driver_overtime_importable_rows(rows)
    pending_summary = {
        "employee_name": pending.get("employee_name") or "",
        "employee_id": pending.get("employee_id") or "",
        "total_rows": len(rows),
        "importable_rows": len(importable),
        "skipped_rows": [
            {
                "row_no": row.get("序号"),
                "date": row.get("日期"),
                "route": row.get("行程内容"),
                "kilometers": row.get("公里数"),
                "overtime_hours": row.get("加班时长"),
            }
            for row in skipped[:20]
        ],
    }
    payload = {
        "input": [{
            "role": "user",
            "content": [{
                "type": "input_text",
                "text": (
                    "你是司机加班截图 pending 状态下的后续消息分类器。\n"
                    "根据当前 pending 摘要和用户新消息，输出一个 JSON，不要解释。\n"
                    "action 只能是：confirm_import, update_fields, cancel, note, unknown。\n"
                    "confirm_import：用户明确要求确认/入库/导入/写入，即使说“再次确认入库”也算。\n"
                    "update_fields：用户提供司机姓名、工号、某行公里数或某行加班时长。\n"
                    "cancel：用户明确取消/不要入库。\n"
                    "note：用户只是说明某些行没有时长、看不清就空着、没有就是没有，这类说明不需要追问。\n"
                    "unknown：其他普通聊天或无法判断。\n"
                    "字段：driver_name、employee_id、row_updates。row_updates 是数组，元素可含 row_no、overtime_hours、kilometers。\n"
                    "如果用户说“王占杰 999”，应提取 driver_name=王占杰, employee_id=999, action=update_fields。\n"
                    "如果用户说“第3行6小时”，应提取 row_updates=[{\"row_no\":3,\"overtime_hours\":6}]。\n"
                    "输出格式：{\"action\":\"confirm_import|update_fields|cancel|note|unknown\",\"driver_name\":\"\",\"employee_id\":\"\",\"row_updates\":[],\"message\":\"\"}\n"
                    f"pending摘要：{json.dumps(pending_summary, ensure_ascii=False)}\n"
                    f"用户消息：{text or ''}\n"
                    f"被回复消息上下文：{reply_context or '无'}"
                ),
            }],
        }],
        "user": "dingtalk_driver_overtime_pending_action",
        "instructions": "只做司机加班 pending 后续消息 action 分类，只输出 JSON。",
        "stream": False,
        "store": False,
    }
    headers = {"Content-Type": "application/json"}
    if settings.hermes_contact_gateway_token:
        headers["Authorization"] = f"Bearer {settings.hermes_contact_gateway_token}"
    url = f"{settings.hermes_contact_gateway_url.rstrip('/')}/v1/responses"
    try:
        async with httpx.AsyncClient(timeout=20) as client:
            resp = await client.post(url, json=payload, headers=headers)
            resp.raise_for_status()
            result = resp.json()
        raw = _extract_response_text(result)
        match = re.search(r"\{.*\}", raw, flags=re.S)
        data = json.loads(match.group(0) if match else raw)
        if not isinstance(data, dict):
            return {}
        action = str(data.get("action") or "").strip()
        if action not in {"confirm_import", "update_fields", "cancel", "note", "unknown"}:
            return {}
        logger.info("dingtalk: driver overtime pending action=%s text=%r", action, text[:80])
        return data
    except Exception as exc:
        logger.warning("dingtalk: driver overtime pending action LLM failed: %s", exc, exc_info=True)
        return {}


def _parse_date_text(value: Any, default_year: int | None = None) -> str:
    text = str(value or "").strip()
    if not text or "看不清" in text:
        return ""
    text = text.replace("年", "-").replace("月", "-").replace("日", "")
    text = text.replace("/", "-").replace(".", "-")
    match = re.search(r"(20\d{2})-(\d{1,2})-(\d{1,2})", text)
    if match:
        return f"{int(match.group(1)):04d}-{int(match.group(2)):02d}-{int(match.group(3)):02d}"
    match = re.search(r"(\d{1,2})-(\d{1,2})", text)
    if match and default_year:
        return f"{default_year:04d}-{int(match.group(1)):02d}-{int(match.group(2)):02d}"
    return text


def _extract_facility_report_year(markdown: str) -> int | None:
    match = re.search(r"(20\d{2})\s*年", markdown or "")
    if match:
        return int(match.group(1))
    return None


def _parse_facility_duty_rows(markdown: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    default_year = _extract_facility_report_year(markdown) or datetime.now().year
    for raw_line in (markdown or "").splitlines():
        line = raw_line.strip()
        if not line.startswith("|") or line.count("|") < 5:
            continue
        cells = [cell.strip() for cell in line.strip("|").split("|")]
        normalized = [re.sub(r"\s+", "", cell) for cell in cells]
        joined = "".join(normalized)
        if not joined or set(joined) <= {"-", ":", "："}:
            continue
        if "序号" in joined and ("姓名" in joined or "值班" in joined):
            continue
        if not re.fullmatch(r"\d+", normalized[0] or ""):
            continue
        cells = (cells + [""] * 5)[:5]
        rows.append({
            "序号": int(cells[0]),
            "姓名": cells[1],
            "值班日期": _parse_date_text(cells[2], default_year),
            "天数": _parse_number(cells[3]) or 1,
            "备注": cells[4],
        })
    return rows


def _extract_facility_report_period(markdown: str) -> tuple[str, str]:
    text = markdown or ""
    year_match = re.search(r"(20\d{2})\s*年", text)
    default_year = int(year_match.group(1)) if year_match else datetime.now().year
    match = re.search(
        r"(20\d{2})?\s*年?\s*(\d{1,2})\s*月\s*(\d{1,2})\s*日?\s*[-—~至到]+\s*(?:(20\d{2})\s*年)?\s*(\d{1,2})\s*月\s*(\d{1,2})\s*日?",
        text,
    )
    if not match:
        return "", ""
    start_year = int(match.group(1) or default_year)
    end_year = int(match.group(4) or start_year)
    start = f"{start_year:04d}-{int(match.group(2)):02d}-{int(match.group(3)):02d}"
    end = f"{end_year:04d}-{int(match.group(5)):02d}-{int(match.group(6)):02d}"
    return start, end


def _extract_driver_identity(text: str) -> tuple[str, str]:
    value = text or ""
    name = ""
    job_no = ""
    name_match = re.search(r"(?:司机|姓名)[:：\s]*([\u4e00-\u9fff]{2,4})", value)
    if name_match:
        name = name_match.group(1).strip()
        if name in {"姓名", "工号", "图片", "请补", "补充", "核对"}:
            name = ""
    else:
        loose = re.search(r"([\u4e00-\u9fff]{2,4})[，,\s]*(?:工号|编号)", value)
        if loose:
            name = loose.group(1).strip()
    job_match = re.search(r"(?:工号|编号)[:：\s]*([A-Za-z0-9._-]+)", value)
    if job_match:
        job_no = job_match.group(1).strip()
    return name, job_no


def _reply_markdown(handler, incoming_msg, title: str, markdown: str) -> None:
    try:
        handler.reply_markdown(title, markdown, incoming_msg)
    except Exception as e:
        logger.error("dingtalk: reply_markdown failed: %s", e, exc_info=True)
        _reply(handler, incoming_msg, markdown)


async def _maybe_send_driver_overtime_excel(
    handler,
    incoming_msg,
    reply_text: str,
    business_code: str,
    sender_id: str,
    sender_nick: str,
    conv_id: str,
    is_group: bool,
    pending_mode: str = "",
) -> None:
    if business_code != "driver_overtime":
        return
    group_blocks = re.split(r"(?m)^\s*##\s*第\s*(\d+)\s*张\s*$", reply_text or "")
    if len(group_blocks) > 1:
        groups: list[dict[str, Any]] = []
        all_rows: list[dict[str, Any]] = []
        for idx in range(1, len(group_blocks), 2):
            try:
                image_index = int(group_blocks[idx])
            except Exception:
                image_index = len(groups) + 1
            block = group_blocks[idx + 1] if idx + 1 < len(group_blocks) else ""
            block_rows = _parse_driver_overtime_rows(block)
            if not block_rows:
                continue
            driver_name, job_no = _extract_driver_identity(block)
            groups.append({
                "image_index": image_index,
                "rows": block_rows,
                "employee_name": driver_name,
                "employee_id": job_no,
            })
            all_rows.extend(block_rows)
        if groups:
            pending_key = _business_buffer_key(sender_id, conv_id, is_group)
            if pending_mode == "append":
                pending_data = _load_pending_import("driver-overtime", pending_key, _DRIVER_OVERTIME_PENDING)
                if pending_data:
                    appended = _merge_driver_image_groups_into_pending(pending_data, groups)
                    _DRIVER_OVERTIME_PENDING[pending_key] = pending_data
                    _save_pending_import("driver-overtime", pending_key, pending_data)
                    await _maybe_send_driver_overtime_excel_from_image_groups(handler, incoming_msg, pending_key, pending_data)
                    logger.info("dingtalk: appended driver overtime image groups=%s key=%s", appended, pending_key)
                    return
            pending_data = {
                "created_at": time.time(),
                "batch_id": f"driver-overtime-{int(time.time())}-{sender_id or 'user'}",
                "rows": all_rows,
                "image_groups": groups,
                "source_message_id": getattr(incoming_msg, "message_id", "") or "",
                "source_user_id": sender_id or "",
                "source_user_name": sender_nick or "",
                "excel_sent": False,
            }
            _DRIVER_OVERTIME_PENDING[pending_key] = pending_data
            _save_pending_import("driver-overtime", pending_key, pending_data)
            await _maybe_send_driver_overtime_excel_from_image_groups(handler, incoming_msg, pending_key, pending_data)
            return

    rows = _parse_driver_overtime_rows(reply_text)
    if not rows:
        logger.info("dingtalk: no driver overtime table rows parsed; skip excel")
        return
    driver_name, job_no = _extract_driver_identity(reply_text)
    batch_id = f"driver-overtime-{int(time.time())}-{sender_id or 'user'}"
    pending_key = _business_buffer_key(sender_id, conv_id, is_group)
    pending_data = {
        "created_at": time.time(),
        "batch_id": batch_id,
        "rows": rows,
        "employee_name": driver_name,
        "employee_id": job_no,
        "source_message_id": getattr(incoming_msg, "message_id", "") or "",
        "source_user_id": sender_id or "",
        "source_user_name": sender_nick or "",
        "excel_sent": False,
    }
    _DRIVER_OVERTIME_PENDING[pending_key] = pending_data
    _save_pending_import("driver-overtime", pending_key, pending_data)
    if not driver_name:
        _reply(
            handler,
            incoming_msg,
            f"已识别司机加班明细 {len(rows)} 条，但没有识别出司机姓名。请先回复司机是谁；如有工号也一起发，例如：王占杰 999。",
        )
        logger.info("dingtalk: driver overtime staged without driver identity rows=%d", len(rows))
        return
    await _send_driver_overtime_excel_from_pending(handler, incoming_msg, pending_key, pending_data)


async def _maybe_send_driver_overtime_excel_from_image_groups(handler, incoming_msg, pending_key: str, pending_data: dict[str, Any]) -> bool:
    groups = pending_data.get("image_groups") or []
    if not groups:
        return False
    missing = [
        int(group.get("image_index") or idx)
        for idx, group in enumerate(groups, start=1)
        if not str(group.get("employee_name") or "").strip()
    ]
    if missing:
        _reply(
            handler,
            incoming_msg,
            "还缺司机姓名：" + "、".join(f"第{idx}张" for idx in missing) + "。请按“第一张吴馨，第二张刘润博”这种格式补充。",
        )
        return True

    from clawwork.file_exports import export_table_xlsx, safe_export_filename

    sent = 0
    summaries: list[str] = []
    for idx, group in enumerate(groups, start=1):
        rows = group.get("rows") or []
        if not rows:
            continue
        driver_name = str(group.get("employee_name") or "").strip()
        job_no = str(group.get("employee_id") or "").strip()
        result = export_table_xlsx(
            title="司机加班明细",
            columns=_DRIVER_OVERTIME_COLUMNS,
            rows=rows,
            filename_prefix=f"司机加班明细_第{group.get('image_index') or idx}张_{safe_export_filename(driver_name or f'第{idx}张')}",
            metadata={
                "司机": driver_name,
                "工号": job_no,
                "图片序号": group.get("image_index") or idx,
                "生成时间": datetime.now().strftime("%Y-%m-%d %H:%M"),
            },
            numeric_total_columns=["公里数", "加班时长"],
            sheet_name="司机加班明细",
        )
        await _send_dingtalk_file_message(incoming_msg, result.path, pending_key)
        sent += 1
        summaries.append(
            f"第{group.get('image_index') or idx}张 {driver_name}：{len(rows)}条，"
            f"公里数{result.totals.get('公里数', 0.0):g}，加班{result.totals.get('加班时长', 0.0):g}小时"
        )

    pending_data["excel_sent"] = True
    _DRIVER_OVERTIME_PENDING[pending_key] = pending_data
    _save_pending_import("driver-overtime", pending_key, pending_data)
    _reply(
        handler,
        incoming_msg,
        "已按图片分别生成司机加班明细 Excel：\n" + "\n".join(summaries) + "\n核对无误后回复“确认入库”。",
    )
    logger.info("dingtalk: generated driver overtime grouped excel groups=%d files=%d", len(groups), sent)
    return True


async def _send_driver_overtime_combined_excel_from_pending(
    handler,
    incoming_msg,
    pending_key: str,
    pending_data: dict[str, Any],
) -> bool:
    groups = pending_data.get("image_groups") or []
    if not groups:
        return False
    rows: list[dict[str, Any]] = []
    for idx, group in enumerate(groups, start=1):
        image_index = int(group.get("image_index") or idx)
        driver_name = str(group.get("employee_name") or "").strip()
        job_no = str(group.get("employee_id") or "").strip()
        for row in group.get("rows") or []:
            copied = dict(row)
            copied["图片"] = f"第{image_index}张"
            copied["司机"] = driver_name
            copied["工号"] = job_no
            rows.append(copied)
    if not rows:
        return False

    from clawwork.file_exports import export_table_xlsx, safe_export_filename

    columns = ["图片", "司机", "工号"] + _DRIVER_OVERTIME_COLUMNS
    result = export_table_xlsx(
        title="司机加班明细汇总",
        columns=columns,
        rows=rows,
        filename_prefix=f"司机加班明细汇总_{safe_export_filename(pending_data.get('source_user_name') or '司机')}",
        metadata={
            "图片数量": len(groups),
            "生成时间": datetime.now().strftime("%Y-%m-%d %H:%M"),
        },
        numeric_total_columns=["公里数", "加班时长"],
        sheet_name="司机加班汇总",
    )
    await _send_dingtalk_file_message(incoming_msg, result.path, pending_key)
    pending_data["combined_excel_sent"] = True
    _DRIVER_OVERTIME_PENDING[pending_key] = pending_data
    _save_pending_import("driver-overtime", pending_key, pending_data)
    _reply(
        handler,
        incoming_msg,
        f"已生成并发送司机加班汇总 Excel。记录数：{len(rows)}，合计公里数：{result.totals.get('公里数', 0.0):g}，合计加班时长：{result.totals.get('加班时长', 0.0):g}。",
    )
    logger.info("dingtalk: generated combined driver overtime excel groups=%d rows=%d path=%s", len(groups), len(rows), result.path)
    return True


async def _send_driver_overtime_excel_from_pending(handler, incoming_msg, pending_key: str, pending_data: dict[str, Any]) -> bool:
    rows = pending_data.get("rows") or []
    if not rows:
        return False
    try:
        from clawwork.file_exports import export_table_xlsx, safe_export_filename

        driver_name = str(pending_data.get("employee_name") or "")
        job_no = str(pending_data.get("employee_id") or "")
        result = export_table_xlsx(
            title="司机加班明细",
            columns=_DRIVER_OVERTIME_COLUMNS,
            rows=rows,
            filename_prefix=f"司机加班明细_{safe_export_filename(driver_name or pending_data.get('source_user_name') or '司机')}",
            metadata={
                "司机": driver_name,
                "工号": job_no,
                "生成时间": datetime.now().strftime("%Y-%m-%d %H:%M"),
            },
            numeric_total_columns=["公里数", "加班时长"],
            sheet_name="司机加班明细",
        )
        total_km = result.totals.get("公里数", 0.0)
        total_hours = result.totals.get("加班时长", 0.0)
        await _send_dingtalk_file_message(incoming_msg, result.path, pending_key)
        pending_data["excel_sent"] = True
        _DRIVER_OVERTIME_PENDING[pending_key] = pending_data
        _save_pending_import("driver-overtime", pending_key, pending_data)
        _reply(
            handler,
            incoming_msg,
            f"已生成并发送司机加班明细 Excel。记录数：{len(rows)}，合计公里数：{total_km:g}，合计加班时长：{total_hours:g}。核对无误后回复“确认入库”。",
        )
        logger.info(
            "dingtalk: generated and sent driver overtime excel rows=%d path=%s",
            len(rows),
            result.path,
        )
        return True
    except Exception as exc:
        logger.error("dingtalk: generate driver overtime excel failed: %s", exc, exc_info=True)
        _reply(handler, incoming_msg, f"司机加班明细已识别，但 Excel 文件发送失败：{exc}")
        return True


async def _import_pending_driver_overtime(handler, incoming_msg, pending_key: str) -> bool:
    pending = _load_pending_import("driver-overtime", pending_key, _DRIVER_OVERTIME_PENDING)
    if not pending:
        return False
    if time.time() - float(pending.get("created_at") or 0) > 24 * 3600:
        _delete_pending_import("driver-overtime", pending_key, _DRIVER_OVERTIME_PENDING)
        _reply(handler, incoming_msg, "上一份司机加班核对数据已过期，请重新发送截图。")
        return True

    text = ""
    try:
        text = (incoming_msg.text.content if incoming_msg.text else "").strip()
    except Exception:
        text = ""
    updates = _update_driver_overtime_pending_from_text(pending, text)
    updates.extend(_update_driver_identity_pending_from_text(pending, text))
    updates.extend(_update_driver_image_group_identities_from_text(pending, text))
    if updates:
        _DRIVER_OVERTIME_PENDING[pending_key] = pending
        _save_pending_import("driver-overtime", pending_key, pending)

    if pending.get("image_groups"):
        groups = pending.get("image_groups") or []
        missing = [
            int(group.get("image_index") or idx)
            for idx, group in enumerate(groups, start=1)
            if not str(group.get("employee_name") or "").strip()
        ]
        if missing:
            _reply(
                handler,
                incoming_msg,
                "还缺司机姓名：" + "、".join(f"第{idx}张" for idx in missing) + "。请补充后再确认入库。",
            )
            return True
        if not pending.get("excel_sent"):
            await _maybe_send_driver_overtime_excel_from_image_groups(handler, incoming_msg, pending_key, pending)
            return True
        return await _import_pending_driver_overtime_groups(handler, incoming_msg, pending_key, pending)

    rows = pending.get("rows") or []
    importable_rows, skipped_rows = _driver_overtime_importable_rows(rows)
    if not importable_rows:
        _reply(handler, incoming_msg, "司机加班明细没有可入库记录：所有行都没有有效加班时长。")
        return True

    token = os.environ.get("JAGENT_API_TOKEN") or os.environ.get("OFFER_INTERNAL_API_TOKEN") or ""
    url = os.environ.get(
        "JAGENT_DRIVER_OVERTIME_IMPORT_URL",
        "http://127.0.0.1:8000/api/offer/internal/driver-overtime/import",
    )
    payload = {
        "batch_id": pending.get("batch_id") or "",
        "employee_id": pending.get("employee_id") or "",
        "employee_name": pending.get("employee_name") or "",
        "source_message_id": pending.get("source_message_id") or "",
        "source_user_id": pending.get("source_user_id") or "",
        "source_user_name": pending.get("source_user_name") or "",
        "replace_batch": True,
        "rows": [
            {
                "row_no": row.get("序号") or idx,
                "work_date": _parse_date_text(row.get("日期"), datetime.now().year),
                "route_content": row.get("行程内容") or "",
                "kilometers": row.get("公里数") if isinstance(row.get("公里数"), (int, float)) else None,
                "overtime_hours": _positive_number(row.get("加班时长")),
                "remark": row.get("备注") or "",
            }
            for idx, row in enumerate(importable_rows, start=1)
        ],
    }
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        async with httpx.AsyncClient(timeout=20) as client:
            resp = await client.post(url, headers=headers, json=payload)
        if resp.status_code >= 400:
            logger.warning("dingtalk: driver overtime import failed status=%s body=%s", resp.status_code, resp.text[:1000])
            _reply(handler, incoming_msg, f"司机加班入库失败：{resp.text[:1000]}")
            return True
        data = resp.json()
        _delete_pending_import("driver-overtime", pending_key, _DRIVER_OVERTIME_PENDING)
        skipped_text = f"，跳过无加班时长 {len(skipped_rows)} 条" if skipped_rows else ""
        _reply(
            handler,
            incoming_msg,
            f"司机加班明细已入库。批次：{data.get('batch_id')}，记录数：{data.get('inserted')}{skipped_text}。",
        )
        logger.info("dingtalk: driver overtime imported batch=%s inserted=%s", data.get("batch_id"), data.get("inserted"))
        return True
    except Exception as exc:
        logger.error("dingtalk: driver overtime import exception: %s", exc, exc_info=True)
        _reply(handler, incoming_msg, f"司机加班入库失败：{exc}")
        return True


async def _import_pending_driver_overtime_groups(handler, incoming_msg, pending_key: str, pending: dict[str, Any]) -> bool:
    token = os.environ.get("JAGENT_API_TOKEN") or os.environ.get("OFFER_INTERNAL_API_TOKEN") or ""
    url = os.environ.get(
        "JAGENT_DRIVER_OVERTIME_IMPORT_URL",
        "http://127.0.0.1:8000/api/offer/internal/driver-overtime/import",
    )
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    total_inserted = 0
    skipped_total = 0
    imported: list[str] = []
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            for idx, group in enumerate(pending.get("image_groups") or [], start=1):
                rows = group.get("rows") or []
                importable_rows, skipped_rows = _driver_overtime_importable_rows(rows)
                skipped_total += len(skipped_rows)
                if not importable_rows:
                    continue
                image_index = int(group.get("image_index") or idx)
                payload = {
                    "batch_id": f"{pending.get('batch_id') or ''}-img{image_index}",
                    "employee_id": group.get("employee_id") or "",
                    "employee_name": group.get("employee_name") or "",
                    "source_message_id": pending.get("source_message_id") or "",
                    "source_user_id": pending.get("source_user_id") or "",
                    "source_user_name": pending.get("source_user_name") or "",
                    "replace_batch": True,
                    "rows": [
                        {
                            "row_no": row.get("序号") or row_idx,
                            "work_date": _parse_date_text(row.get("日期"), datetime.now().year),
                            "route_content": row.get("行程内容") or "",
                            "kilometers": row.get("公里数") if isinstance(row.get("公里数"), (int, float)) else None,
                            "overtime_hours": _positive_number(row.get("加班时长")),
                            "remark": row.get("备注") or "",
                        }
                        for row_idx, row in enumerate(importable_rows, start=1)
                    ],
                }
                resp = await client.post(url, headers=headers, json=payload)
                if resp.status_code >= 400:
                    logger.warning(
                        "dingtalk: grouped driver overtime import failed image=%s status=%s body=%s",
                        image_index,
                        resp.status_code,
                        resp.text[:1000],
                    )
                    _reply(handler, incoming_msg, f"第{image_index}张司机加班入库失败：{resp.text[:1000]}")
                    return True
                data = resp.json()
                total_inserted += int(data.get("inserted") or 0)
                imported.append(f"第{image_index}张{group.get('employee_name') or ''}:{data.get('inserted')}")
        _delete_pending_import("driver-overtime", pending_key, _DRIVER_OVERTIME_PENDING)
        skipped_text = f"，跳过无加班时长 {skipped_total} 条" if skipped_total else ""
        _reply(
            handler,
            incoming_msg,
            f"司机加班明细已按图片分别入库。{'; '.join(imported)}，合计 {total_inserted} 条{skipped_text}。",
        )
        logger.info("dingtalk: grouped driver overtime imported total=%d groups=%d", total_inserted, len(imported))
        return True
    except Exception as exc:
        logger.error("dingtalk: grouped driver overtime import exception: %s", exc, exc_info=True)
        _reply(handler, incoming_msg, f"司机加班分组入库失败：{exc}")
        return True


async def _merge_recent_excel_files(handler, incoming_msg, key: str, requested_count: int = 3) -> bool:
    files = [
        item for item in _recent_sent_files(key, limit=max(requested_count, 5))
        if str(item.get("path") or "").lower().endswith((".xlsx", ".xlsm"))
    ]
    selected = files[:requested_count]
    if len(selected) < 2:
        _reply(handler, incoming_msg, "最近没有找到可合并的多个 Excel 文件。")
        return True
    try:
        from openpyxl import load_workbook, Workbook
        from openpyxl.styles import Font, PatternFill, Alignment
        from openpyxl.utils import get_column_letter

        out_dir = Path(settings.file_outputs_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        out_path = out_dir / f"合并文档_{int(time.time())}.xlsx"
        out_wb = Workbook()
        out_ws = out_wb.active
        out_ws.title = "合并明细"
        out_row = 1
        for file_idx, item in enumerate(reversed(selected), start=1):
            path = str(item.get("path") or "")
            wb = load_workbook(path, data_only=True)
            ws = wb.active
            max_col = ws.max_column
            out_ws.cell(out_row, 1, Path(path).name)
            out_ws.cell(out_row, 1).font = Font(bold=True, color="FFFFFF")
            out_ws.cell(out_row, 1).fill = PatternFill("solid", fgColor="5B9BD5")
            if max_col > 1:
                out_ws.merge_cells(start_row=out_row, start_column=1, end_row=out_row, end_column=max_col)
            out_row += 1
            for row in ws.iter_rows(values_only=True):
                if not any(value not in (None, "") for value in row):
                    continue
                for col_idx, value in enumerate(row, start=1):
                    out_ws.cell(out_row, col_idx, value)
                out_row += 1
            out_row += 1
        for col_idx in range(1, out_ws.max_column + 1):
            width = 10
            for row in out_ws.iter_rows(min_col=col_idx, max_col=col_idx, values_only=True):
                width = max(width, len(str(row[0] or "")) + 2)
            out_ws.column_dimensions[get_column_letter(col_idx)].width = min(width, 40)
        for row in out_ws.iter_rows():
            for cell in row:
                cell.alignment = Alignment(vertical="center", wrap_text=True)
        out_wb.save(out_path)
        await _send_dingtalk_file_message(incoming_msg, str(out_path), key)
        _reply(handler, incoming_msg, f"已合并最近 {len(selected)} 个 Excel 文件并发回。")
        logger.info("dingtalk: merged recent files count=%d out=%s", len(selected), out_path)
        return True
    except Exception as exc:
        logger.error("dingtalk: merge recent files failed: %s", exc, exc_info=True)
        _reply(handler, incoming_msg, f"合并文档失败：{exc}")
        return True


async def _import_driver_overtime_review_excel(
    handler,
    incoming_msg,
    file_path: str,
    file_name: str,
    sender_id: str,
    sender_nick: str,
    pending_key: str,
) -> bool:
    try:
        rows = _read_driver_overtime_review_workbook(file_path)
    except Exception as exc:
        logger.warning("dingtalk: driver overtime review excel parse failed file=%s err=%s", file_path, exc, exc_info=True)
        _reply(handler, incoming_msg, f"司机加班核对 Excel 解析失败：{exc}")
        return True

    driver_name = ""
    job_no = ""
    pending = _load_pending_import("driver-overtime", pending_key, _DRIVER_OVERTIME_PENDING)
    if pending:
        groups = pending.get("image_groups") or []
        if len(groups) == 1:
            driver_name = str(groups[0].get("employee_name") or "")
            job_no = str(groups[0].get("employee_id") or "")
        else:
            driver_name = str(pending.get("employee_name") or "")
            job_no = str(pending.get("employee_id") or "")
    if not driver_name:
        driver_name, job_no = _read_driver_overtime_review_metadata(file_path)
    if not driver_name:
        driver_name, job_no = _extract_driver_identity_from_filename(file_name)

    importable_rows, skipped_rows = _driver_overtime_importable_rows(rows)
    if not importable_rows:
        _reply(handler, incoming_msg, "司机加班核对 Excel 没有可入库记录：所有行都没有有效加班时长。")
        return True
    if not driver_name:
        _reply(handler, incoming_msg, "司机加班核对 Excel 已收到，但无法确定司机姓名。请在文件名或消息里带司机姓名后重发。")
        return True

    token = os.environ.get("JAGENT_API_TOKEN") or os.environ.get("OFFER_INTERNAL_API_TOKEN") or ""
    url = os.environ.get(
        "JAGENT_DRIVER_OVERTIME_IMPORT_URL",
        "http://127.0.0.1:8000/api/offer/internal/driver-overtime/import",
    )
    payload = {
        "batch_id": f"driver-overtime-review-{int(time.time())}-{sender_id or 'user'}",
        "employee_id": job_no or "",
        "employee_name": driver_name,
        "source_message_id": getattr(incoming_msg, "message_id", "") or "",
        "source_user_id": sender_id or "",
        "source_user_name": sender_nick or "",
        "replace_batch": True,
        "rows": [
            {
                "row_no": row.get("序号") or idx,
                "work_date": _parse_date_text(row.get("日期"), datetime.now().year),
                "route_content": row.get("行程内容") or "",
                "kilometers": row.get("公里数") if isinstance(row.get("公里数"), (int, float)) else None,
                "overtime_hours": _positive_number(row.get("加班时长")),
                "remark": row.get("备注") or "",
            }
            for idx, row in enumerate(importable_rows, start=1)
        ],
    }
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            resp = await client.post(url, headers=headers, json=payload)
        if resp.status_code >= 400:
            logger.warning("dingtalk: driver overtime review excel import failed status=%s body=%s", resp.status_code, resp.text[:1000])
            _reply(handler, incoming_msg, f"司机加班核对 Excel 入库失败：{resp.text[:1000]}")
            return True
        data = resp.json()
        _delete_pending_import("driver-overtime", pending_key, _DRIVER_OVERTIME_PENDING)
        skipped_text = f"，跳过无加班时长 {len(skipped_rows)} 条" if skipped_rows else ""
        _reply(
            handler,
            incoming_msg,
            f"司机加班核对 Excel 已直接入库。司机：{driver_name}，记录数：{data.get('inserted')}{skipped_text}。",
        )
        logger.info("dingtalk: driver overtime review excel imported file=%s inserted=%s", file_name, data.get("inserted"))
        return True
    except Exception as exc:
        logger.error("dingtalk: driver overtime review excel import exception: %s", exc, exc_info=True)
        _reply(handler, incoming_msg, f"司机加班核对 Excel 入库失败：{exc}")
        return True


async def _maybe_send_facility_duty_excel(
    handler,
    incoming_msg,
    reply_text: str,
    business_code: str,
    sender_id: str,
    sender_nick: str,
    conv_id: str,
    is_group: bool,
) -> None:
    if business_code != "facility_duty_report":
        return
    rows = _parse_facility_duty_rows(reply_text)
    if not rows:
        logger.info("dingtalk: no facility duty table rows parsed; skip excel")
        return
    try:
        from clawwork.file_exports import export_table_xlsx, safe_export_filename

        report_start, report_end = _extract_facility_report_period(reply_text)
        batch_id = f"facility-duty-{int(time.time())}-{sender_id or 'user'}"
        result = export_table_xlsx(
            title="厂务值班报表核对",
            columns=_FACILITY_DUTY_COLUMNS,
            rows=rows,
            filename_prefix=f"厂务值班报表_{safe_export_filename(sender_nick or sender_id or 'HR')}",
            metadata={
                "报表开始日期": report_start,
                "报表结束日期": report_end,
                "批次": batch_id,
                "生成时间": datetime.now().strftime("%Y-%m-%d %H:%M"),
            },
            numeric_total_columns=["天数"],
            sheet_name="厂务值班",
        )
        pending_key = _business_buffer_key(sender_id, conv_id, is_group)
        pending_data = {
            "created_at": time.time(),
            "batch_id": batch_id,
            "rows": rows,
            "report_start_date": report_start,
            "report_end_date": report_end,
            "source_message_id": getattr(incoming_msg, "message_id", "") or "",
            "source_user_id": sender_id or "",
            "source_user_name": sender_nick or "",
        }
        _FACILITY_DUTY_PENDING[pending_key] = pending_data
        _save_pending_import("facility-duty", pending_key, pending_data)
        await _send_dingtalk_file_message(incoming_msg, result.path, pending_key)
        total_days = result.totals.get("天数", 0.0)
        _reply(
            handler,
            incoming_msg,
            f"已生成并发送厂务值班核对 Excel。记录数：{len(rows)}，合计天数：{total_days:g}。核对无误后回复“确认入库”。",
        )
        logger.info(
            "dingtalk: generated facility duty excel rows=%d batch=%s path=%s",
            len(rows),
            batch_id,
            result.path,
        )
    except Exception as exc:
        logger.error("dingtalk: generate facility duty excel failed: %s", exc, exc_info=True)
        _reply(handler, incoming_msg, f"厂务值班明细已识别，但 Excel 文件发送失败：{exc}")


async def _import_pending_facility_duty(handler, incoming_msg, pending_key: str) -> bool:
    pending = _load_pending_import("facility-duty", pending_key, _FACILITY_DUTY_PENDING)
    if not pending:
        return False
    if time.time() - float(pending.get("created_at") or 0) > 24 * 3600:
        _delete_pending_import("facility-duty", pending_key, _FACILITY_DUTY_PENDING)
        _reply(handler, incoming_msg, "上一份厂务值班核对数据已过期，请重新发送报表。")
        return True

    token = os.environ.get("JAGENT_API_TOKEN") or os.environ.get("OFFER_INTERNAL_API_TOKEN") or ""
    url = os.environ.get(
        "JAGENT_FACILITY_DUTY_IMPORT_URL",
        "http://127.0.0.1:8000/api/offer/internal/facility-duty/import",
    )
    payload = {
        "batch_id": pending.get("batch_id") or "",
        "report_start_date": pending.get("report_start_date") or None,
        "report_end_date": pending.get("report_end_date") or None,
        "source_message_id": pending.get("source_message_id") or "",
        "source_user_id": pending.get("source_user_id") or "",
        "source_user_name": pending.get("source_user_name") or "",
        "replace_batch": True,
        "rows": [
            {
                "employee_name": row.get("姓名") or "",
                "duty_date": row.get("值班日期") or "",
                "hours": row.get("天数") or 1,
                "remark": row.get("备注") or "",
            }
            for row in pending.get("rows") or []
        ],
    }
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        async with httpx.AsyncClient(timeout=20) as client:
            resp = await client.post(url, headers=headers, json=payload)
        if resp.status_code >= 400:
            logger.warning("dingtalk: facility duty import failed status=%s body=%s", resp.status_code, resp.text[:1000])
            _reply(handler, incoming_msg, f"厂务值班入库失败：{resp.text[:1000]}")
            return True
        data = resp.json()
        _delete_pending_import("facility-duty", pending_key, _FACILITY_DUTY_PENDING)
        _reply(
            handler,
            incoming_msg,
            f"厂务值班已入库。批次：{data.get('batch_id')}，记录数：{data.get('inserted')}。",
        )
        logger.info("dingtalk: facility duty imported batch=%s inserted=%s", data.get("batch_id"), data.get("inserted"))
        return True
    except Exception as exc:
        logger.error("dingtalk: facility duty import exception: %s", exc, exc_info=True)
        _reply(handler, incoming_msg, f"厂务值班入库失败：{exc}")
        return True


def _looks_like_communication_allowance_file(file_name: str) -> bool:
    value = (file_name or "").lower()
    return any(keyword in value for keyword in ("手机费", "通讯费", "通信费", "电话报销", "话费"))


async def _parse_communication_allowance_file(file_path: str, file_name: str) -> dict[str, Any]:
    token = os.environ.get("JAGENT_API_TOKEN") or os.environ.get("OFFER_INTERNAL_API_TOKEN") or ""
    url = os.environ.get(
        "JAGENT_COMMUNICATION_ALLOWANCE_PARSE_URL",
        "http://127.0.0.1:8000/api/offer/internal/communication-allowance/parse",
    )
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    with open(file_path, "rb") as f:
        files = {"file": (file_name, f, "application/vnd.ms-excel")}
        async with httpx.AsyncClient(timeout=90) as client:
            resp = await client.post(url, headers=headers, files=files)
    if resp.status_code >= 400:
        raise RuntimeError(resp.text[:1000])
    return resp.json()


async def _parse_communication_allowance_ocr_rows(rows: list[dict[str, Any]], title: str = "", pay_date: str = "") -> dict[str, Any]:
    token = os.environ.get("JAGENT_API_TOKEN") or os.environ.get("OFFER_INTERNAL_API_TOKEN") or ""
    url = os.environ.get(
        "JAGENT_COMMUNICATION_ALLOWANCE_PARSE_ROWS_URL",
        "http://127.0.0.1:8000/api/offer/internal/communication-allowance/parse-rows",
    )
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    async with httpx.AsyncClient(timeout=90) as client:
        resp = await client.post(
            url,
            headers=headers,
            json={
                "rows": rows,
                "title": title or "",
                "pay_date": pay_date or "",
                "sheet_name": "截图识别",
            },
        )
    if resp.status_code >= 400:
        raise RuntimeError(resp.text[:1000])
    return resp.json()


async def _stage_communication_allowance_pending(
    handler,
    incoming_msg,
    pending_key: str,
    sender_id: str,
    sender_nick: str,
    parsed: dict[str, Any],
    source_label: str,
) -> bool:
    if parsed.get("errors"):
        preview = "\n".join(str(item) for item in (parsed.get("errors") or [])[:8])
        _reply(handler, incoming_msg, f"手机通讯费解析有未匹配员工，暂不入库：\n{preview}")
        return True
    rows = []
    for idx, row in enumerate(parsed.get("rows") or [], start=1):
        rows.append({
            "序号": idx,
            "部门": row.get("department") or "",
            "姓名": row.get("employee_name") or "",
            "工号": row.get("employee_id") or "",
            "话费标准": row.get("standard_amount"),
            "本月计入工资金额": row.get("amount"),
            "备注": row.get("remark") or "",
        })
    if not rows:
        _reply(handler, incoming_msg, "手机通讯费没有解析到可导入记录。")
        return True

    from clawwork.file_exports import export_table_xlsx, safe_export_filename

    batch_id = f"communication-allowance-{int(time.time())}-{sender_id or 'user'}"
    result = export_table_xlsx(
        title="手机通讯费核对",
        columns=_COMMUNICATION_ALLOWANCE_COLUMNS,
        rows=rows,
        filename_prefix=f"手机通讯费核对_{safe_export_filename(str(parsed.get('sheet_name') or source_label or '当前财月'))}",
        metadata={
            "财月": f"{parsed.get('fiscal_year')}-{int(parsed.get('fiscal_month')):02d}",
            "发薪日期": parsed.get("pay_date") or "",
            "来源": source_label,
            "批次": batch_id,
        },
        numeric_total_columns=["本月计入工资金额"],
        sheet_name="手机通讯费",
    )
    pending_data = {
        "created_at": time.time(),
        "batch_id": batch_id,
        "parsed": parsed,
        "source_message_id": getattr(incoming_msg, "message_id", "") or "",
        "source_user_id": sender_id or "",
        "source_user_name": sender_nick or "",
    }
    _COMMUNICATION_ALLOWANCE_PENDING[pending_key] = pending_data
    _save_pending_import("communication-allowance", pending_key, pending_data)
    await _send_dingtalk_file_message(incoming_msg, result.path, pending_key)
    _reply(
        handler,
        incoming_msg,
        (
            f"已识别手机通讯费{source_label}，"
            f"财月：{parsed.get('fiscal_year')}-{int(parsed.get('fiscal_month')):02d}，"
            f"记录数：{len(rows)}，合计：{parsed.get('total_amount')}。"
            "已发送核对 Excel，确认无误后回复“确认入库”。"
        ),
    )
    logger.info("dingtalk: communication allowance staged rows=%d source=%s", len(rows), source_label)
    return True


async def _maybe_handle_communication_allowance_file(handler, incoming_msg, pending_key: str, sender_id: str, sender_nick: str, files: list[dict]) -> bool:
    target = None
    for item in files:
        file_name = str(item.get("file_name") or "")
        file_path = str(item.get("path") or "")
        if file_path and _looks_like_communication_allowance_file(file_name):
            target = item
            break
    if not target:
        return False
    file_name = str(target.get("file_name") or Path(str(target.get("path") or "")).name)
    file_path = str(target.get("path") or "")
    if not Path(file_path).exists():
        _reply(handler, incoming_msg, f"手机通讯费文件不存在：{file_path}")
        return True
    try:
        parsed = await _parse_communication_allowance_file(file_path, file_name)
        await _stage_communication_allowance_pending(
            handler,
            incoming_msg,
            pending_key,
            sender_id,
            sender_nick,
            parsed,
            f"文档：{file_name}",
        )
        logger.info("dingtalk: communication allowance parsed rows=%d file=%s", len(parsed.get("rows") or []), file_name)
        return True
    except Exception as exc:
        logger.error("dingtalk: communication allowance parse failed: %s", exc, exc_info=True)
        _reply(handler, incoming_msg, f"手机通讯费文档解析失败：{exc}")
        return True


async def _classify_communication_allowance_pending_action(
    text: str,
    pending: dict[str, Any],
    reply_context: str = "",
) -> dict[str, Any]:
    if _looks_like_confirm(text):
        return {"action": "confirm_import"}
    if not settings.hermes_contact_gateway_url:
        return {}
    parsed = pending.get("parsed") or {}
    payload = {
        "input": [{
            "role": "user",
            "content": [{
                "type": "input_text",
                "text": (
                    "你是手机通讯费文档 pending 状态下的后续消息分类器。只输出 JSON。\n"
                    "action 只能是：confirm_import, cancel, note, unknown。\n"
                    "confirm_import：用户明确确认入库、导入、写入。\n"
                    "cancel：用户明确取消。\n"
                    "note：用户说明无误、先不改、看过了但未明确入库。\n"
                    "unknown：其他。\n"
                    "输出格式：{\"action\":\"confirm_import|cancel|note|unknown\",\"message\":\"\"}\n"
                    f"pending摘要：财月{parsed.get('fiscal_year')}-{int(parsed.get('fiscal_month') or 0):02d}，"
                    f"工作表{parsed.get('sheet_name')}，记录数{len(parsed.get('rows') or [])}，合计{parsed.get('total_amount')}。\n"
                    f"用户消息：{text or ''}\n"
                    f"被回复消息上下文：{reply_context or '无'}"
                ),
            }],
        }],
        "user": "dingtalk_communication_allowance_pending_action",
        "instructions": "只做手机通讯费 pending 后续消息 action 分类，只输出 JSON。",
        "stream": False,
        "store": False,
    }
    headers = {"Content-Type": "application/json"}
    if settings.hermes_contact_gateway_token:
        headers["Authorization"] = f"Bearer {settings.hermes_contact_gateway_token}"
    url = f"{settings.hermes_contact_gateway_url.rstrip('/')}/v1/responses"
    try:
        async with httpx.AsyncClient(timeout=20) as client:
            resp = await client.post(url, json=payload, headers=headers)
            resp.raise_for_status()
            result = resp.json()
        raw = _extract_response_text(result)
        match = re.search(r"\{.*\}", raw, flags=re.S)
        data = json.loads(match.group(0) if match else raw)
        action = str(data.get("action") or "").strip()
        if action in {"confirm_import", "cancel", "note", "unknown"}:
            return data
    except Exception as exc:
        logger.warning("dingtalk: communication allowance action LLM failed: %s", exc, exc_info=True)
    return {}


async def _import_pending_communication_allowance(handler, incoming_msg, pending_key: str) -> bool:
    pending = _load_pending_import("communication-allowance", pending_key, _COMMUNICATION_ALLOWANCE_PENDING)
    if not pending:
        return False
    if time.time() - float(pending.get("created_at") or 0) > 24 * 3600:
        _delete_pending_import("communication-allowance", pending_key, _COMMUNICATION_ALLOWANCE_PENDING)
        _reply(handler, incoming_msg, "上一份手机通讯费核对数据已过期，请重新发送文件。")
        return True
    token = os.environ.get("JAGENT_API_TOKEN") or os.environ.get("OFFER_INTERNAL_API_TOKEN") or ""
    url = os.environ.get(
        "JAGENT_COMMUNICATION_ALLOWANCE_IMPORT_URL",
        "http://127.0.0.1:8000/api/offer/internal/communication-allowance/import",
    )
    payload = {
        "batch_id": pending.get("batch_id") or "",
        "parsed": pending.get("parsed") or {},
        "source_message_id": pending.get("source_message_id") or "",
        "source_user_id": pending.get("source_user_id") or "",
        "source_user_name": pending.get("source_user_name") or "",
    }
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            resp = await client.post(url, headers=headers, json=payload)
        if resp.status_code >= 400:
            _reply(handler, incoming_msg, f"手机通讯费入库失败：{resp.text[:1000]}")
            return True
        data = resp.json()
        _delete_pending_import("communication-allowance", pending_key, _COMMUNICATION_ALLOWANCE_PENDING)
        _reply(
            handler,
            incoming_msg,
            f"手机通讯费已入库。财月：{data.get('fiscal_year')}-{int(data.get('fiscal_month')):02d}，记录数：{data.get('inserted')}，合计：{data.get('total_amount')}。",
        )
        return True
    except Exception as exc:
        logger.error("dingtalk: communication allowance import failed: %s", exc, exc_info=True)
        _reply(handler, incoming_msg, f"手机通讯费入库失败：{exc}")
        return True


async def _confirm_pending_cs_schedule_if_needed(handler, incoming_msg, conv_id: str, text: str) -> bool:
    pending = _CS_SCHEDULE_PENDING_BY_GROUP.get(conv_id)
    if not pending:
        return False
    if time.time() - float(pending.get("created_at") or 0) > 24 * 3600:
        _CS_SCHEDULE_PENDING_BY_GROUP.pop(conv_id, None)
        return False

    confirmed = _looks_like_confirm(text)
    if not confirmed:
        confirmed = await _classify_confirm_with_llm(text)
    if not confirmed:
        return False

    token = os.environ.get("JAGENT_API_TOKEN") or os.environ.get("OFFER_INTERNAL_API_TOKEN") or ""
    url = os.environ.get(
        "JAGENT_CS_SCHEDULE_IMPORT_URL",
        "http://127.0.0.1:8000/api/offer/internal/cs-schedule/import",
    )
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    file_path = str(pending.get("file_path") or "")
    file_name = str(pending.get("file_name") or Path(file_path).name)
    data = {
        "default_year": str(int(pending.get("year") or datetime.now().year)),
        "default_month": str(int(pending.get("month") or 0)),
        "department_label": str(pending.get("department_label") or "客服"),
        "dry_run": "false",
    }
    try:
        path = Path(file_path)
        if not path.is_file():
            _reply(handler, incoming_msg, f"客服排班确认导入失败：文件不存在 {file_path}")
            return True
        with path.open("rb") as f:
            files = {"file": (file_name, f, "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")}
            async with httpx.AsyncClient(timeout=90) as client:
                resp = await client.post(url, headers=headers, data=data, files=files)
        if resp.status_code >= 400:
            logger.warning("dingtalk: cs schedule confirm import failed status=%s body=%s", resp.status_code, resp.text[:1000])
            _reply(handler, incoming_msg, f"客服排班导入失败：{resp.text[:1000]}")
            return True
        result = resp.json()
        _CS_SCHEDULE_PENDING_BY_GROUP.pop(conv_id, None)
        _reply(
            handler,
            incoming_msg,
            (
                f"客服排班已导入。批次：{result.get('batch_id')}，"
                f"写入 {result.get('written_count', 0)} 条，删除旧记录 {result.get('deleted_count', 0)} 条。"
            ),
        )
        logger.info("dingtalk: cs schedule confirmed import batch=%s result=%s", result.get("batch_id"), result)
        return True
    except Exception as exc:
        logger.error("dingtalk: cs schedule confirm import exception: %s", exc, exc_info=True)
        _reply(handler, incoming_msg, f"客服排班导入失败：{exc}")
        return True


async def _classify_image_business_with_llm(text: str, image_paths: list[str]) -> tuple[str, str]:
    """LLM fallback for image business type. Rule matching must run first."""
    if not image_paths or not settings.hermes_contact_gateway_url:
        return "", ""

    content: list[dict[str, Any]] = [{
        "type": "input_text",
        "text": (
            "你只负责判断这张截图属于哪个业务类型。\n"
            "可选业务类型：\n"
            "1. driver_overtime = 司机加班截图，通常是司机加班统计、车辆/司机行程、加班时长、公里数等。\n"
            "2. facility_duty_report = 厂务值班报表，通常是厂务/值班/巡检/维修/设备设施相关报表。\n"
            "3. communication_allowance = 通讯补贴/手机通讯费/电话报销截图，通常有部门、姓名、话费标准、本月计入工资金额等列。\n"
            "如果无法判断，返回 unknown。\n"
            "必须只返回 JSON，不要解释。格式："
            "{\"business_code\":\"driver_overtime|facility_duty_report|communication_allowance|unknown\",\"confidence\":0.0}\n"
            f"用户补充文字：{text or ''}"
        ),
    }]
    skipped: list[str] = []
    for path in image_paths[:2]:
        try:
            content.append({"type": "input_image", "image_url": _image_file_to_data_url(path)})
        except Exception as exc:
            skipped.append(f"{path}: {exc}")
    if len(content) == 1:
        logger.warning("dingtalk: image business LLM classify skipped all images: %s", skipped[:3])
        return "", ""

    payload = {
        "input": [{"role": "user", "content": content}],
        "user": "dingtalk_image_business_classifier",
        "instructions": "只做图片业务类型分类，只输出 JSON。",
        "stream": False,
        "store": False,
    }
    headers = {"Content-Type": "application/json"}
    if settings.hermes_contact_gateway_token:
        headers["Authorization"] = f"Bearer {settings.hermes_contact_gateway_token}"
    url = f"{settings.hermes_contact_gateway_url.rstrip('/')}/v1/responses"
    try:
        async with httpx.AsyncClient(timeout=90) as client:
            resp = await client.post(url, json=payload, headers=headers)
            resp.raise_for_status()
            result = resp.json()
        raw = _extract_response_text(result)
        match = re.search(r"\{.*\}", raw, flags=re.S)
        data = json.loads(match.group(0) if match else raw)
        code = str(data.get("business_code") or "").strip()
        confidence = float(data.get("confidence") or 0)
        if code in {"driver_overtime", "facility_duty_report", "communication_allowance"} and confidence >= 0.45:
            label = _business_label_for_code(code)
            logger.info("dingtalk: image business LLM classified code=%s confidence=%s", code, confidence)
            return label, code
        logger.info("dingtalk: image business LLM returned unknown raw=%s", raw[:500])
    except Exception as exc:
        logger.warning("dingtalk: image business LLM classify failed: %s", exc, exc_info=True)
    return "", ""


async def _classify_new_image_pending_intent(text: str, pending_labels: list[str]) -> str:
    """Classify whether newly uploaded images should append to or replace existing pending."""
    value = (text or "").strip()
    if not pending_labels:
        return "new"
    if not settings.hermes_contact_gateway_url:
        return "ask"
    payload = {
        "input": [{
            "role": "user",
            "content": [{
                "type": "input_text",
                "text": (
                    "你只负责判断用户新发图片和已有待确认任务的关系，只输出 JSON。\n"
                    "intent 只能是 append, replace, ask。\n"
                    "append：用户表达合并、追加、一起算、接着上次、还有几张、补几张、把之前和现在放一起。\n"
                    "replace：用户表达重新来、作废之前、用这批、新的一批、不要之前、覆盖之前。\n"
                    "ask：用户没有说明新图片与旧任务关系，或意图不明确。\n"
                    "不要根据业务内容猜测。\n"
                    "输出格式：{\"intent\":\"append|replace|ask\",\"reason\":\"\"}\n"
                    f"已有待确认任务：{', '.join(pending_labels)}\n"
                    f"用户消息：{value or '无文字，仅新上传图片'}"
                ),
            }],
        }],
        "user": "dingtalk_new_image_pending_intent",
        "instructions": "只做新图片与旧 pending 关系分类，只输出 JSON。",
        "stream": False,
        "store": False,
    }
    headers = {"Content-Type": "application/json"}
    if settings.hermes_contact_gateway_token:
        headers["Authorization"] = f"Bearer {settings.hermes_contact_gateway_token}"
    url = f"{settings.hermes_contact_gateway_url.rstrip('/')}/v1/responses"
    try:
        async with httpx.AsyncClient(timeout=20) as client:
            resp = await client.post(url, json=payload, headers=headers)
            resp.raise_for_status()
            result = resp.json()
        raw = _extract_response_text(result)
        match = re.search(r"\{.*\}", raw, flags=re.S)
        data = json.loads(match.group(0) if match else raw)
        intent = str(data.get("intent") or "").strip()
        if intent in {"append", "replace", "ask"}:
            logger.info("dingtalk: new image pending intent=%s labels=%s text=%r", intent, pending_labels, value[:80])
            return intent
    except Exception as exc:
        logger.warning("dingtalk: new image pending intent LLM failed: %s", exc, exc_info=True)
    return "ask"


async def _classify_uploaded_file_intent(text: str, files: list[dict[str, Any]], pending_labels: list[str]) -> str:
    if not files:
        return "unknown"
    file_summary = [
        {
            "file_name": str(item.get("file_name") or ""),
            "path": str(item.get("path") or ""),
        }
        for item in files[:5]
    ]
    if not settings.hermes_contact_gateway_url:
        return "unknown"
    payload = {
        "input": [{
            "role": "user",
            "content": [{
                "type": "input_text",
                "text": (
                    "你只负责判断钉钉上传文件下一步应该走哪个业务动作，只输出 JSON。\n"
                    "intent 只能是：driver_overtime_review_import, communication_allowance_parse, cs_schedule, unknown。\n"
                    "driver_overtime_review_import：HR 回传已核对/修改完成的司机加班明细 Excel，应直接解析 Excel 并入库。\n"
                    "communication_allowance_parse：手机通讯费/电话报销/通讯补贴 Excel，应解析生成核对或入库流程。\n"
                    "cs_schedule：客服排班/班表文件。\n"
                    "unknown：其他文件或无法判断。\n"
                    "输出格式：{\"intent\":\"driver_overtime_review_import|communication_allowance_parse|cs_schedule|unknown\",\"reason\":\"\"}\n"
                    f"已有待确认任务：{', '.join(pending_labels) or '无'}\n"
                    f"用户消息：{text or '无'}\n"
                    f"文件：{json.dumps(file_summary, ensure_ascii=False)}"
                ),
            }],
        }],
        "user": "dingtalk_uploaded_file_intent",
        "instructions": "只做上传文件业务路由分类，只输出 JSON。",
        "stream": False,
        "store": False,
    }
    headers = {"Content-Type": "application/json"}
    if settings.hermes_contact_gateway_token:
        headers["Authorization"] = f"Bearer {settings.hermes_contact_gateway_token}"
    url = f"{settings.hermes_contact_gateway_url.rstrip('/')}/v1/responses"
    try:
        async with httpx.AsyncClient(timeout=20) as client:
            resp = await client.post(url, json=payload, headers=headers)
            resp.raise_for_status()
            result = resp.json()
        raw = _extract_response_text(result)
        match = re.search(r"\{.*\}", raw, flags=re.S)
        data = json.loads(match.group(0) if match else raw)
        intent = str(data.get("intent") or "").strip()
        if intent in {"driver_overtime_review_import", "communication_allowance_parse", "cs_schedule", "unknown"}:
            logger.info("dingtalk: uploaded file intent=%s files=%s text=%r", intent, file_summary, (text or "")[:80])
            return intent
    except Exception as exc:
        logger.warning("dingtalk: uploaded file intent LLM failed: %s", exc, exc_info=True)
    return "unknown"


async def _classify_route_intent(
    text: str,
    pending_labels: list[str],
    recent_files: list[dict[str, Any]],
    has_files: bool,
    has_images: bool,
) -> str:
    if not settings.hermes_contact_gateway_url:
        return "route_unavailable"
    recent_summary = [
        {
            "file_name": item.get("file_name") or Path(str(item.get("path") or "")).name,
            "path": item.get("path") or "",
        }
        for item in recent_files[:5]
    ]
    payload = {
        "input": [{
            "role": "user",
            "content": [{
                "type": "input_text",
                "text": (
                    "你是钉钉消息的总路由器，判断下一步动作，只输出 JSON。\n"
                    "intent 只能是：merge_recent_files, continue_pending, new_file_business, new_image_business, normal_chat。\n"
                    "merge_recent_files：用户要把刚才/之前/这几个/三个文档、文件、Excel 合并成一个。\n"
                    "continue_pending：用户是在确认、取消、补充当前待确认业务。\n"
                    "new_file_business：本条消息带新文件，需要按文件业务处理。\n"
                    "new_image_business：本条消息带新图片，需要按图片业务处理。\n"
                    "normal_chat：普通聊天或无法确定。\n"
                    "不要因为存在 pending 就默认 continue_pending；优先尊重用户当前文字意图。\n"
                    "输出格式：{\"intent\":\"merge_recent_files|continue_pending|new_file_business|new_image_business|normal_chat\",\"reason\":\"\"}\n"
                    f"用户消息：{text or '无'}\n"
                    f"当前有新文件：{has_files}；当前有新图片：{has_images}\n"
                    f"已有 pending：{', '.join(pending_labels) or '无'}\n"
                    f"最近发送文件：{json.dumps(recent_summary, ensure_ascii=False)}"
                ),
            }],
        }],
        "user": "dingtalk_route_intent",
        "instructions": "只做钉钉消息总路由分类，只输出 JSON。",
        "stream": False,
        "store": False,
    }
    headers = {"Content-Type": "application/json"}
    if settings.hermes_contact_gateway_token:
        headers["Authorization"] = f"Bearer {settings.hermes_contact_gateway_token}"
    url = f"{settings.hermes_contact_gateway_url.rstrip('/')}/v1/responses"
    try:
        async with httpx.AsyncClient(timeout=20) as client:
            resp = await client.post(url, json=payload, headers=headers)
            resp.raise_for_status()
            result = resp.json()
        raw = _extract_response_text(result)
        match = re.search(r"\{.*\}", raw, flags=re.S)
        data = json.loads(match.group(0) if match else raw)
        intent = str(data.get("intent") or "").strip()
        if intent in {"merge_recent_files", "continue_pending", "new_file_business", "new_image_business", "normal_chat"}:
            logger.info("dingtalk: route intent=%s text=%r pending=%s recent_files=%d", intent, (text or "")[:80], pending_labels, len(recent_files))
            return intent
    except Exception as exc:
        logger.warning("dingtalk: route intent LLM failed: %s", exc, exc_info=True)
    return "route_unavailable"


def _build_dingtalk_skill_state(key: str, has_pending_images: bool, recent_files: list[dict[str, Any]]) -> dict[str, Any]:
    state: dict[str, Any] = {
        "pending_images": {"count": 0},
        "driver_overtime": None,
        "facility_duty": None,
        "communication_allowance": None,
        "recent_files": [
            {
                "file_name": item.get("file_name") or Path(str(item.get("path") or "")).name,
                "path": item.get("path") or "",
            }
            for item in recent_files[:5]
        ],
    }
    image_buf = _IMAGE_BUSINESS_BUFFERS.get(key)
    if has_pending_images and image_buf:
        state["pending_images"] = {"count": len(image_buf.get("paths") or [])}
        return state

    driver = _load_pending_import("driver-overtime", key, _DRIVER_OVERTIME_PENDING)
    if driver:
        groups = driver.get("image_groups") or []
        importable, skipped = _driver_overtime_importable_rows(driver.get("rows") or [])
        missing_drivers = [
            int(group.get("image_index") or idx)
            for idx, group in enumerate(groups, start=1)
            if not str(group.get("employee_name") or "").strip()
        ]
        state["driver_overtime"] = {
            "rows": len(driver.get("rows") or []),
            "importable_rows": len(importable),
            "skipped_rows": len(skipped),
            "image_groups": len(groups),
            "missing_driver_image_indexes": missing_drivers,
            "excel_sent": bool(driver.get("excel_sent")),
            "combined_excel_sent": bool(driver.get("combined_excel_sent")),
            "created_at": float(driver.get("created_at") or 0),
        }

    facility = _load_pending_import("facility-duty", key, _FACILITY_DUTY_PENDING)
    if facility:
        state["facility_duty"] = {
            "rows": len(facility.get("rows") or []),
            "report_start_date": facility.get("report_start_date") or "",
            "report_end_date": facility.get("report_end_date") or "",
            "created_at": float(facility.get("created_at") or 0),
        }

    communication = _load_pending_import("communication-allowance", key, _COMMUNICATION_ALLOWANCE_PENDING)
    if communication:
        parsed = communication.get("parsed") or {}
        state["communication_allowance"] = {
            "rows": len(parsed.get("rows") or []),
            "fiscal_year": parsed.get("fiscal_year"),
            "fiscal_month": parsed.get("fiscal_month"),
            "sheet_name": parsed.get("sheet_name") or "",
            "total_amount": parsed.get("total_amount"),
            "created_at": float(communication.get("created_at") or 0),
        }
    return state


def _fallback_dingtalk_skill_action(text: str, skill_state: dict[str, Any], route_intent: str = "") -> str:
    value = (text or "").strip()
    if not value:
        return "normal_chat"
    if _wants_single_excel(value) and skill_state.get("driver_overtime"):
        return "driver_overtime_generate_combined_excel"
    if "取消" in value or "作废" in value:
        candidates = [
            ("communication_allowance_cancel", skill_state.get("communication_allowance")),
            ("driver_overtime_cancel", skill_state.get("driver_overtime")),
            ("facility_duty_cancel", skill_state.get("facility_duty")),
        ]
    elif _looks_like_confirm(value):
        candidates = [
            ("communication_allowance_confirm_import", skill_state.get("communication_allowance")),
            ("driver_overtime_confirm_import", skill_state.get("driver_overtime")),
            ("facility_duty_confirm_import", skill_state.get("facility_duty")),
        ]
    else:
        return "merge_recent_files" if route_intent == "merge_recent_files" else "normal_chat"

    available = [
        (action, state)
        for action, state in candidates
        if isinstance(state, dict) and state
    ]
    if not available:
        return "normal_chat"
    available.sort(key=lambda item: float(item[1].get("created_at") or 0), reverse=True)
    return available[0][0]


def _looks_like_business_action(text: str) -> bool:
    value = re.sub(r"\s+", "", text or "")
    if not value:
        return False
    if _looks_like_confirm(value) or _wants_single_excel(value):
        return True
    return any(
        keyword in value
        for keyword in (
            "入库",
            "导入",
            "写入",
            "生成",
            "合成",
            "合并",
            "汇总",
            "取消",
            "作废",
            "重新识别",
            "重新生成",
            "改成",
            "修改",
            "第",
        )
    )


async def _classify_dingtalk_skill_action(
    text: str,
    skill_state: dict[str, Any],
    has_files: bool,
    has_images: bool,
    reply_context: str = "",
) -> dict[str, Any]:
    if not settings.hermes_contact_gateway_url:
        return {"action": "unknown", "reason": "route unavailable"}
    payload = {
        "input": [{
            "role": "user",
            "content": [{
                "type": "input_text",
                "text": (
                    "你是钉钉 Agent 的 skill 调度器，只决定下一步调用哪个 skill，输出 JSON，不要解释。\n"
                    "pending 只是可用状态，不是拦截理由；如果用户当前消息不像在继续 pending，就输出 normal_chat。\n"
                    "如果本条消息带新文件或新图片，应优先尊重新文件/新图片，不要因为旧 pending 截获。\n"
                    "action 只能是：\n"
                    "- driver_overtime_generate_combined_excel：用户要把刚才司机加班多张图/多份明细合成一个 Excel。\n"
                    "- driver_overtime_confirm_import：用户明确确认/导入/入库司机加班。\n"
                    "- driver_overtime_update_fields：用户补司机姓名/工号/图片对应司机/某行公里数或加班时长。\n"
                    "- driver_overtime_cancel：用户取消司机加班 pending。\n"
                    "- driver_overtime_note：用户只是说明无时长就空着、看不清跳过、没有就是没有。\n"
                    "- communication_allowance_confirm_import：用户确认入库手机通讯费。\n"
                    "- communication_allowance_cancel：用户取消手机通讯费 pending。\n"
                    "- communication_allowance_note：用户只是说明手机通讯费核对无误但未明确入库，或普通备注。\n"
                    "- facility_duty_confirm_import：用户确认入库厂务值班。\n"
                    "- facility_duty_cancel：用户取消厂务值班 pending。\n"
                    "- merge_recent_files：用户要合并最近已发送的多个 Excel，且不是某个业务 pending 的专用合成。\n"
                    "- normal_chat：普通聊天、新问题、无法确定或不应调用任何 skill。\n"
                    "输出格式：{\"action\":\"...\",\"reason\":\"\"}\n"
                    f"用户消息：{text or '无'}\n"
                    f"本条消息带新文件：{has_files}；带新图片：{has_images}\n"
                    f"skill_state：{json.dumps(skill_state, ensure_ascii=False, default=str)}\n"
                    f"被回复消息上下文：{reply_context or '无'}"
                ),
            }],
        }],
        "user": "dingtalk_skill_action_router",
        "instructions": "只做 skill action 路由，只输出 JSON。",
        "stream": False,
        "store": False,
    }
    headers = {"Content-Type": "application/json"}
    if settings.hermes_contact_gateway_token:
        headers["Authorization"] = f"Bearer {settings.hermes_contact_gateway_token}"
    url = f"{settings.hermes_contact_gateway_url.rstrip('/')}/v1/responses"
    allowed = {
        "driver_overtime_generate_combined_excel",
        "driver_overtime_confirm_import",
        "driver_overtime_update_fields",
        "driver_overtime_cancel",
        "driver_overtime_note",
        "communication_allowance_confirm_import",
        "communication_allowance_cancel",
        "communication_allowance_note",
        "facility_duty_confirm_import",
        "facility_duty_cancel",
        "merge_recent_files",
        "normal_chat",
        "route_failed",
    }
    try:
        async with httpx.AsyncClient(timeout=20) as client:
            resp = await client.post(url, json=payload, headers=headers)
            resp.raise_for_status()
            result = resp.json()
        raw = _extract_response_text(result)
        match = re.search(r"\{.*\}", raw, flags=re.S)
        data = json.loads(match.group(0) if match else raw)
        action = str(data.get("action") or "").strip()
        if action in allowed:
            logger.info("dingtalk: skill action=%s text=%r state=%s", action, (text or "")[:80], json.dumps(skill_state, ensure_ascii=False, default=str)[:600])
            return data
    except Exception as exc:
        logger.warning("dingtalk: skill action LLM failed: %s", exc, exc_info=True)
    return {"action": "route_failed", "reason": "classification failed"}


def _looks_like_image_business_trigger_without_type(text: str) -> bool:
    value = (text or "").strip()
    return any(keyword and keyword in value for keyword in settings.ocr_trigger_keywords_list)


async def _get_driver_overtime_candidates_for_context() -> dict[str, Any]:
    """Best-effort fetch. Empty/error result must not block image recognition."""
    url = os.environ.get(
        "JAGENT_DRIVER_OVERTIME_CANDIDATES_URL",
        "http://127.0.0.1:8000/api/offer/internal/driver-overtime/candidates",
    )
    token = os.environ.get("JAGENT_API_TOKEN") or os.environ.get("OFFER_INTERNAL_API_TOKEN") or ""
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        async with httpx.AsyncClient(timeout=8) as client:
            resp = await client.get(url, headers=headers)
        if resp.status_code >= 400:
            logger.warning("dingtalk: driver candidates fetch failed status=%s body=%s", resp.status_code, resp.text[:300])
            return {"candidates": [], "source_status": f"HTTP {resp.status_code}", "error": resp.text[:300]}
        try:
            data = resp.json()
        except ValueError:
            logger.warning("dingtalk: driver candidates response is not json body=%s", resp.text[:300])
            return {"candidates": [], "source_status": "invalid_json", "error": resp.text[:300]}

        if isinstance(data, list):
            candidates = data
        elif isinstance(data, dict):
            candidates = data.get("candidates") or data.get("drivers") or data.get("data") or []
        else:
            candidates = []
        if not isinstance(candidates, list):
            candidates = []
        return {"candidates": candidates, "source_status": "ok"}
    except Exception as exc:
        logger.warning("dingtalk: driver candidates fetch exception: %s", exc)
        return {"candidates": [], "source_status": "exception", "error": str(exc)[:300]}


async def _get_dingtalk_access_token() -> str:
    now = time.time()
    if _ACCESS_TOKEN_CACHE["token"] and _ACCESS_TOKEN_CACHE["expires_at"] > now + 300:
        return _ACCESS_TOKEN_CACHE["token"]
    async with httpx.AsyncClient(timeout=15) as client:
        resp = await client.post(
            "https://api.dingtalk.com/v1.0/oauth2/accessToken",
            json={"appKey": settings.dingtalk_client_id, "appSecret": settings.dingtalk_client_secret},
        )
        resp.raise_for_status()
        data = resp.json()
    token = data.get("accessToken") or data.get("access_token")
    if not token:
        raise RuntimeError(f"钉钉 accessToken 响应缺失: {data}")
    _ACCESS_TOKEN_CACHE["token"] = token
    _ACCESS_TOKEN_CACHE["expires_at"] = now + int(data.get("expireIn") or data.get("expires_in") or 7200)
    return token


async def _download_dingtalk_files(raw_data: dict) -> list[dict]:
    items = _extract_dingtalk_file_items(raw_data)
    if not items:
        return []

    upload_dir = Path(os.environ.get("DINGTALK_FILE_UPLOAD_DIR", "/home/ubuntu/clawwork-jagent/uploads-jagent"))
    upload_dir.mkdir(parents=True, exist_ok=True)
    token = await _get_dingtalk_access_token()
    downloaded: list[dict] = []
    robot_code = settings.dingtalk_robot_code or settings.dingtalk_client_id

    async with httpx.AsyncClient(timeout=120, follow_redirects=True) as client:
        for idx, item in enumerate(items, start=1):
            code = item["download_code"]
            file_name = _safe_filename(item.get("file_name") or f"dingtalk_file_{idx}")
            try:
                url_resp = await client.post(
                    "https://api.dingtalk.com/v1.0/robot/messageFiles/download",
                    headers={"x-acs-dingtalk-access-token": token, "Content-Type": "application/json"},
                    json={"downloadCode": code, "robotCode": robot_code},
                )
                url_resp.raise_for_status()
                url_data = url_resp.json()
                download_url = url_data.get("downloadUrl")
                if not download_url:
                    raise RuntimeError(f"downloadUrl 缺失: {url_data}")

                file_resp = await client.get(download_url)
                file_resp.raise_for_status()
                if len(file_resp.content) > 50 * 1024 * 1024:
                    raise RuntimeError(f"文件过大: {len(file_resp.content)} bytes")

                target = upload_dir / f"{int(time.time())}_{idx}_{file_name}"
                if not target.resolve().is_relative_to(upload_dir.resolve()):
                    raise RuntimeError(f"非法文件名: {file_name}")
                target.write_bytes(file_resp.content)
                downloaded.append({"file_name": file_name, "path": str(target)})
                logger.info("dingtalk: downloaded file %s -> %s", file_name, target)
            except Exception as exc:
                logger.error("dingtalk: download file failed name=%s err=%s", file_name, exc, exc_info=True)
    return downloaded


# ─── 主要业务 ───────────────────────────────────────────────
async def _on_user_message(handler, incoming_msg, sender_id: str, sender_nick: str,
                            conv_id: str, is_group: bool, text: str,
                            raw_data: Optional[dict] = None) -> None:
    # 群消息：全群共享 conv_key（不带 sender_id 后缀），让 LLM 把群里多人
    # 对话看作同一个上下文；消息文本加 [昵称] 前缀让 LLM 区分是谁说的。
    # DM：保持原来每人一份的 conv_key。
    if is_group:
        conv_key = f"dingtalk:group:{conv_id}"
        speaker = sender_nick or sender_id
        message_for_llm = f"[{speaker}] {text}"
    else:
        conv_key = f"dingtalk:dm:{sender_id}"
        message_for_llm = text
    image_business_key = _business_buffer_key(sender_id, conv_id, is_group)
    image_pending_mode = ""
    if is_group and await _confirm_pending_cs_schedule_if_needed(handler, incoming_msg, conv_id, text):
        return

    user_id = f"dingtalk_{sender_id}"
    is_admin = is_group
    route_name = "admin" if is_admin else "contact"
    logger.info(
        "dingtalk: route conv=%s sender=%s is_group=%s route=%s",
        conv_key,
        sender_id,
        is_group,
        route_name,
    )

    reply_context = _extract_reply_context(raw_data or {}, incoming_msg)
    bound_offer = _resolve_offer_from_reply(raw_data or {}, incoming_msg)
    if bound_offer:
        reply_context = (
            f"- resolved_offer_id: {bound_offer['offer_id']}\n"
            f"- replied_message_id: {bound_offer['message_id']}\n"
            f"{reply_context}".strip()
        )
    email_auth_offer_id = _resolve_offer_id_for_email_auth(text, bound_offer, conv_key)
    email_auth = _create_offer_email_auth_from_message(
        text=text,
        offer_id=email_auth_offer_id,
        sender_id=sender_id,
        conv_id=conv_id,
        raw_data=raw_data or {},
        incoming_msg=incoming_msg,
    )
    if email_auth:
        reply_context = (
            f"{reply_context}\n"
            "[Offer email authorization]\n"
            f"- resolved_offer_id: {email_auth['offer_id']}\n"
            f"- email_auth_id: {email_auth['auth_id']}\n"
            f"- email_from_current_message: {email_auth['email']}\n"
            "- send_offer_email 必须传 email_auth_id，不要传 email。"
        ).strip()

    # 文件收取目前只用于单聊材料入口；群文件不下载，避免影响现有 Offer 群流程。
    downloaded_files = [] if is_group else await _download_dingtalk_files(raw_data or {})
    image_files = [
        item for item in downloaded_files
        if _is_image_file(str(item.get("file_name") or ""), str(item.get("path") or ""))
    ]
    non_image_files = [item for item in downloaded_files if item not in image_files]
    pending_labels_for_route = _existing_image_business_pending(image_business_key)
    recent_files_for_route = _recent_sent_files(image_business_key, limit=5)
    route_intent = await _classify_route_intent(
        text,
        pending_labels_for_route,
        recent_files_for_route,
        has_files=bool(non_image_files),
        has_images=bool(image_files),
    )
    if image_files:
        existing_pending = pending_labels_for_route
        intent = await _classify_new_image_pending_intent(text, existing_pending) if existing_pending else "new"
        if intent == "ask":
            intent = "new"
        cleared = _clear_image_business_pending(image_business_key) if intent == "replace" else []
        image_pending_mode = "append" if intent == "append" else ""
        count = _append_image_business_files(image_business_key, image_files)
        pending_buf = _IMAGE_BUSINESS_BUFFERS.get(image_business_key) or {}
        if image_pending_mode:
            pending_buf["pending_mode"] = image_pending_mode
            _IMAGE_BUSINESS_BUFFERS[image_business_key] = pending_buf
        prefix = ""
        if image_pending_mode == "append":
            prefix = f"已保留上一份{'/'.join(existing_pending)}待确认任务，本次图片将追加合并。\n"
        elif cleared:
            prefix = f"已取消上一份{'/'.join(cleared)}待确认任务。\n"
        _reply(handler, incoming_msg, prefix + _IMAGE_BUSINESS_PROMPT.format(count=count))
        logger.info(
            "dingtalk: buffered %d image(s) key=%s sender=%s intent=%s cleared=%s",
            len(image_files),
            image_business_key,
            sender_id,
            intent,
            cleared,
        )
        return

    pending_image_buf = _IMAGE_BUSINESS_BUFFERS.get(image_business_key)
    has_pending_images = bool(pending_image_buf and pending_image_buf.get("paths"))
    route_available = route_intent != "route_unavailable"
    skill_state = _build_dingtalk_skill_state(image_business_key, has_pending_images, recent_files_for_route)
    skill_action = await _classify_dingtalk_skill_action(
        text,
        skill_state,
        has_files=bool(non_image_files),
        has_images=bool(image_files),
        reply_context=reply_context,
    )
    skill_action_name = str(skill_action.get("action") or "")
    if skill_action_name == "route_failed":
        fallback_action = _fallback_dingtalk_skill_action(text, skill_state, route_intent)
        logger.info(
            "dingtalk: skill action fallback=%s text=%r reason=%s",
            fallback_action,
            (text or "")[:80],
            skill_action.get("reason") or "",
        )
        if fallback_action == "normal_chat" and _looks_like_business_action(text):
            _reply(
                handler,
                incoming_msg,
                "处理失败：未能确定要执行哪个业务。请重新说明业务类型，或点原核对消息回复。",
            )
            return
        skill_action_name = fallback_action
    if not is_admin and non_image_files and (route_intent == "new_file_business" or not route_available):
        pending_labels = _existing_image_business_pending(image_business_key)
        file_intent = await _classify_uploaded_file_intent(text, non_image_files, pending_labels)
        if file_intent == "driver_overtime_review_import":
            target = next(
                (
                    item for item in non_image_files
                    if _is_office_excel_file(str(item.get("file_name") or ""), str(item.get("path") or ""))
                ),
                None,
            )
            if not target:
                _reply(handler, incoming_msg, "没有找到可解析的 .xlsx/.xlsm 司机加班核对表。")
                return
            await _import_driver_overtime_review_excel(
                handler,
                incoming_msg,
                str(target.get("path") or ""),
                str(target.get("file_name") or Path(str(target.get("path") or "")).name),
                sender_id,
                sender_nick,
                image_business_key,
            )
            return
        if await _maybe_handle_communication_allowance_file(
            handler,
            incoming_msg,
            image_business_key,
            sender_id,
            sender_nick,
            non_image_files,
        ):
            return

    if skill_action_name == "merge_recent_files" or (
        skill_action_name in {"unknown", "normal_chat"} and route_intent == "merge_recent_files"
    ):
        await _merge_recent_excel_files(
            handler,
            incoming_msg,
            image_business_key,
            requested_count=_requested_file_count(text, default=3),
        )
        return

    if skill_action_name == "communication_allowance_cancel":
        if _load_pending_import("communication-allowance", image_business_key, _COMMUNICATION_ALLOWANCE_PENDING):
            _delete_pending_import("communication-allowance", image_business_key, _COMMUNICATION_ALLOWANCE_PENDING)
            _reply(handler, incoming_msg, "已取消本次手机通讯费入库。")
            return
    if skill_action_name == "communication_allowance_note":
        if _load_pending_import("communication-allowance", image_business_key, _COMMUNICATION_ALLOWANCE_PENDING):
            _reply(handler, incoming_msg, "当前有一份手机通讯费核对表待确认。确认无误后回复“确认入库”。")
            return
    if skill_action_name == "communication_allowance_confirm_import":
        if await _import_pending_communication_allowance(handler, incoming_msg, image_business_key):
            return

    pending_driver_overtime = _load_pending_import("driver-overtime", image_business_key, _DRIVER_OVERTIME_PENDING) if not has_pending_images else None
    if pending_driver_overtime and skill_action_name in {
        "driver_overtime_generate_combined_excel",
        "driver_overtime_confirm_import",
        "driver_overtime_update_fields",
        "driver_overtime_cancel",
        "driver_overtime_note",
    }:
        if skill_action_name == "driver_overtime_generate_combined_excel":
            if await _send_driver_overtime_combined_excel_from_pending(
                handler,
                incoming_msg,
                image_business_key,
                pending_driver_overtime,
            ):
                return
        if skill_action_name == "driver_overtime_cancel":
            _delete_pending_import("driver-overtime", image_business_key, _DRIVER_OVERTIME_PENDING)
            _reply(handler, incoming_msg, "已取消本次司机加班入库。")
            return
        if skill_action_name == "driver_overtime_note":
            _reply(handler, incoming_msg, "收到，本次司机加班入库会跳过无加班时长的行。核对无误后回复“确认入库”。")
            return
        direct_group_updates = _update_driver_image_group_identities_from_text(pending_driver_overtime, text)
        if direct_group_updates:
            _DRIVER_OVERTIME_PENDING[image_business_key] = pending_driver_overtime
            _save_pending_import("driver-overtime", image_business_key, pending_driver_overtime)
            await _maybe_send_driver_overtime_excel_from_image_groups(
                handler,
                incoming_msg,
                image_business_key,
                pending_driver_overtime,
            )
            return
        action = {}
        if skill_action_name == "driver_overtime_confirm_import" or _looks_like_confirm(text):
            action = {"action": "confirm_import"}
        else:
            action = await _classify_driver_overtime_pending_action(text, pending_driver_overtime, reply_context)
        action_name = str(action.get("action") or "")
        if action_name == "cancel":
            _delete_pending_import("driver-overtime", image_business_key, _DRIVER_OVERTIME_PENDING)
            _reply(handler, incoming_msg, "已取消本次司机加班入库。")
            return
        if action_name == "note":
            _reply(handler, incoming_msg, "收到，本次司机加班入库会跳过无加班时长的行。核对无误后回复“确认入库”。")
            return
        updates = _apply_driver_overtime_action(pending_driver_overtime, action)
        if updates:
            _DRIVER_OVERTIME_PENDING[image_business_key] = pending_driver_overtime
            _save_pending_import("driver-overtime", image_business_key, pending_driver_overtime)
            if pending_driver_overtime.get("employee_name") and not pending_driver_overtime.get("excel_sent"):
                await _send_driver_overtime_excel_from_pending(
                    handler,
                    incoming_msg,
                    image_business_key,
                    pending_driver_overtime,
                )
                return
            _reply(
                handler,
                incoming_msg,
                "已更新司机加班明细：" + "；".join(updates) + "\n核对无误后回复“确认入库”。",
            )
            return
        if action_name == "update_fields":
            _reply(handler, incoming_msg, "司机加班明细中的这些信息已是当前值。核对无误后回复“确认入库”。")
            return
        if action_name == "confirm_import" and await _import_pending_driver_overtime(handler, incoming_msg, image_business_key):
            return
        if action_name == "unknown":
            _reply(handler, incoming_msg, "当前有一份司机加班明细待确认。请回复“确认入库”、取消，或说明要修改的内容。")
            return

    if skill_action_name == "facility_duty_cancel":
        if _load_pending_import("facility-duty", image_business_key, _FACILITY_DUTY_PENDING):
            _delete_pending_import("facility-duty", image_business_key, _FACILITY_DUTY_PENDING)
            _reply(handler, incoming_msg, "已取消本次厂务值班入库。")
            return
    if skill_action_name == "facility_duty_confirm_import":
        if await _import_pending_facility_duty(handler, incoming_msg, image_business_key):
            return
    image_paths_for_llm: list[str] = []
    skip_history_for_llm = False
    progress_card: _DingTalkProgressCard | None = None
    active_image_business_code = ""
    if has_pending_images:
        pending_count = len(pending_image_buf.get("paths") or [])
        progress_card = _DingTalkProgressCard(handler, incoming_msg)
        progress_card.update("已收到图片", f"收到 {pending_count} 张图片，开始处理。")
        progress_card.update("正在判断业务类型", "先根据文字规则判断；规则不命中时再让 LLM 看图分类。")
        business_label, business_code = _detect_image_business(text)
        candidate_paths = [str(path) for path in (pending_image_buf.get("paths") or []) if path]
        if not business_code:
            business_label, business_code = await _classify_image_business_with_llm(text, candidate_paths)
        if not business_code:
            progress_card.fail("未能判断业务类型，已停止本次图片识别。")
            if _looks_like_image_business_trigger_without_type(text):
                _reply(handler, incoming_msg, "图片或文档发送完后，请回复业务类型，比如：司机加班、厂务值班报表等。")
                return
            _reply(handler, incoming_msg, "图片或文档发送完后，请回复业务类型，比如：司机加班、厂务值班报表等。")
            return
        active_image_business_code = business_code
        progress_card.update("正在获取业务上下文", f"已识别业务类型：{business_label}。")
        flushed = _flush_image_business_buffer(image_business_key)
        image_paths_for_llm = [str(path) for path in (flushed.get("paths") or []) if path]
        image_pending_mode = str(flushed.get("pending_mode") or "")
        skip_history_for_llm = True
        if not image_paths_for_llm:
            progress_card.fail("图片缓存已过期。")
            _reply(handler, incoming_msg, "之前发送的图片已过期，请重新发送后再说明业务类型。")
            return
        _remember_image_business_context(image_business_key, business_label, business_code, image_paths_for_llm)
        image_lines = "\n".join(f"  - {path}" for path in image_paths_for_llm)
        driver_candidates_context = {"candidates": [], "source_status": "not_applicable"}
        if business_code == "driver_overtime":
            driver_candidates_context = await _get_driver_overtime_candidates_for_context()
            candidate_count = len(driver_candidates_context.get("candidates") or [])
            progress_card.update("正在获取业务上下文", f"司机候选人获取完成：{candidate_count} 人。")
        elif business_code == "communication_allowance":
            progress_card.update("正在获取业务上下文", "通讯补贴截图不需要额外候选人上下文。")
        driver_candidates_json = json.dumps(driver_candidates_context, ensure_ascii=False, default=str)
        if business_code == "driver_overtime":
            business_instructions = (
                "- 这是司机加班截图识别。必须先把图片里能识别出的加班明细逐行发给 HR 核对，不能只输出摘要。\n"
                "- 输出格式必须包含 Markdown 表格，表头固定为：序号｜日期｜行程内容｜公里数｜加班时长｜备注。\n"
                "- 图片里每一条能看清的记录都要单独一行列出来；看不清的单元格写“看不清”，不要编造。\n"
                "- 表格后再给合计：合计公里数、合计加班时长；如果无法精确合计，写“合计待核对”，不要写“约”。\n"
                "- 如果司机姓名或工号缺失，仍然必须先输出已识别明细表，再在表格后追问缺失的司机姓名/工号。\n"
                "- 禁止只回复“约20条记录/总计约多少小时/请提供明细”这类摘要式结果。\n"
                "- 不要说你无法生成或发送 Excel；系统会在你输出明细表后自动生成 Excel。\n"
            )
        elif business_code == "facility_duty_report":
            business_instructions = (
                "- 这是厂务值班报表识别，不是 CGM 夜班。\n"
                "- 必须先把图片里能识别出的值班明细逐行发给 HR 核对，不能只输出摘要。\n"
                "- 厂务值班按“天”统计，不按小时统计；图片里的小计也是值班天数。\n"
                "- 输出格式必须包含 Markdown 表格，表头固定为：序号｜姓名｜值班日期｜天数｜备注。\n"
                "- 值班日期尽量输出 YYYY-MM-DD；如果图片标题有年份，日期必须补全年份。\n"
                "- 图片中每个人每个值班日期单独一行；如果报表只给了人名行和日期格，也要展开为逐日期明细。\n"
                "- 天数列按每个值班日期 1 天填写；图片上方或右侧小计用于校验每个人合计值班天数，不是小时数。\n"
                "- 看不清的单元格写“看不清”，不要编造；缺关键字段时在表格后追问。\n"
                "- 不要说你无法生成或发送 Excel；系统会在你输出明细表后自动生成 Excel。\n"
            )
        elif business_code == "communication_allowance":
            business_instructions = (
                "- 这是通讯补贴/电话报销截图识别。\n"
                "- 必须先把图片里能识别出的明细逐行发给 HR 核对，不能只输出摘要。\n"
                "- 输出格式必须包含 Markdown 表格，表头固定为：序号｜部门｜姓名｜话费标准｜本月计入工资金额｜备注。\n"
                "- 图片标题或上下文里的发薪日期要原样写在表格前，例如：发薪日期：2026年6月5日。\n"
                "- 图片里每一条员工记录都要单独一行列出来；小计/合计行不要放入明细表。\n"
                "- 话费标准、本月计入工资金额只输出数字；看不清的单元格写“看不清”，不要编造。\n"
                "- 不要说你无法生成或发送 Excel；系统会在你输出明细表后自动生成核对 Excel。\n"
            )
        else:
            business_instructions = "- 按图片业务识别，输出逐行明细；看不清就标注看不清，不要编造。\n"

        message_for_llm = (
            f"{message_for_llm}\n\n"
            "[截图识别任务]\n"
            f"- business_label: {business_label}\n"
            f"- business_code: {business_code}\n"
            "- 支持的业务类型只有：司机加班截图、厂务值班报表、通讯补贴截图。\n"
            f"- driver_candidates: {driver_candidates_json}\n"
            "- 已先尝试获取司机候选人；候选人为空或接口失败时，仍必须继续识别图片。\n"
            f"{business_instructions}"
            "- 当前测试阶段禁止调用入库工具。\n"
            "- 本次识别只能依据本轮图片和本条消息，不要复用历史里任何旧识别结果。\n"
            f"[用户已发送 {len(image_paths_for_llm)} 张图片，本地路径如下：]\n"
            f"{image_lines}"
        )
        logger.info(
            "dingtalk: flushed image business buffer key=%s business=%s images=%d conv=%s",
            image_business_key,
            business_code,
            len(image_paths_for_llm),
            conv_key,
        )
    if not is_admin:
        await _track_contact_cs_schedule(sender_id, sender_nick, text, non_image_files)
    if non_image_files:
        file_lines = "\n".join(
            f"  - {item['file_name']} -> {item['path']}" for item in non_image_files
        )
        message_for_llm = (
            f"{message_for_llm}\n\n"
            f"[用户已上传 {len(non_image_files)} 个文件，本地路径如下：]\n"
            f"{file_lines}"
        )
        logger.info("dingtalk: injected %d file path(s) into message conv=%s", len(non_image_files), conv_key)

    # /new / /clear / /reset
    if text in ("/new", "/clear", "/reset"):
        reply = "🆕 已开新会话"
        if settings.use_managed_history:
            try:
                from clawwork.conversation_store import get_history_store
                n = get_history_store().clear(conv_key)
                reply = f"🆕 已开新会话（清 {n} 条历史）"
            except Exception as e:
                logger.error(f"dingtalk: /new clear failed: {e}")
        _reply(handler, incoming_msg, reply)
        return

    if reply_context:
        message_for_llm = (
            f"{message_for_llm}\n\n"
            "[DingTalk reply/quote context]\n"
            f"{reply_context}"
        )

    if is_group and not bound_offer and _looks_like_offer_followup_without_binding(text):
        offer_ids = _recent_offer_ids(conv_key)
        if len(set(offer_ids)) >= 2:
            _reply(
                handler,
                incoming_msg,
                "为了避免串单，请点具体 Offer 草稿消息回复，或在消息里带上候选人姓名/Offer ID。",
            )
            logger.warning(
                "dingtalk: blocked ambiguous offer followup conv=%s recent_offer_ids=%s text=%r",
                conv_key,
                offer_ids[:5],
                text,
            )
            return

    if progress_card and image_paths_for_llm:
        progress_card.update("正在识别图片明细", "Hermes 正在读取图片并提取明细。")

    async def _on_backend_progress(event_type: str, data: dict) -> None:
        if not progress_card:
            return
        tool = str(data.get("tool") or "")
        if event_type == "tool.started":
            progress_card.update("正在整理结果", f"正在调用工具：{tool}" if tool else "正在调用工具。")
        elif event_type == "tool.completed":
            progress_card.update("正在整理结果", f"工具调用完成：{tool}" if tool else "工具调用完成。")

    async def _call_backend_once(
        message: str,
        image_paths: list[str] | None,
        include_history: bool,
        call_conv_key: str,
    ) -> tuple[str, bool]:
        return await _backend.call(
            user_id=user_id,
            message=message,
            channel="dingtalk",
            open_id=sender_id,
            chat_id=conv_id if is_group else None,
            chat_type="group" if is_group else "p2p",
            image_paths=image_paths or None,
            is_admin=is_admin,
            conv_key=call_conv_key,
            include_history=include_history,
            on_progress=_on_backend_progress if progress_card else None,
        )

    async def _call_codex_image_ocr_once(message: str, image_path: str, idx: int, total: int) -> str:
        codex_bin = str(settings.dingtalk_image_ocr_codex_bin or "codex")
        output_path = ""
        with tempfile.NamedTemporaryFile(prefix="clawwork-codex-ocr-", suffix=".txt", delete=False) as tmp:
            output_path = tmp.name
        prompt = (
            f"{message}\n\n"
            "[Codex 图片识别任务]\n"
            f"- 当前只处理第 {idx}/{total} 张图片：{image_path}\n"
            "- 只输出本张图片里能识别出的逐行明细，不要引用其他图片或历史识别结果。\n"
        )
        cmd = [
            codex_bin,
            "exec",
            "--ignore-user-config",
            "--disable",
            "plugins",
            "-c",
            f'model_provider="{settings.dingtalk_image_ocr_codex_model_provider}"',
            "-c",
            (
                f'model_providers.{settings.dingtalk_image_ocr_codex_model_provider}.base_url='
                f'"{settings.dingtalk_image_ocr_codex_base_url}"'
            ),
            "-c",
            f'model_providers.{settings.dingtalk_image_ocr_codex_model_provider}.name="{settings.dingtalk_image_ocr_codex_model_provider}"',
            "-c",
            f'model_providers.{settings.dingtalk_image_ocr_codex_model_provider}.requires_openai_auth=true',
            "-c",
            f'model_providers.{settings.dingtalk_image_ocr_codex_model_provider}.wire_api="responses"',
            "-m",
            str(settings.dingtalk_image_ocr_codex_model),
            "--skip-git-repo-check",
            "-s",
            "read-only",
            "--image",
            image_path,
            "-o",
            output_path,
            "-",
        ]
        env = os.environ.copy()
        codex_home = os.environ.get("DINGTALK_IMAGE_OCR_CODEX_HOME", "").strip()
        if codex_home:
            env["CODEX_HOME"] = codex_home
        path_entries = []
        codex_bin_path = Path(codex_bin)
        if codex_bin_path.parent != Path("."):
            path_entries.append(str(codex_bin_path.parent))
        path_entries.extend([
            str(Path.home() / ".local" / "bin"),
            str(Path.home() / ".npm-global" / "bin"),
            "/home/liqiao/.local/bin",
        ])
        current_path = env.get("PATH", "")
        env["PATH"] = ":".join([p for p in path_entries if p]) + (f":{current_path}" if current_path else "")
        api_key = _load_codex_openai_api_key()
        if api_key:
            env["OPENAI_API_KEY"] = api_key
        logger.info("dingtalk: codex image OCR start idx=%d total=%d path=%s", idx, total, image_path)
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=env,
            )
            try:
                stdout, stderr = await asyncio.wait_for(
                    proc.communicate(prompt.encode("utf-8")),
                    timeout=max(30, int(settings.dingtalk_image_ocr_codex_timeout_seconds or 900)),
                )
            except asyncio.TimeoutError:
                proc.kill()
                await proc.wait()
                raise RuntimeError(f"Codex OCR 超时（{settings.dingtalk_image_ocr_codex_timeout_seconds}s）")
            stdout_text = stdout.decode("utf-8", errors="replace")
            stderr_text = stderr.decode("utf-8", errors="replace")
            if proc.returncode != 0:
                raise RuntimeError((stderr_text or stdout_text or f"Codex OCR exit {proc.returncode}")[-1000:])
            result = ""
            try:
                result = Path(output_path).read_text(encoding="utf-8").strip()
            except Exception:
                result = ""
            if not result:
                result = stdout_text.strip()
            logger.info(
                "dingtalk: codex image OCR done idx=%d chars=%d stderr_tail=%r",
                idx,
                len(result),
                stderr_text[-300:],
            )
            return result or "（无回复）"
        finally:
            try:
                Path(output_path).unlink(missing_ok=True)
            except Exception:
                pass

    async def _call_backend_for_images() -> tuple[str, bool]:
        if image_paths_for_llm and _image_ocr_backend() == "codex":
            parts: list[str] = ["以下是图片识别结果，请核对："]
            for idx, image_path in enumerate(image_paths_for_llm, start=1):
                if progress_card:
                    progress_card.update("正在识别图片明细", f"Codex 正在识别第 {idx}/{len(image_paths_for_llm)} 张图片。")
                try:
                    per_reply = await _call_codex_image_ocr_once(
                        message_for_llm,
                        image_path,
                        idx,
                        len(image_paths_for_llm),
                    )
                    parts.append(f"\n## 第{idx}张\n{per_reply or '（无回复）'}")
                except Exception as exc:
                    logger.error(
                        "dingtalk: codex image OCR failed conv=%s idx=%d path=%s: %s",
                        conv_key,
                        idx,
                        image_path,
                        exc,
                        exc_info=True,
                    )
                    parts.append(f"\n## 第{idx}张\n识别失败：{exc}")
            combined_reply = "\n".join(parts)
            if settings.use_managed_history:
                try:
                    from clawwork.conversation_store import get_history_store
                    get_history_store().append(conv_key, [
                        {"role": "user", "content": message_for_llm},
                        {"role": "assistant", "content": combined_reply},
                    ])
                except Exception as exc:
                    logger.error("dingtalk: append combined codex OCR history failed conv=%s: %s", conv_key, exc, exc_info=True)
            return combined_reply, False

        if len(image_paths_for_llm) <= 1:
            return await _call_backend_once(
                message_for_llm,
                image_paths_for_llm or None,
                not skip_history_for_llm,
                conv_key,
            )

        parts: list[str] = ["以下是图片识别结果，请核对："]
        has_any_tool_calls = False
        for idx, image_path in enumerate(image_paths_for_llm, start=1):
            if progress_card:
                progress_card.update("正在识别图片明细", f"Hermes 正在识别第 {idx}/{len(image_paths_for_llm)} 张图片。")
            per_image_message = (
                f"{message_for_llm}\n\n"
                f"[多图逐张识别]\n"
                f"- 当前只处理第 {idx}/{len(image_paths_for_llm)} 张图片：{image_path}\n"
                "- 只输出本张图片里能识别出的逐行明细，不要引用其他图片或历史识别结果。\n"
            )
            try:
                per_reply, per_has_tool_calls = await _call_backend_once(
                    per_image_message,
                    [image_path],
                    False,
                    f"{conv_key}:image:{int(time.time())}:{idx}",
                )
                has_any_tool_calls = has_any_tool_calls or per_has_tool_calls
                parts.append(f"\n## 第{idx}张\n{per_reply or '（无回复）'}")
            except Exception as exc:
                logger.error(
                    "dingtalk: per-image backend.call failed conv=%s idx=%d path=%s: %s",
                    conv_key,
                    idx,
                    image_path,
                    exc,
                    exc_info=True,
                )
                parts.append(f"\n## 第{idx}张\n识别失败：{exc}")
        combined_reply = "\n".join(parts)
        if settings.use_managed_history:
            try:
                from clawwork.conversation_store import get_history_store
                get_history_store().append(conv_key, [
                    {"role": "user", "content": message_for_llm},
                    {"role": "assistant", "content": combined_reply},
                ])
            except Exception as exc:
                logger.error("dingtalk: append combined multi-image history failed conv=%s: %s", conv_key, exc, exc_info=True)
        return combined_reply, has_any_tool_calls

    try:
        reply_text, _ = await _call_backend_for_images()
    except Exception as e:
        logger.error(f"dingtalk: backend.call failed for {conv_key}: {e}", exc_info=True)
        if progress_card:
            progress_card.fail(str(e)[:300])
        _reply(handler, incoming_msg, f"⚠️ Agent 处理失败：{e}")
        return

    action = _parse_clawwork_action(reply_text or "")
    if action.get("clawwork_action") == "need_recent_image":
        recent_ctx = _get_recent_image_business_context(image_business_key) or _recover_image_business_context_from_history(conv_key)
        image_paths_for_recheck = [str(path) for path in ((recent_ctx or {}).get("paths") or []) if path]
        if image_paths_for_recheck:
            business_label = str((recent_ctx or {}).get("business_label") or "")
            business_code = str((recent_ctx or {}).get("business_code") or "")
            reason = str(action.get("reason") or "需要复核上一张图片")
            recheck_message = (
                f"{message_for_llm}\n\n"
                "[ClawWork 已按 skill 请求重新附带最近图片]\n"
                f"- business_label: {business_label}\n"
                f"- business_code: {business_code}\n"
                f"- recheck_reason: {reason}\n"
                "- 现在你会收到上一张图片的像素输入。请结合当前用户消息、历史上下文和图片处理，不要输出 need_recent_image JSON。\n"
            )
            try:
                reply_text, _ = await _backend.call(
                    user_id=user_id,
                    message=recheck_message,
                    channel="dingtalk",
                    open_id=sender_id,
                    chat_id=conv_id if is_group else None,
                    chat_type="group" if is_group else "p2p",
                    image_paths=image_paths_for_recheck,
                    is_admin=is_admin,
                    conv_key=conv_key,
                    include_history=True,
                    on_progress=_on_backend_progress if progress_card else None,
                )
                active_image_business_code = business_code
                logger.info(
                    "dingtalk: rechecked recent image by skill action key=%s business=%s images=%d",
                    image_business_key,
                    business_code,
                    len(image_paths_for_recheck),
                )
            except Exception as e:
                logger.error(f"dingtalk: recent image recheck failed for {conv_key}: {e}", exc_info=True)
                if progress_card:
                    progress_card.fail(str(e)[:300])
                _reply(handler, incoming_msg, f"⚠️ 图片复核失败：{e}")
                return
        else:
            _reply(handler, incoming_msg, "上一张图片缓存已过期，请重新发送图片。")
            return

    if progress_card:
        progress_card.finish()
    _reply(handler, incoming_msg, reply_text or "（无回复）")
    if active_image_business_code == "driver_overtime":
        await _maybe_send_driver_overtime_excel(
            handler,
            incoming_msg,
            reply_text or "",
            active_image_business_code,
            sender_id,
            sender_nick,
            conv_id,
            is_group,
            image_pending_mode,
        )
    elif active_image_business_code == "facility_duty_report":
        await _maybe_send_facility_duty_excel(
            handler,
            incoming_msg,
            reply_text or "",
            active_image_business_code,
            sender_id,
            sender_nick,
            conv_id,
            is_group,
        )
    elif active_image_business_code == "communication_allowance":
        try:
            ocr_rows, title, pay_date = _parse_communication_allowance_rows(reply_text or "")
            if not ocr_rows:
                logger.info("dingtalk: no communication allowance table rows parsed; skip pending")
            else:
                parsed = await _parse_communication_allowance_ocr_rows(ocr_rows, title=title, pay_date=pay_date)
                await _stage_communication_allowance_pending(
                    handler,
                    incoming_msg,
                    image_business_key,
                    sender_id,
                    sender_nick,
                    parsed,
                    "截图",
                )
        except Exception as exc:
            logger.error("dingtalk: communication allowance screenshot stage failed: %s", exc, exc_info=True)
            _reply(handler, incoming_msg, f"手机通讯费截图整理失败：{exc}")

    if not is_admin:
        await _classify_contact_file_with_contact_if_needed(sender_id, sender_nick, text)
        await _handoff_contact_cs_schedule_if_ready(sender_id, sender_nick)


async def _track_contact_cs_schedule(
    sender_id: str,
    sender_nick: str,
    text: str,
    downloaded_files: list[dict],
) -> None:
    """记录 contact 单聊发来的客服排班材料，等文件和月份都齐后交给 admin。"""
    state = _CONTACT_CS_SCHEDULE_STATE.setdefault(sender_id, {
        "sender_id": sender_id,
        "sender_nick": sender_nick,
        "created_at": time.time(),
        "updated_at": time.time(),
        "handoff_done": False,
    })
    state["sender_nick"] = sender_nick
    state["updated_at"] = time.time()

    for item in downloaded_files:
        file_name = str(item.get("file_name") or "")
        path = str(item.get("path") or "")
        if file_name.lower().endswith(_OFFICE_FILE_EXTS):
            state["pending_file_name"] = file_name
            state["pending_file_path"] = path
            state["pending_text"] = text
            state["classification"] = ""
            state["classification_checked"] = False
            logger.info(
                "dingtalk: tracked contact office file sender=%s file=%s path=%s",
                sender_id,
                file_name,
                path,
            )
        if file_name.lower().endswith(".xlsx") and _looks_like_cs_schedule_text(file_name + " " + text):
            state["file_name"] = file_name
            state["file_path"] = path
            state["handoff_done"] = False

    month_info = _extract_month(text)
    if month_info and (_looks_like_cs_schedule_text(text) or state.get("file_path")):
        year, month = month_info
        state["year"] = year
        state["month"] = month
        state["handoff_done"] = False
        logger.info(
            "dingtalk: tracked cs schedule month sender=%s file=%s month=%s year=%s",
            sender_id,
            state.get("file_path"),
            month,
            year,
        )


async def _classify_contact_file_with_contact_if_needed(sender_id: str, sender_nick: str, text: str) -> None:
    state = _CONTACT_CS_SCHEDULE_STATE.get(sender_id) or {}
    if state.get("file_path") or state.get("classification_checked"):
        return
    file_path = state.get("pending_file_path")
    file_name = state.get("pending_file_name")
    if not file_path or not file_name:
        return
    if not Path(file_path).exists():
        logger.warning("dingtalk: classify skipped, file missing path=%s", file_path)
        return

    state["classification_checked"] = True
    month = state.get("month")
    year = state.get("year")
    context = (
        "[A2A-contact材料识别]\n"
        "请判断 HR 单聊发来的文件是否像“客服排班 Excel”。"
        "只返回一行 JSON，不要调用任何工具，不要解释。\n"
        "JSON 字段：is_cs_schedule(boolean), confidence(0-1), reason(string), month(integer|null), year(integer|null)。\n\n"
        f"- sender_id: {sender_id}\n"
        f"- sender_nick: {sender_nick or sender_id}\n"
        f"- file_name: {file_name}\n"
        f"- file_path: {file_path}\n"
        f"- latest_text: {text}\n"
        f"- known_month: {month or ''}\n"
        f"- known_year: {year or ''}\n"
        f"- prior_text: {state.get('pending_text') or ''}\n"
    )
    try:
        reply_text, _ = await _backend.call(
            user_id=f"dingtalk_contact_classifier_{sender_id}",
            message=context,
            channel="dingtalk",
            open_id=sender_id,
            chat_id=None,
            chat_type="p2p",
            is_admin=False,
            conv_key=f"dingtalk:contact-classifier:{sender_id}",
        )
    except Exception as exc:
        logger.error("dingtalk: contact-side file classifier failed sender=%s: %s", sender_id, exc, exc_info=True)
        return

    data = _parse_json_object(reply_text or "")
    logger.info("dingtalk: contact-side file classifier sender=%s reply=%r parsed=%s", sender_id, (reply_text or "")[:500], data)
    if not data:
        return
    is_cs_schedule = bool(data.get("is_cs_schedule") or (data.get("handoff") and data.get("type") == "cs_schedule"))
    if not is_cs_schedule:
        return

    if str(file_name).lower().endswith(".xlsx"):
        state["file_name"] = file_name
        state["file_path"] = file_path
        state["classification"] = "cs_schedule"
        state["handoff_done"] = False
    if not state.get("month") and data.get("month"):
        state["month"] = int(data["month"])
    if not state.get("year") and data.get("year"):
        state["year"] = int(data["year"])


async def _handoff_contact_cs_schedule_if_ready(sender_id: str, sender_nick: str) -> None:
    state = _CONTACT_CS_SCHEDULE_STATE.get(sender_id) or {}
    if state.get("handoff_done"):
        return
    file_path = state.get("file_path")
    month = state.get("month")
    if not file_path or not month:
        return
    if not Path(file_path).exists():
        logger.warning("dingtalk: cs schedule handoff skipped, file missing path=%s", file_path)
        return

    state["handoff_done"] = True
    year = int(state.get("year") or datetime.now().year)
    file_name = state.get("file_name") or Path(file_path).name
    speaker = sender_nick or sender_id
    message = (
        "[A2A-contact材料转交]\n"
        "HR 已通过单聊发送客服排班 Excel，请立即调用 dry_run_import_cs_schedule 做预校验，"
        "不要正式导入。校验结果请回复在客服排班群上下文里，等待 HR 确认。\n\n"
        f"- sender_id: {sender_id}\n"
        f"- sender_nick: {speaker}\n"
        f"- file_name: {file_name}\n"
        f"- file_path: {file_path}\n"
        f"- month: {month}\n"
        f"- year: {year}\n"
        "- department_label: 客服"
    )
    group_conv_id = os.environ.get("DINGTALK_CS_SCHEDULE_GROUP_CONV_ID") or "cidRcVIsECzSQHajimk8/yVrg=="
    group_conv_key = f"dingtalk:group:{group_conv_id}"
    logger.info(
        "dingtalk: handoff cs schedule to admin conv=%s sender=%s file=%s month=%s year=%s",
        group_conv_key,
        sender_id,
        file_path,
        month,
        year,
    )
    try:
        reply_text, _ = await _backend.call(
            user_id=f"dingtalk_contact_handoff_{sender_id}",
            message=message,
            channel="dingtalk",
            open_id=sender_id,
            chat_id=group_conv_id,
            chat_type="group",
            is_admin=True,
            conv_key=group_conv_key,
        )
        logger.info("dingtalk: cs schedule admin dry-run reply=%r", (reply_text or "")[:500])
        preview_path = _render_excel_preview_image(file_path)
        if preview_path:
            try:
                await _send_group_image_file(group_conv_id, preview_path)
            except Exception as exc:
                logger.error("dingtalk: send excel preview image failed: %s", exc, exc_info=True)
        await _send_group_markdown(
            group_conv_id,
            "客服排班预校验结果",
            f"客服排班预校验完成。\n\n文件：{file_name}\n月份：{year}-{int(month):02d}\n\n请 HR 查看上方图片预览；确认无误后回复“确认”。",
        )
        _CS_SCHEDULE_PENDING_BY_GROUP[group_conv_id] = {
            "created_at": time.time(),
            "file_path": file_path,
            "file_name": file_name,
            "month": int(month),
            "year": year,
            "department_label": "客服",
            "sender_id": sender_id,
            "sender_nick": speaker,
        }
    except Exception as exc:
        state["handoff_done"] = False
        logger.error("dingtalk: cs schedule handoff failed: %s", exc, exc_info=True)


def _looks_like_cs_schedule_text(text: str) -> bool:
    value = text or ""
    return any(keyword in value for keyword in _CS_SCHEDULE_KEYWORDS)


def _extract_month(text: str) -> tuple[int, int] | None:
    match = _MONTH_RE.search(text or "")
    if not match:
        return None
    year = int(match.group(1) or 0)
    month = int(match.group(2))
    return year, month


def _parse_json_object(text: str) -> dict:
    value = (text or "").strip()
    match = re.search(r"\{.*\}", value, re.DOTALL)
    if match:
        value = match.group(0)
    try:
        parsed = json.loads(value)
    except Exception:
        return {}
    return parsed if isinstance(parsed, dict) else {}


async def _send_group_markdown(open_conversation_id: str, title: str, markdown_text: str) -> None:
    token = await _get_dingtalk_access_token()
    robot_code = settings.dingtalk_robot_code or settings.dingtalk_client_id
    body = {
        "robotCode": robot_code,
        "openConversationId": open_conversation_id,
        "msgKey": "sampleMarkdown",
        "msgParam": json.dumps({"title": title, "text": markdown_text}, ensure_ascii=False),
    }
    async with httpx.AsyncClient(timeout=30) as client:
        resp = await client.post(
            "https://api.dingtalk.com/v1.0/robot/groupMessages/send",
            headers={"x-acs-dingtalk-access-token": token, "Content-Type": "application/json"},
            json=body,
        )
        resp.raise_for_status()
    logger.info("dingtalk: sent group markdown conv=%s title=%s", open_conversation_id, title)


async def _upload_dingtalk_media_file(file_path: str) -> str:
    token = await _get_dingtalk_access_token()
    path = Path(file_path)
    data = path.read_bytes()
    mime = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
    async with httpx.AsyncClient(timeout=120) as client:
        upload_resp = await client.post(
            "https://oapi.dingtalk.com/media/upload",
            params={"access_token": token, "type": "file"},
            files={"media": (path.name, data, mime)},
        )
        upload_resp.raise_for_status()
        upload_data = upload_resp.json()
    media_id = upload_data.get("media_id") or upload_data.get("mediaId")
    if not media_id:
        raise RuntimeError(f"钉钉文件上传失败: {upload_data}")
    return str(media_id)


async def _send_dingtalk_file_message(incoming_msg, file_path: str, remember_key: str = "") -> None:
    """Send generated file back through DingTalk. No public-link fallback."""
    token = await _get_dingtalk_access_token()
    robot_code = settings.dingtalk_robot_code or settings.dingtalk_client_id
    media_id = await _upload_dingtalk_media_file(file_path)
    file_name = Path(file_path).name
    msg_param = json.dumps({"mediaId": media_id, "fileName": file_name}, ensure_ascii=False)
    headers = {"x-acs-dingtalk-access-token": token, "Content-Type": "application/json"}

    if getattr(incoming_msg, "conversation_type", "") == "2":
        body = {
            "robotCode": robot_code,
            "openConversationId": incoming_msg.conversation_id,
            "msgKey": "sampleFile",
            "msgParam": msg_param,
        }
        url = "https://api.dingtalk.com/v1.0/robot/groupMessages/send"
    else:
        receiver = incoming_msg.sender_staff_id or incoming_msg.sender_id
        body = {
            "robotCode": robot_code,
            "userIds": [receiver],
            "msgKey": "sampleFile",
            "msgParam": msg_param,
        }
        url = "https://api.dingtalk.com/v1.0/robot/oToMessages/batchSend"

    async with httpx.AsyncClient(timeout=60) as client:
        resp = await client.post(url, headers=headers, json=body)
        if resp.status_code >= 400:
            raise RuntimeError(f"钉钉文件消息发送失败 HTTP {resp.status_code}: {resp.text[:500]}")
        data = resp.json()
    if remember_key:
        _remember_sent_file(remember_key, file_path)
    logger.info("dingtalk: sent file message file=%s media_id=%s response=%s", file_path, media_id, data)


async def _send_group_image_file(open_conversation_id: str, image_path: str) -> None:
    token = await _get_dingtalk_access_token()
    robot_code = settings.dingtalk_robot_code or settings.dingtalk_client_id
    data = Path(image_path).read_bytes()
    async with httpx.AsyncClient(timeout=60) as client:
        upload_resp = await client.post(
            "https://oapi.dingtalk.com/media/upload",
            params={"access_token": token, "type": "image"},
            files={"media": (Path(image_path).name, data, "image/png")},
        )
        upload_resp.raise_for_status()
        upload_data = upload_resp.json()
        media_id = upload_data.get("media_id")
        if not media_id:
            raise RuntimeError(f"钉钉图片上传失败: {upload_data}")
        body = {
            "robotCode": robot_code,
            "openConversationId": open_conversation_id,
            "msgKey": "sampleImageMsg",
            "msgParam": json.dumps({"photoURL": media_id}, ensure_ascii=False),
        }
        send_resp = await client.post(
            "https://api.dingtalk.com/v1.0/robot/groupMessages/send",
            headers={"x-acs-dingtalk-access-token": token, "Content-Type": "application/json"},
            json=body,
        )
        send_resp.raise_for_status()
    logger.info("dingtalk: sent group image conv=%s image=%s", open_conversation_id, image_path)


def _render_excel_preview_image(file_path: str) -> str:
    try:
        from PIL import Image, ImageDraw, ImageFont
    except Exception:
        return _render_excel_preview_image_subprocess(file_path)

    try:
        from openpyxl import load_workbook
    except Exception as exc:
        logger.warning("dingtalk: openpyxl unavailable for excel preview: %s", exc)
        return ""

    try:
        wb = load_workbook(file_path, read_only=True, data_only=True)
        ws = wb.active
        max_rows = min(ws.max_row or 1, 40)
        max_cols = min(ws.max_column or 1, 18)
        rows: list[list[str]] = []
        for row in ws.iter_rows(min_row=1, max_row=max_rows, min_col=1, max_col=max_cols, values_only=True):
            rows.append([_cell_to_text(value) for value in row])
        wb.close()
    except Exception as exc:
        logger.error("dingtalk: failed to read excel for preview path=%s err=%s", file_path, exc, exc_info=True)
        return ""

    if not rows:
        return ""

    font = _load_preview_font(17)
    header_font = _load_preview_font(18)
    padding_x = 10
    padding_y = 8
    row_h = 34
    max_cell_w = 180
    min_cell_w = 58
    col_widths: list[int] = []
    for col_idx in range(max_cols):
        width = min_cell_w
        for row in rows:
            text = row[col_idx] if col_idx < len(row) else ""
            bbox = ImageDraw.Draw(Image.new("RGB", (1, 1))).textbbox((0, 0), text[:20], font=font)
            width = max(width, min(max_cell_w, bbox[2] - bbox[0] + padding_x * 2))
        col_widths.append(width)

    title = f"{Path(file_path).name} 预览"
    table_w = sum(col_widths)
    title_h = 46
    img_w = max(table_w + 2, 640)
    img_h = title_h + row_h * len(rows) + 2
    image = Image.new("RGB", (img_w, img_h), "white")
    draw = ImageDraw.Draw(image)
    draw.rectangle((0, 0, img_w, title_h), fill="#f3f4f6")
    draw.text((12, 12), title, fill="#111827", font=header_font)

    y = title_h
    for r_idx, row in enumerate(rows):
        fill = "#ffffff" if r_idx % 2 else "#fafafa"
        if r_idx == 0:
            fill = "#e8f1ff"
        draw.rectangle((0, y, table_w, y + row_h), fill=fill)
        x = 0
        for c_idx, col_w in enumerate(col_widths):
            text = row[c_idx] if c_idx < len(row) else ""
            text = _truncate_for_width(draw, text, font, col_w - padding_x * 2)
            draw.rectangle((x, y, x + col_w, y + row_h), outline="#d1d5db")
            draw.text((x + padding_x, y + padding_y), text, fill="#111827", font=font)
            x += col_w
        y += row_h

    out_dir = Path(os.environ.get("DINGTALK_FILE_UPLOAD_DIR", "/home/ubuntu/clawwork-jagent/uploads-jagent"))
    out_path = out_dir / f"{Path(file_path).stem}_preview.png"
    image.save(out_path)
    return str(out_path)


def _render_excel_preview_image_subprocess(file_path: str) -> str:
    import subprocess
    script = Path("/tmp/render_excel_preview.py")
    script.write_text(_EXCEL_PREVIEW_SCRIPT)
    out_dir = Path(os.environ.get("DINGTALK_FILE_UPLOAD_DIR", "/home/ubuntu/clawwork-jagent/uploads-jagent"))
    out_path = out_dir / f"{Path(file_path).stem}_preview.png"
    python_bin = os.environ.get("EXCEL_PREVIEW_PYTHON") or "/usr/bin/python3"
    try:
        subprocess.run(
            [python_bin, str(script), file_path, str(out_path)],
            check=True,
            timeout=60,
            capture_output=True,
            text=True,
        )
        return str(out_path) if out_path.exists() else ""
    except Exception as exc:
        logger.error("dingtalk: excel preview subprocess failed: %s", exc, exc_info=True)
        return ""


def _cell_to_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d")
    text = str(value).replace("\n", " ").strip()
    return text


def _load_preview_font(size: int):
    from PIL import ImageFont

    candidates = [
        "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
        "/usr/share/fonts/truetype/noto/NotoSansCJK-Regular.ttc",
        "/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc",
        "/usr/share/fonts/truetype/wqy/wqy-microhei.ttc",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    ]
    for path in candidates:
        if Path(path).exists():
            return ImageFont.truetype(path, size)
    return ImageFont.load_default()


def _truncate_for_width(draw: ImageDraw.ImageDraw, text: str, font, max_width: int) -> str:
    if not text:
        return ""
    if draw.textbbox((0, 0), text, font=font)[2] <= max_width:
        return text
    value = text
    while value and draw.textbbox((0, 0), value + "...", font=font)[2] > max_width:
        value = value[:-1]
    return value + "..." if value else ""


_EXCEL_PREVIEW_SCRIPT = r'''
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from openpyxl import load_workbook
from PIL import Image, ImageDraw, ImageFont


def load_font(size):
    candidates = [
        "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
        "/usr/share/fonts/truetype/noto/NotoSansCJK-Regular.ttc",
        "/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc",
        "/usr/share/fonts/truetype/wqy/wqy-microhei.ttc",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    ]
    for path in candidates:
        if Path(path).exists():
            return ImageFont.truetype(path, size)
    return ImageFont.load_default()


def cell_to_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d")
    return str(value).replace("\n", " ").strip()


def truncate_for_width(draw, text, font, max_width):
    if not text:
        return ""
    if draw.textbbox((0, 0), text, font=font)[2] <= max_width:
        return text
    value = text
    while value and draw.textbbox((0, 0), value + "...", font=font)[2] > max_width:
        value = value[:-1]
    return value + "..." if value else ""


file_path = sys.argv[1]
out_path = sys.argv[2]
wb = load_workbook(file_path, read_only=True, data_only=True)
ws = wb.active
max_rows = min(ws.max_row or 1, 40)
max_cols = min(ws.max_column or 1, 18)
rows = []
for row in ws.iter_rows(min_row=1, max_row=max_rows, min_col=1, max_col=max_cols, values_only=True):
    rows.append([cell_to_text(value) for value in row])
wb.close()

font = load_font(17)
header_font = load_font(18)
padding_x = 10
padding_y = 8
row_h = 34
max_cell_w = 180
min_cell_w = 58
probe = ImageDraw.Draw(Image.new("RGB", (1, 1)))
col_widths = []
for col_idx in range(max_cols):
    width = min_cell_w
    for row in rows:
        text = row[col_idx] if col_idx < len(row) else ""
        bbox = probe.textbbox((0, 0), text[:20], font=font)
        width = max(width, min(max_cell_w, bbox[2] - bbox[0] + padding_x * 2))
    col_widths.append(width)

title = f"{Path(file_path).name} 预览"
table_w = sum(col_widths)
title_h = 46
img_w = max(table_w + 2, 640)
img_h = title_h + row_h * len(rows) + 2
image = Image.new("RGB", (img_w, img_h), "white")
draw = ImageDraw.Draw(image)
draw.rectangle((0, 0, img_w, title_h), fill="#f3f4f6")
draw.text((12, 12), title, fill="#111827", font=header_font)

y = title_h
for r_idx, row in enumerate(rows):
    fill = "#ffffff" if r_idx % 2 else "#fafafa"
    if r_idx == 0:
        fill = "#e8f1ff"
    draw.rectangle((0, y, table_w, y + row_h), fill=fill)
    x = 0
    for c_idx, col_w in enumerate(col_widths):
        text = row[c_idx] if c_idx < len(row) else ""
        text = truncate_for_width(draw, text, font, col_w - padding_x * 2)
        draw.rectangle((x, y, x + col_w, y + row_h), outline="#d1d5db")
        draw.text((x + padding_x, y + padding_y), text, fill="#111827", font=font)
        x += col_w
    y += row_h

image.save(out_path)
'''


def _looks_like_offer_followup_without_binding(text: str) -> bool:
    value = re.sub(r"@\S+", "", text or "").strip()
    compact = re.sub(r"[\s,，。.!！]+", "", value).lower()
    if not compact:
        return False
    if _OFFER_ID_RE.search(text or ""):
        return False
    if _EMAIL_RE.fullmatch(value):
        return True
    if len(compact) > 20:
        return False
    return compact in {
        "确认",
        "确认了",
        "ok",
        "okay",
        "没问题",
        "可以",
        "可以发",
        "可以发送",
        "同意",
        "好的",
        "好",
        "行",
        "发",
        "发吧",
        "发送",
        "发出",
        "确认发送",
    }


def _recent_offer_ids(conv_key: str, limit: int = 80) -> list[str]:
    try:
        with get_db() as db:
            rows = db.execute(
                select(ManagedConversationHistory.content)
                .where(ManagedConversationHistory.conversation_key == conv_key)
                .order_by(ManagedConversationHistory.seq_no.desc())
                .limit(limit)
            ).scalars().all()
    except Exception as exc:
        logger.error("dingtalk: failed to load recent offer ids conv=%s: %s", conv_key, exc)
        return []

    offer_ids: list[str] = []
    seen: set[str] = set()
    for content in rows:
        for offer_id in _OFFER_ID_RE.findall(content or ""):
            if offer_id not in seen:
                seen.add(offer_id)
                offer_ids.append(offer_id)
    return offer_ids


def _resolve_offer_from_reply(raw_data: dict, incoming_msg) -> dict:
    for message_id in _extract_reply_message_ids(raw_data, incoming_msg):
        offer = _lookup_offer_by_message_id(message_id)
        if offer:
            return offer
    return {}


def _resolve_offer_id_for_email_auth(text: str, bound_offer: dict, conv_key: str) -> str:
    if not _extract_emails(text):
        return ""
    offer_id = str((bound_offer or {}).get("offer_id") or "").strip()
    if offer_id:
        return offer_id
    explicit = _OFFER_ID_RE.findall(text or "")
    if len(set(explicit)) == 1:
        return explicit[0]
    pending_offer_id = _latest_email_prompt_offer_id(conv_key)
    if pending_offer_id:
        return pending_offer_id
    return ""


def _latest_email_prompt_offer_id(conv_key: str) -> str:
    try:
        with get_db() as db:
            rows = db.execute(
                select(ManagedConversationHistory.content)
                .where(ManagedConversationHistory.conversation_key == conv_key)
                .where(ManagedConversationHistory.role == "assistant")
                .order_by(ManagedConversationHistory.seq_no.desc())
                .limit(20)
            ).scalars().all()
    except Exception as exc:
        logger.error("dingtalk: failed to load latest email prompt conv=%s: %s", conv_key, exc)
        return ""
    for content in rows:
        value = content or ""
        if "请提供正确的候选人" not in value or "邮箱地址" not in value:
            continue
        offer_ids = _OFFER_ID_RE.findall(value)
        if len(set(offer_ids)) == 1:
            return offer_ids[0]
    return ""


def _create_offer_email_auth_from_message(
    *,
    text: str,
    offer_id: str,
    sender_id: str,
    conv_id: str,
    raw_data: dict,
    incoming_msg,
) -> dict:
    """Create a short-lived auth token only when the HR's real DingTalk message contains an email."""
    if not offer_id:
        return {}
    emails = _extract_emails(text)
    if len(emails) != 1:
        return {}

    auth_id = secrets.token_urlsafe(24)
    source_message_id = _extract_current_message_id(raw_data, incoming_msg)
    replied_message_id = ""
    reply_ids = _extract_reply_message_ids(raw_data, incoming_msg)
    if reply_ids:
        replied_message_id = reply_ids[0]
    expires_at = datetime.utcnow() + timedelta(minutes=_OFFER_EMAIL_AUTH_TTL_MINUTES)
    try:
        with get_db() as db:
            db.add(DingTalkOfferEmailAuth(
                auth_id=auth_id,
                offer_id=offer_id,
                email=emails[0],
                sender_id=sender_id,
                conversation_id=conv_id,
                source_message_id=source_message_id,
                replied_message_id=replied_message_id,
                expires_at=expires_at,
            ))
            db.commit()
        logger.info(
            "dingtalk: created offer email auth offer_id=%s sender=%s msg=%s reply=%s",
            offer_id,
            sender_id,
            source_message_id,
            replied_message_id,
        )
        return {"auth_id": auth_id, "email": emails[0], "offer_id": offer_id}
    except Exception as exc:
        logger.error("dingtalk: create offer email auth failed offer_id=%s: %s", offer_id, exc, exc_info=True)
        return {}


def _extract_emails(text: str) -> list[str]:
    seen: set[str] = set()
    emails: list[str] = []
    for match in _EMAIL_RE.findall(text or ""):
        email = match.strip().strip(".,;，。；、")
        key = email.lower()
        if key and key not in seen:
            seen.add(key)
            emails.append(email)
    return emails


def _extract_current_message_id(raw_data: dict, incoming_msg) -> str:
    msg_dict = {}
    try:
        msg_dict = incoming_msg.to_dict()
    except Exception:
        msg_dict = {}
    for source in (raw_data, msg_dict):
        if not isinstance(source, dict):
            continue
        for key in ("messageId", "message_id", "msgId", "msgid", "openMsgId", "processQueryKey"):
            value = source.get(key)
            if value:
                return str(value)
    return ""


def _lookup_offer_by_message_id(message_id: str) -> dict:
    try:
        with get_db() as db:
            row = db.execute(
                select(DingTalkOfferMessageMap).where(
                    DingTalkOfferMessageMap.message_id == message_id
                )
            ).scalar_one_or_none()
            if not row:
                return {}
            return {
                "message_id": row.message_id,
                "offer_id": row.offer_id,
                "conversation_id": row.conversation_id,
                "message_type": row.message_type,
                "title": row.title,
            }
    except Exception as exc:
        logger.error("dingtalk: failed to lookup offer by message_id=%s: %s", message_id, exc)
        return {}


def _extract_reply_message_ids(raw_data: dict, incoming_msg) -> list[str]:
    msg_dict = {}
    try:
        msg_dict = incoming_msg.to_dict()
    except Exception:
        msg_dict = {}

    ids: list[str] = []
    seen: set[str] = set()
    for source in (raw_data, msg_dict):
        for path, value in _walk_reply_like_values(source):
            for message_id in _message_ids_from_value(value):
                if message_id and message_id not in seen:
                    seen.add(message_id)
                    ids.append(message_id)
        for message_id in _top_level_reply_message_ids(source):
            if message_id and message_id not in seen:
                seen.add(message_id)
                ids.append(message_id)
    return ids


def _top_level_reply_message_ids(value: Any) -> list[str]:
    if not isinstance(value, dict):
        return []

    ids: list[str] = []
    for key, child in value.items():
        key_l = str(key).lower().replace("_", "")
        if key_l in {
            "originalprocessquerykey",
            "processquerykey",
            "originalmsgid",
            "msgid",
            "messageid",
            "openmsgid",
            "replymsgid",
            "quotemsgid",
            "referencemsgid",
        } and child:
            ids.append(str(child))
    return ids


def _message_ids_from_value(value: Any) -> list[str]:
    if isinstance(value, dict):
        ids = []
        for key, child in value.items():
            key_l = str(key).lower().replace("_", "")
            if key_l in {
                "msgid",
                "messageid",
                "openmsgid",
                "originalmsgid",
                "originmsgid",
                "parentmsgid",
                "replymsgid",
                "quotemsgid",
                "referencemsgid",
            } and child:
                ids.append(str(child))
            ids.extend(_message_ids_from_value(child))
        return ids
    if isinstance(value, list):
        ids = []
        for item in value:
            ids.extend(_message_ids_from_value(item))
        return ids
    return []


def _extract_reply_context(raw_data: dict, incoming_msg) -> str:
    """Extract DingTalk quote/reply metadata when the callback payload includes it."""
    candidates: list[tuple[str, Any]] = []
    msg_dict = {}
    try:
        msg_dict = incoming_msg.to_dict()
    except Exception:
        msg_dict = {}

    for source_name, source in (("raw", raw_data), ("message", msg_dict)):
        for path, value in _walk_reply_like_values(source):
            candidates.append((f"{source_name}.{path}", value))

    lines: list[str] = []
    seen: set[str] = set()
    for path, value in candidates:
        rendered = _render_reply_value(value)
        if not rendered:
            continue
        line = f"- {path}: {rendered}"
        if line in seen:
            continue
        seen.add(line)
        lines.append(line)
        if len(lines) >= 8:
            break
    return "\n".join(lines)


def _walk_reply_like_values(value: Any, path: str = "", depth: int = 0):
    if depth > 5:
        return
    if isinstance(value, dict):
        for key, child in value.items():
            child_path = f"{path}.{key}" if path else str(key)
            key_l = str(key).lower()
            if any(token in key_l for token in (
                "quote",
                "reply",
                "reference",
                "refer",
                "original",
                "parent",
                "source",
                "conversationmsgcontext",
            )):
                yield child_path, child
            yield from _walk_reply_like_values(child, child_path, depth + 1)
    elif isinstance(value, list):
        for idx, child in enumerate(value[:10]):
            yield from _walk_reply_like_values(child, f"{path}[{idx}]", depth + 1)


def _render_reply_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value.strip()[:1500]
    if isinstance(value, (int, float, bool)):
        return str(value)
    if isinstance(value, dict):
        selected = {}
        for key, child in value.items():
            key_l = str(key).lower()
            if any(token in key_l for token in (
                "msgid",
                "messageid",
                "title",
                "text",
                "content",
                "markdown",
                "sender",
                "nick",
            )):
                selected[key] = child
        if selected:
            return json.dumps(selected, ensure_ascii=False, default=str)[:1500]
    try:
        return json.dumps(value, ensure_ascii=False, default=str)[:1500]
    except TypeError:
        return str(value)[:1500]


def _reply(handler, incoming_msg, text: str) -> None:
    """用 ChatbotHandler.reply_text 把回复发回机器人消息所在会话。"""
    try:
        handler.reply_text(text, incoming_msg)
    except Exception as e:
        logger.error(f"dingtalk: reply_text failed: {e}", exc_info=True)


# ─── Stream client bootstrap ──────────────────────────────────
def _run_stream_client() -> None:
    import dingtalk_stream

    credential = dingtalk_stream.Credential(
        settings.dingtalk_client_id,
        settings.dingtalk_client_secret,
    )
    client = dingtalk_stream.DingTalkStreamClient(credential)
    handler = _ChatbotHandler().impl
    # 只订阅机器人消息 topic —— 不会和 JAgent 的 EventHandler（订阅审批事件）冲突
    client.register_callback_handler(
        dingtalk_stream.ChatbotMessage.TOPIC,
        handler,
    )
    logger.info("dingtalk: Stream client starting (robot chat topic only)")
    client.start_forever()


async def register(app: FastAPI) -> None:
    if not settings.dingtalk_client_id or not settings.dingtalk_client_secret:
        raise RuntimeError(
            "channels_enabled 包含 'dingtalk' 但 DINGTALK_CLIENT_ID/DINGTALK_CLIENT_SECRET 未配置"
        )

    global _main_loop, _client_thread
    _main_loop = asyncio.get_event_loop()
    _client_thread = threading.Thread(
        target=_run_stream_client, daemon=True, name="dingtalk-stream",
    )
    _client_thread.start()
    logger.info("dingtalk channel registered (Stream mode, robot chatbot topic)")
