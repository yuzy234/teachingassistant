"""
企业微信自建应用消息渠道
"""

import asyncio
import json
import logging
from pathlib import Path
import os
import re
import secrets
import shlex
import time
import xml.etree.ElementTree as ET
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import datetime
from hashlib import sha1
from typing import Optional

import httpx

from clawwork.config import settings
from clawwork.auth import is_system_admin
from clawwork.tasks.service import create_task, update_task_status
from clawwork.database import get_db
from clawwork.models import UserBinding, WorkTask
from clawwork.redis_client import redis_client
from clawwork.instance_manager import normalize_instance_user_id

logger = logging.getLogger(__name__)

_access_token_cache = {"token": "", "expires_at": 0}
_WORKSPACE_ID = "default"
_BINDING_CHANNEL = "wecom_app"
_MSG_PROCESSING_TTL_SECONDS = 300
_MSG_LOCK_HEARTBEAT_SECONDS = 60
_MSG_DONE_SENTINEL = "done"
_LOCK_ERROR_SENTINEL = "__lock_error__"
_FAMILIES_DIR = "/home/ubuntu/.openclaw-clawwork"
_PM_COMMAND_PREFIX = "/pm "
_FILE_BUFFER_EXPIRE_SECONDS = 600
_FINANCIAL_REDACTION_CONTEXT_TTL_SECONDS = 7200
_UPLOAD_TOKEN_TTL_SECONDS = 3600
_UPLOAD_MENU_EVENT_KEYS = {"UPLOAD_FILE", "upload_file", "上传文件"}
_INTENT_START_IMAGE_OCR = "start_image_ocr"
_INTENT_GROUP_ACTION = "group_action"
_INTENT_AGENT = "agent"
_INTENT_IGNORE = "ignore"
_FINANCIAL_INTENT_REDACT_START = "financial_redact_start"
_FINANCIAL_INTENT_RECOGNIZE_CONFIRM = "financial_recognize_confirm"
_FINANCIAL_INTENT_ADD_REDACTION = "add_redaction_instruction"
_FINANCIAL_INTENT_NORMAL_CHAT = "normal_chat"
_FINANCIAL_INTENT_ASK_CLARIFICATION = "ask_clarification"
_SUPPORTED_FINANCIAL_FILE_INTENTS = {
    _FINANCIAL_INTENT_REDACT_START,
    _FINANCIAL_INTENT_RECOGNIZE_CONFIRM,
    _FINANCIAL_INTENT_ADD_REDACTION,
    _FINANCIAL_INTENT_NORMAL_CHAT,
    _FINANCIAL_INTENT_ASK_CLARIFICATION,
}
_SUPPORTED_LLM_INTENTS = {
    _INTENT_START_IMAGE_OCR,
    _INTENT_GROUP_ACTION,
    _INTENT_AGENT,
    _INTENT_IGNORE,
}


@dataclass
class AppFileBuffer:
    paths: list[str] = field(default_factory=list)
    file_names: list[str] = field(default_factory=list)
    last_time: float = 0.0


@dataclass
class AppImageBuffer:
    paths: list[str] = field(default_factory=list)
    last_time: float = 0.0


_app_file_buffers: dict[str, AppFileBuffer] = {}
_app_image_buffers: dict[str, AppImageBuffer] = {}
_financial_redaction_contexts: dict[str, dict] = {}
_cleared_financial_redaction_manifests: dict[str, set[str]] = {}
_FINANCIAL_REDACTION_CONTEXT_CLEARED_MARKER = "[财报脱敏上下文已终止]"
_FINANCIAL_REDACTION_CLEAR_REASONS = {
    "new_redaction_started",
}
_upload_tokens: dict[str, tuple[str, float]] = {}


async def get_app_access_token() -> str:
    now = time.time()
    if _access_token_cache["token"] and _access_token_cache["expires_at"] > now + 300:
        return _access_token_cache["token"]

    async with httpx.AsyncClient() as client:
        resp = await client.get(
            "https://qyapi.weixin.qq.com/cgi-bin/gettoken",
            params={"corpid": settings.wecom_corp_id, "corpsecret": settings.wecom_app_secret},
            timeout=10,
        )
        data = resp.json()

    if data.get("errcode", 0) != 0:
        raise Exception(f"WeCom app token error: {data.get('errmsg')}")

    _access_token_cache["token"] = data["access_token"]
    _access_token_cache["expires_at"] = now + data.get("expires_in", 7200)
    return _access_token_cache["token"]


async def send_app_text_message(user_id: str, content: str) -> dict:
    token = await get_app_access_token()
    url = f"https://qyapi.weixin.qq.com/cgi-bin/message/send?access_token={token}"
    payload = {
        "touser": user_id,
        "msgtype": "text",
        "agentid": int(settings.wecom_app_agent_id),
        "text": {"content": content[:4000]},
        "safe": 0,
    }
    async with httpx.AsyncClient() as client:
        resp = await client.post(url, json=payload, timeout=10)
        data = resp.json()
    if data.get("errcode", 0) != 0:
        logger.error(f"send app message failed: {data}")
        raise RuntimeError(f"wecom send failed: errcode={data.get('errcode')} errmsg={data.get('errmsg')}")
    _raise_for_wecom_delivery_failure(data, "text")
    return data


def _raise_for_wecom_delivery_failure(send_data: dict, msgtype: str) -> None:
    failed_targets = {
        key: value
        for key, value in send_data.items()
        if key in {"invaliduser", "invalidparty", "invalidtag", "unlicenseduser"}
        and str(value or "").strip()
    }
    if failed_targets:
        raise RuntimeError(f"wecom {msgtype} delivery failed: {failed_targets}; response={send_data}")


async def safe_send_app_text_message(user_id: str, content: str) -> bool:
    try:
        await send_app_text_message(user_id, content)
        return True
    except Exception as e:
        logger.error(f"safe send app message failed for {user_id}: {e}")
        return False


async def send_app_file_message(user_id: str, file_path: str) -> dict:
    if not os.path.isfile(file_path):
        raise FileNotFoundError(file_path)
    token = await get_app_access_token()
    file_name = os.path.basename(file_path)
    async with httpx.AsyncClient(timeout=120) as client:
        with open(file_path, "rb") as f:
            upload_resp = await client.post(
                f"https://qyapi.weixin.qq.com/cgi-bin/media/upload?access_token={token}&type=file",
                files={"media": (file_name, f, "application/octet-stream")},
            )
        upload_data = upload_resp.json()
        if upload_data.get("errcode", 0) != 0:
            logger.error(f"upload app file failed: {upload_data}")
            raise RuntimeError(
                f"wecom file upload failed: errcode={upload_data.get('errcode')} errmsg={upload_data.get('errmsg')}"
            )
        media_id = upload_data.get("media_id", "")
        if not media_id:
            raise RuntimeError(f"wecom file upload missing media_id: {upload_data}")

        payload = {
            "touser": user_id,
            "msgtype": "file",
            "agentid": int(settings.wecom_app_agent_id),
            "file": {"media_id": media_id},
            "safe": 0,
        }
        send_resp = await client.post(
            f"https://qyapi.weixin.qq.com/cgi-bin/message/send?access_token={token}",
            json=payload,
            timeout=30,
        )
        send_data = send_resp.json()
    if send_data.get("errcode", 0) != 0:
        logger.error(f"send app file failed: {send_data}")
        raise RuntimeError(
            f"wecom file send failed: errcode={send_data.get('errcode')} errmsg={send_data.get('errmsg')}"
        )
    _raise_for_wecom_delivery_failure(send_data, "file")
    logger.info("send app file succeeded for %s: file=%s response=%s", user_id, file_name, send_data)
    return {"ok": True, "media_id": media_id, "response": send_data}


async def safe_send_app_file_message(user_id: str, file_path: str) -> bool:
    try:
        await send_app_file_message(user_id, file_path)
        return True
    except Exception as e:
        logger.error(f"safe send app file failed for {user_id}: {e}")
        return False


async def send_app_image_message(user_id: str, image_path: str) -> dict:
    if not os.path.isfile(image_path):
        raise FileNotFoundError(image_path)
    token = await get_app_access_token()
    image_name = os.path.basename(image_path)
    async with httpx.AsyncClient(timeout=120) as client:
        with open(image_path, "rb") as f:
            upload_resp = await client.post(
                f"https://qyapi.weixin.qq.com/cgi-bin/media/upload?access_token={token}&type=image",
                files={"media": (image_name, f, "application/octet-stream")},
            )
        upload_data = upload_resp.json()
        if upload_data.get("errcode", 0) != 0:
            logger.error(f"upload app image failed: {upload_data}")
            raise RuntimeError(
                f"wecom image upload failed: errcode={upload_data.get('errcode')} errmsg={upload_data.get('errmsg')}"
            )
        media_id = upload_data.get("media_id", "")
        if not media_id:
            raise RuntimeError(f"wecom image upload missing media_id: {upload_data}")

        payload = {
            "touser": user_id,
            "msgtype": "image",
            "agentid": int(settings.wecom_app_agent_id),
            "image": {"media_id": media_id},
            "safe": 0,
        }
        send_resp = await client.post(
            f"https://qyapi.weixin.qq.com/cgi-bin/message/send?access_token={token}",
            json=payload,
            timeout=30,
        )
        send_data = send_resp.json()
    if send_data.get("errcode", 0) != 0:
        logger.error(f"send app image failed: {send_data}")
        raise RuntimeError(
            f"wecom image send failed: errcode={send_data.get('errcode')} errmsg={send_data.get('errmsg')}"
        )
    _raise_for_wecom_delivery_failure(send_data, "image")
    logger.info("send app image succeeded for %s: image=%s response=%s", user_id, image_name, send_data)
    return {"ok": True, "media_id": media_id, "response": send_data}


async def safe_send_app_image_message(user_id: str, image_path: str) -> bool:
    try:
        await send_app_image_message(user_id, image_path)
        return True
    except Exception as e:
        logger.error(f"safe send app image failed for {user_id}: {e}")
        return False


async def send_app_template_card_message(
    user_id: str,
    *,
    title: str,
    description: str,
    task_id: str = "",
    button_text: str = "详情",
    source_desc: str = "Hagent",
    emphasis_title: str = "",
    emphasis_desc: str = "",
) -> dict:
    token = await get_app_access_token()
    card: dict = {
        "card_type": "text_notice",
        "source": {
            "icon_url": "",
            "desc": source_desc[:20],
            "desc_color": 0,
        },
        "main_title": {
            "title": title[:30],
            "desc": description[:32],
        },
        "sub_title_text": "已接收，正在执行。",
        "card_action": {
            "type": 1,
            "url": "https://work.weixin.qq.com",
        },
        "action_menu": {
            "desc": "操作",
            "action_list": [
                {
                    "text": (button_text or "详情")[:6],
                    "key": "view_progress",
                }
            ],
        },
    }
    if task_id:
        card["task_id"] = task_id[:128]
    if emphasis_title or emphasis_desc:
        card["emphasis_content"] = {
            "title": emphasis_title[:10],
            "desc": emphasis_desc[:15],
        }
    payload = {
        "touser": user_id,
        "msgtype": "template_card",
        "agentid": int(settings.wecom_app_agent_id),
        "template_card": card,
    }
    async with httpx.AsyncClient() as client:
        resp = await client.post(
            f"https://qyapi.weixin.qq.com/cgi-bin/message/send?access_token={token}",
            json=payload,
            timeout=10,
        )
        data = resp.json()
    if data.get("errcode", 0) != 0:
        logger.error(f"send app template card failed: {data}")
        raise RuntimeError(f"wecom card send failed: errcode={data.get('errcode')} errmsg={data.get('errmsg')}")
    return data


async def safe_send_app_template_card_message(user_id: str, **kwargs) -> bool:
    try:
        await send_app_template_card_message(user_id, **kwargs)
        return True
    except Exception as e:
        logger.error(f"safe send app template card failed for {user_id}: {e}")
        return False


async def update_app_template_card_message(
    response_code: str,
    user_id: str,
    *,
    button_text: str,
) -> dict:
    if not response_code:
        raise ValueError("response_code is required")
    token = await get_app_access_token()
    payload = {
        "userids": [user_id],
        "agentid": int(settings.wecom_app_agent_id),
        "response_code": response_code,
        "template_card": {
            "card_type": "text_notice",
            "source": {
                "icon_url": "",
                "desc": "Hagent",
                "desc_color": 0,
            },
            "main_title": {
                "title": "Agent 执行进度",
                "desc": button_text[:32],
            },
            "sub_title_text": button_text[:32],
            "card_action": {
                "type": 1,
                "url": "https://work.weixin.qq.com",
            },
            "action_menu": {
                "desc": "操作",
                "action_list": [
                    {
                        "text": "详情",
                        "key": "view_progress",
                    }
                ],
            },
        },
    }
    async with httpx.AsyncClient() as client:
        resp = await client.post(
            f"https://qyapi.weixin.qq.com/cgi-bin/message/update_template_card?access_token={token}",
            json=payload,
            timeout=10,
        )
        data = resp.json()
    if data.get("errcode", 0) != 0:
        logger.error(f"update app template card failed: {data}")
        raise RuntimeError(f"wecom card update failed: errcode={data.get('errcode')} errmsg={data.get('errmsg')}")
    return data


async def safe_update_app_template_card_message(response_code: str, user_id: str, *, button_text: str) -> bool:
    try:
        await update_app_template_card_message(response_code, user_id, button_text=button_text)
        return True
    except Exception as e:
        logger.error(f"safe update app template card failed for {user_id}: {e}")
        return False


async def _finish_progress_card(progress_state: dict, user_id: str, button_text: str) -> None:
    response_code = str(progress_state.get("response_code") or "").strip()
    if not response_code:
        logger.info("No wecom progress card response_code; skip card update")
        return
    if progress_state.get("card_updated"):
        return
    updated = await safe_update_app_template_card_message(response_code, user_id, button_text=button_text)
    if updated:
        progress_state["card_updated"] = True
        progress_state["card_update_text"] = button_text
        progress_state["updated_at"] = int(time.time())
        task_id = str(progress_state.get("task_id") or "")
        if task_id:
            _save_progress_card_state(task_id, progress_state)


def _message_state_key(from_user: str, msg_id: str) -> str:
    return f"clawwork:wecom_app:msg:{from_user}:{msg_id}"


def _progress_card_key(task_id: str) -> str:
    return f"clawwork:wecom_app:progress:{task_id}"


def _file_buffer_key(from_user: str) -> str:
    return from_user


def _get_or_create_app_file_buffer(key: str) -> AppFileBuffer:
    now = time.time()
    buf = _app_file_buffers.get(key)
    if buf and now - buf.last_time > _FILE_BUFFER_EXPIRE_SECONDS:
        buf.paths.clear()
        buf.file_names.clear()
    if not buf:
        buf = AppFileBuffer()
        _app_file_buffers[key] = buf
    return buf


def _flush_app_file_buffer(key: str) -> tuple[list[str], list[str]]:
    buf = _app_file_buffers.pop(key, None)
    if not buf:
        return [], []
    return buf.paths, buf.file_names


def _peek_app_file_buffer(key: str) -> tuple[list[str], list[str]]:
    buf = _app_file_buffers.get(key)
    if not buf:
        return [], []
    if time.time() - buf.last_time > _FILE_BUFFER_EXPIRE_SECONDS:
        logger.info(f"Expired wecom app file buffer dropped for {key}: {len(buf.paths)} files")
        _app_file_buffers.pop(key, None)
        return [], []
    return list(buf.paths), list(buf.file_names)


def _get_or_create_app_image_buffer(key: str) -> AppImageBuffer:
    now = time.time()
    buf = _app_image_buffers.get(key)
    if buf and now - buf.last_time > _FILE_BUFFER_EXPIRE_SECONDS:
        buf.paths.clear()
    if not buf:
        buf = AppImageBuffer()
        _app_image_buffers[key] = buf
    return buf


def _flush_app_image_buffer(key: str) -> list[str]:
    buf = _app_image_buffers.pop(key, None)
    if not buf:
        return []
    if time.time() - buf.last_time > _FILE_BUFFER_EXPIRE_SECONDS:
        logger.info(f"Expired wecom app image buffer dropped for {key}: {len(buf.paths)} images")
        return []
    return buf.paths


def _is_ocr_trigger_text(text: str) -> bool:
    normalized = (text or "").strip()
    if not normalized:
        return False
    return any(keyword and keyword in normalized for keyword in settings.ocr_trigger_keywords_list)


def _is_explicit_ocr_trigger_text(text: str) -> bool:
    return bool(re.fullmatch(r"(?i)\s*ocr\s*", text or ""))


async def _classify_message_intent(
    *,
    content: str,
    has_pending_images: bool,
    has_pending_files: bool,
    is_admin: bool,
) -> dict:
    if not settings.intent_llm_enabled:
        return {"intent": _INTENT_AGENT, "confidence": 0.0, "reason": "disabled"}

    gateway_url = (settings.intent_llm_gateway_url or settings.hermes_gateway_url or "").strip()
    gateway_token = (settings.intent_llm_gateway_token or settings.hermes_gateway_token or "").strip()
    if not gateway_url:
        return {"intent": _INTENT_AGENT, "confidence": 0.0, "reason": "not_configured"}

    payload = {
        "input": _intent_prompt(content, has_pending_images, has_pending_files, is_admin),
        "stream": False,
    }
    headers = {"Content-Type": "application/json"}
    if gateway_token:
        headers["Authorization"] = f"Bearer {gateway_token}"

    try:
        async with httpx.AsyncClient(timeout=settings.intent_llm_timeout_seconds) as client:
            resp = await client.post(f"{gateway_url.rstrip('/')}/v1/responses", json=payload, headers=headers)
            resp.raise_for_status()
            data = resp.json()
        result = _parse_intent_response(data)
    except Exception as exc:
        logger.warning("LLM intent classification failed: %s", exc)
        return {"intent": _INTENT_AGENT, "confidence": 0.0, "reason": "llm_error"}

    intent = str(result.get("intent") or "").strip()
    confidence = _safe_float(result.get("confidence"), 0.0)
    if intent not in _SUPPORTED_LLM_INTENTS:
        return {"intent": _INTENT_AGENT, "confidence": confidence, "reason": "unsupported_intent"}
    if confidence < settings.intent_llm_min_confidence:
        return {"intent": _INTENT_AGENT, "confidence": confidence, "reason": "low_confidence"}
    if intent == _INTENT_START_IMAGE_OCR and not has_pending_images:
        return {"intent": _INTENT_AGENT, "confidence": confidence, "reason": "no_pending_images"}
    return {"intent": intent, "confidence": confidence, "reason": str(result.get("reason") or "")[:200]}


def _intent_prompt(content: str, has_pending_images: bool, has_pending_files: bool, is_admin: bool) -> str:
    return f"""\
你是企业微信消息意图分类器。只返回 JSON，不要 Markdown，不要解释。

可选 intent：
- start_image_ocr：用户已经发了图片，现在用自然语言表示“发完了/开始处理/帮我识别/看一下这些图”等，应开始处理待识别图片。
- group_action：用户想创建群、拉群、建项目群，或让系统拉人进群。
- agent：普通 Agent 任务、问题、文件处理、项目管理、分析、查询等。
- ignore：寒暄、无动作、无法理解且不应触发动作。

上下文：
{{
  "content": {json.dumps(content, ensure_ascii=False)},
  "has_pending_images": {json.dumps(has_pending_images)},
  "has_pending_files": {json.dumps(has_pending_files)},
  "is_admin": {json.dumps(is_admin)}
}}

返回格式：
{{"intent":"agent","confidence":0.0,"reason":"简短原因"}}
"""


def _parse_intent_response(data: dict) -> dict:
    texts: list[str] = []
    if isinstance(data.get("output_text"), str):
        texts.append(data["output_text"])
    for item in data.get("output", []) or []:
        if not isinstance(item, dict):
            continue
        if item.get("type") == "message":
            for content in item.get("content", []) or []:
                if isinstance(content, dict) and isinstance(content.get("text"), str):
                    texts.append(content["text"])
        elif isinstance(item.get("content"), str):
            texts.append(item["content"])
    raw = "\n".join(texts).strip()
    if not raw:
        return {}
    if raw.startswith("```"):
        raw = re.sub(r"^```(?:json)?\s*", "", raw)
        raw = re.sub(r"\s*```$", "", raw)
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        match = re.search(r"\{.*\}", raw, re.S)
        if not match:
            return {}
        try:
            return json.loads(match.group(0))
        except json.JSONDecodeError:
            return {}


def _recent_financial_redaction_context(from_user: str, limit: int = 12) -> dict:
    cleared_manifests = _cleared_financial_redaction_manifests.get(from_user) or set()
    current = _financial_redaction_contexts.get(from_user) or {}
    current_manifest_path = str(current.get("manifest_path") or "")
    if current_manifest_path in cleared_manifests:
        _financial_redaction_contexts.pop(from_user, None)
        current = {}
    if current and time.time() - float(current.get("created_at") or 0) <= _FINANCIAL_REDACTION_CONTEXT_TTL_SECONDS:
        return current
    if current:
        _financial_redaction_contexts.pop(from_user, None)

    conv_key = _pm_runtime_user_id("", from_user)
    try:
        from clawwork.conversation_store import get_history_store
        _, history = get_history_store().get_for_request(
            conv_key,
            tail=limit,
            render_for_hermes=True,
        )
    except Exception as exc:
        logger.warning("Load financial redaction history failed for %s: %s", from_user, exc)
        return {}
    cleared_from_history: set[str] = set()
    for item in reversed(history or []):
        content = str((item or {}).get("content") or "")
        if "redaction_manifest_path:" not in content:
            continue
        manifest_path = _extract_financial_manifest_path(content)
        if not manifest_path:
            continue
        if _FINANCIAL_REDACTION_CONTEXT_CLEARED_MARKER in content:
            if _is_financial_redaction_clear_terminal(content):
                cleared_from_history.add(manifest_path)
                break
            continue
        if manifest_path:
            if manifest_path in cleared_manifests or manifest_path in cleared_from_history:
                continue
            return {
                "manifest_path": manifest_path,
                "redacted_pdf_path": _extract_financial_field(content, "redacted_pdf_path"),
                "content": content[:2000],
            }
    return {}


def _is_financial_context_completed(redaction_context: dict) -> bool:
    content = str((redaction_context or {}).get("content") or "")
    return "[财报识别已完成" in content or "excel_path:" in content


def _clear_financial_redaction_context(from_user: str, reason: str, manifest_path: str = "") -> None:
    current = _financial_redaction_contexts.pop(from_user, None) or {}
    manifest_path = str(manifest_path or current.get("manifest_path") or "")
    if not manifest_path and reason == "new_redaction_started":
        previous = _recent_financial_redaction_context(from_user)
        manifest_path = str(previous.get("manifest_path") or "")
    terminal = reason in _FINANCIAL_REDACTION_CLEAR_REASONS
    if manifest_path and terminal:
        _cleared_financial_redaction_manifests.setdefault(from_user, set()).add(manifest_path)
    if manifest_path:
        try:
            from clawwork.conversation_store import get_history_store
            task_conv_key = _financial_task_conv_key(from_user, manifest_path)
            message = {
                "role": "assistant",
                "content": (
                    f"{_FINANCIAL_REDACTION_CONTEXT_CLEARED_MARKER}\n"
                    f"redaction_manifest_path: {manifest_path}\n"
                    f"reason: {reason}"
                ),
            }
            get_history_store().append(
                _pm_runtime_user_id("", from_user),
                [message],
            )
            get_history_store().append(task_conv_key, [message])
        except Exception as exc:
            logger.warning("Save financial redaction context clear marker failed for %s: %s", from_user, exc)
    if current or manifest_path:
        logger.info("Cleared financial redaction context for %s: %s", from_user, reason)


def _safe_float(value, default: float) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _is_financial_ocr_request(text: str, file_names: list[str]) -> bool:
    haystack = f"{text}\n" + "\n".join(file_names)
    keywords = (
        "财报",
        "财务报表",
        "审计报告",
        "资产负债表",
        "利润表",
        "现金流量表",
    )
    return any(keyword in haystack for keyword in keywords)


def _is_financial_supported_file(file_name: str, path: str = "") -> bool:
    value = (file_name or path or "").lower()
    return value.endswith((".pdf", ".png", ".jpg", ".jpeg", ".tif", ".tiff", ".bmp", ".webp"))


def _looks_like_financial_file_name(file_names: list[str]) -> bool:
    haystack = "\n".join(file_names)
    keywords = (
        "财报",
        "财务报表",
        "审计报告",
        "资产负债表",
        "利润表",
        "现金流量表",
        "现金流表",
        "报表",
    )
    return any(keyword in haystack for keyword in keywords)


def _detect_financial_file_intent_by_rule(text: str, file_names: list[str]) -> str:
    if not file_names:
        return ""
    value = re.sub(r"\s+", "", text or "")
    names = [str(name or "") for name in file_names]
    has_supported_file = any(_is_financial_supported_file(name) for name in names)
    if not has_supported_file:
        return ""
    if _is_explicit_ocr_trigger_text(text):
        return _FINANCIAL_INTENT_REDACT_START
    if any(keyword in value for keyword in ("补充脱敏", "补打码", "补马赛克", "也打码", "也脱敏", "重新脱敏", "重新打码", "把", "公司名")) and any(
        keyword in value for keyword in ("脱敏", "打码", "马赛克", "遮住", "隐藏")
    ):
        return _FINANCIAL_INTENT_ADD_REDACTION
    if _is_financial_ocr_request(text, names):
        return _FINANCIAL_INTENT_REDACT_START
    if _looks_like_financial_file_name(names) and any(
        keyword in value
        for keyword in ("开始", "处理", "看一下", "看看", "识别", "提取", "搞一下", "弄一下", "可以", "ok", "OK")
    ):
        return _FINANCIAL_INTENT_REDACT_START
    return ""


def _extract_financial_manifest_path(text: str) -> str:
    match = re.search(r"redaction_manifest_path:\s*(\S+)", text or "")
    if not match:
        return ""
    path = match.group(1).strip()
    return path if path and os.path.isfile(path) else ""


def _extract_financial_field(text: str, field_name: str) -> str:
    match = re.search(rf"{re.escape(field_name)}:\s*(\S+)", text or "")
    return match.group(1).strip() if match else ""


def _confirmed_redacted_file_path(manifest_path: str, redacted_pdf_path: str = "") -> str:
    manifest = Path(manifest_path).expanduser() if manifest_path else None
    manifest_data = _load_financial_manifest_for_context(manifest) if manifest else {}
    if redacted_pdf_path and os.path.isfile(redacted_pdf_path) and _redacted_pdf_matches_context_manifest(redacted_pdf_path, manifest_data):
        return redacted_pdf_path
    if manifest and manifest.is_file():
        candidates = sorted(manifest.parent.glob("redacted_preview_pages_*.pdf"))
        candidates = [path for path in candidates if path.is_file()]
        if len(candidates) == 1:
            return str(candidates[0])
    if redacted_pdf_path and os.path.isfile(redacted_pdf_path) and not manifest_data:
        return redacted_pdf_path
    return ""


def _load_financial_manifest_for_context(manifest_path: Path | None) -> dict:
    if not manifest_path or not manifest_path.is_file():
        return {}
    try:
        return json.loads(manifest_path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def _redacted_pdf_matches_context_manifest(pdf_path: str, manifest: dict) -> bool:
    if not manifest or not str(pdf_path).lower().endswith(".pdf"):
        return True
    redacted_pages = manifest.get("redacted_pages", [])
    if not isinstance(redacted_pages, list) or not redacted_pages:
        return True
    page_count = _context_pdf_page_count(pdf_path)
    return page_count == len(redacted_pages)


def _context_pdf_page_count(pdf_path: str) -> int:
    try:
        import fitz

        document = fitz.open(pdf_path)
        try:
            return int(document.page_count)
        finally:
            document.close()
    except Exception:
        return -1


def _is_financial_redaction_clear_terminal(text: str) -> bool:
    match = re.search(r"reason:\s*(\S+)", text or "")
    return bool(match and match.group(1).strip() in _FINANCIAL_REDACTION_CLEAR_REASONS)


def _financial_task_conv_key(from_user: str, manifest_path: str) -> str:
    digest = sha1(manifest_path.encode("utf-8")).hexdigest()[:12]
    return f"wecom_app:financial:{from_user}:{digest}"


async def _classify_financial_file_intent(text: str, file_names: list[str], file_paths: list[str]) -> dict:
    rule_intent = _detect_financial_file_intent_by_rule(text, file_names)
    if rule_intent:
        return {"intent": rule_intent, "confidence": 1.0, "reason": "rule"}

    if not file_paths:
        return {"intent": _FINANCIAL_INTENT_NORMAL_CHAT, "confidence": 0.0, "reason": "no_files"}
    if not any(_is_financial_supported_file(name, path) for name, path in zip(file_names, file_paths)):
        return {"intent": _FINANCIAL_INTENT_NORMAL_CHAT, "confidence": 1.0, "reason": "unsupported_file_type"}
    if not settings.intent_llm_enabled:
        return {"intent": _FINANCIAL_INTENT_ASK_CLARIFICATION, "confidence": 0.0, "reason": "disabled"}

    gateway_url = (settings.intent_llm_gateway_url or settings.hermes_gateway_url or "").strip()
    gateway_token = (settings.intent_llm_gateway_token or settings.hermes_gateway_token or "").strip()
    if not gateway_url:
        return {"intent": _FINANCIAL_INTENT_ASK_CLARIFICATION, "confidence": 0.0, "reason": "not_configured"}

    file_summary = [
        {
            "file_name": name,
            "path": path,
            "extension": Path(name or path).suffix.lower(),
        }
        for name, path in list(zip(file_names, file_paths))[:5]
    ]
    prompt = (
        "你是企业微信财报 OCR 文件路由器。只返回 JSON，不要 Markdown，不要解释。\n\n"
        "intent 只能是：\n"
        "- financial_redact_start：用户上传了 PDF/图片，想识别、提取、OCR、处理财报/审计报告/财务报表；第一步应先脱敏并发送预览。\n"
        "- financial_recognize_confirm：用户在脱敏预览后确认可以识别、开始识别、生成 Excel。\n"
        "- add_redaction_instruction：用户补充哪些公司名、人名、章、签名、字段也要脱敏或重新打码。\n"
        "- normal_chat：和财报 OCR 无关，应交给普通 Agent。\n"
        "- ask_clarification：有 PDF/图片文件，但无法判断要做财报 OCR 还是普通处理。\n\n"
        "判断规则：\n"
        "- 文件名含审计报告、财报、财务报表、资产负债表、利润表、现金流量表，且用户说看下/处理/识别/开始，选 financial_redact_start。\n"
        "- 只要是财报识别相关，必须先选 financial_redact_start，不要直接 normal_chat。\n"
        "- 用户只是问系统能力、聊天或项目问题，选 normal_chat。\n\n"
        f"用户消息：{text or '无'}\n"
        f"文件：{json.dumps(file_summary, ensure_ascii=False)}\n\n"
        "返回格式：{\"intent\":\"financial_redact_start|financial_recognize_confirm|add_redaction_instruction|normal_chat|ask_clarification\",\"confidence\":0.0,\"reason\":\"简短原因\"}"
    )
    payload = {
        "input": [{"role": "user", "content": [{"type": "input_text", "text": prompt}]}],
        "stream": False,
    }
    headers = {"Content-Type": "application/json"}
    if gateway_token:
        headers["Authorization"] = f"Bearer {gateway_token}"

    try:
        async with httpx.AsyncClient(timeout=settings.intent_llm_timeout_seconds) as client:
            resp = await client.post(f"{gateway_url.rstrip('/')}/v1/responses", json=payload, headers=headers)
            resp.raise_for_status()
            data = resp.json()
        result = _parse_intent_response(data)
    except Exception as exc:
        logger.warning("Financial file intent classification failed: %s", exc)
        return {"intent": _FINANCIAL_INTENT_ASK_CLARIFICATION, "confidence": 0.0, "reason": "llm_error"}

    intent = str(result.get("intent") or "").strip()
    confidence = _safe_float(result.get("confidence"), 0.0)
    if intent not in _SUPPORTED_FINANCIAL_FILE_INTENTS:
        return {"intent": _FINANCIAL_INTENT_ASK_CLARIFICATION, "confidence": confidence, "reason": "unsupported_intent"}
    if confidence < settings.intent_llm_min_confidence:
        return {"intent": _FINANCIAL_INTENT_ASK_CLARIFICATION, "confidence": confidence, "reason": "low_confidence"}
    return {"intent": intent, "confidence": confidence, "reason": str(result.get("reason") or "")[:200]}


async def _classify_financial_followup_intent(text: str, redaction_context: dict) -> dict:
    value = re.sub(r"\s+", "", text or "")
    if not redaction_context:
        return {"intent": _FINANCIAL_INTENT_NORMAL_CHAT, "confidence": 0.0, "reason": "no_redaction_context"}
    if _is_financial_context_completed(redaction_context):
        return {"intent": _FINANCIAL_INTENT_NORMAL_CHAT, "confidence": 0.0, "reason": "completed_context"}
    if value.lower() in {"确认", "可以", "可以了", "没问题", "没问题了", "ok", "okay", "好", "好的", "开始", "开始吧"}:
        return {"intent": _FINANCIAL_INTENT_RECOGNIZE_CONFIRM, "confidence": 1.0, "reason": "short_confirm_rule"}
    if any(keyword in value for keyword in ("确认识别", "可以识别", "开始识别", "识别吧", "生成excel", "生成Excel", "导出excel", "导出Excel")):
        return {"intent": _FINANCIAL_INTENT_RECOGNIZE_CONFIRM, "confidence": 1.0, "reason": "rule"}
    if any(keyword in value for keyword in ("补充脱敏", "补打码", "补马赛克", "也打码", "也脱敏", "重新脱敏", "重新打码")) or (
        any(keyword in value for keyword in ("脱敏", "打码", "马赛克", "遮住", "隐藏"))
        and any(keyword in value for keyword in ("公司", "人名", "姓名", "章", "签名", "字段", "金额"))
    ):
        return {"intent": _FINANCIAL_INTENT_ADD_REDACTION, "confidence": 1.0, "reason": "rule"}
    if not settings.intent_llm_enabled:
        return {"intent": _FINANCIAL_INTENT_NORMAL_CHAT, "confidence": 0.0, "reason": "disabled"}

    gateway_url = (settings.intent_llm_gateway_url or settings.hermes_gateway_url or "").strip()
    gateway_token = (settings.intent_llm_gateway_token or settings.hermes_gateway_token or "").strip()
    if not gateway_url:
        return {"intent": _FINANCIAL_INTENT_NORMAL_CHAT, "confidence": 0.0, "reason": "not_configured"}

    prompt = (
        "你是企业微信财报 OCR 脱敏预览后的后续消息分类器。只返回 JSON，不要 Markdown，不要解释。\n\n"
        "intent 只能是：\n"
        "- financial_recognize_confirm：用户确认脱敏预览可以，要求开始识别、生成 Excel、导出结果。\n"
        "- add_redaction_instruction：用户补充还要脱敏/打码/马赛克的公司名、人名、章、签名或字段。\n"
        "- normal_chat：普通聊天或和当前财报脱敏预览无关。\n"
        "- ask_clarification：无法判断。\n\n"
        f"最近脱敏上下文：{json.dumps(redaction_context, ensure_ascii=False)[:2000]}\n"
        f"用户消息：{text or '无'}\n\n"
        "返回格式：{\"intent\":\"financial_recognize_confirm|add_redaction_instruction|normal_chat|ask_clarification\",\"confidence\":0.0,\"reason\":\"简短原因\"}"
    )
    payload = {
        "input": [{"role": "user", "content": [{"type": "input_text", "text": prompt}]}],
        "stream": False,
    }
    headers = {"Content-Type": "application/json"}
    if gateway_token:
        headers["Authorization"] = f"Bearer {gateway_token}"

    try:
        async with httpx.AsyncClient(timeout=settings.intent_llm_timeout_seconds) as client:
            resp = await client.post(f"{gateway_url.rstrip('/')}/v1/responses", json=payload, headers=headers)
            resp.raise_for_status()
            data = resp.json()
        result = _parse_intent_response(data)
    except Exception as exc:
        logger.warning("Financial followup intent classification failed: %s", exc)
        return {"intent": _FINANCIAL_INTENT_NORMAL_CHAT, "confidence": 0.0, "reason": "llm_error"}

    intent = str(result.get("intent") or "").strip()
    confidence = _safe_float(result.get("confidence"), 0.0)
    if intent not in {
        _FINANCIAL_INTENT_RECOGNIZE_CONFIRM,
        _FINANCIAL_INTENT_ADD_REDACTION,
        _FINANCIAL_INTENT_NORMAL_CHAT,
        _FINANCIAL_INTENT_ASK_CLARIFICATION,
    }:
        return {"intent": _FINANCIAL_INTENT_NORMAL_CHAT, "confidence": confidence, "reason": "unsupported_intent"}
    if confidence < settings.intent_llm_min_confidence:
        return {"intent": _FINANCIAL_INTENT_NORMAL_CHAT, "confidence": confidence, "reason": "low_confidence"}
    return {"intent": intent, "confidence": confidence, "reason": str(result.get("reason") or "")[:200]}


async def _run_financial_ocr_script(
    *,
    phase: str,
    input_paths: list[str],
    user_message: str,
    redaction_manifest_path: str = "",
    confirmed_redacted_file_path: str = "",
    progress_user: str = "",
) -> dict:
    script = os.environ.get(
        "FINANCIAL_OCR_SCRIPT",
        "/home/invest/.hermes/skills/haitang/financial-report-ocr/scripts/ocr.sh",
    )
    if not os.path.isfile(script):
        raise FileNotFoundError(f"financial OCR script not found: {script}")
    if not input_paths:
        raise ValueError("input_paths is required")

    env = {
        **os.environ,
        "FINANCIAL_OCR_PHASE": phase,
        "ORCHESTRATOR": "0",
        "OUTPUT_FORMAT": "excel,json",
        "OUTPUT_DIR": os.environ.get("FINANCIAL_OCR_OUTPUT_DIR", "/tmp/financial-report-ocr"),
    }
    if user_message.strip():
        env["FINANCIAL_OCR_USER_MESSAGE"] = user_message.strip()
    if redaction_manifest_path:
        env["FINANCIAL_OCR_REDACTION_MANIFEST"] = redaction_manifest_path
    if confirmed_redacted_file_path:
        env["FINANCIAL_OCR_CONFIRMED_REDACTED_FILE"] = confirmed_redacted_file_path

    proc = await asyncio.create_subprocess_exec(
        "bash",
        script,
        *input_paths,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=env,
    )
    timeout = int(os.environ.get("FINANCIAL_OCR_CHANNEL_TIMEOUT", "2400"))
    try:
        stdout, stderr = await _communicate_with_progress(
            proc,
            timeout=timeout,
            progress_user=progress_user,
            phase=phase,
        )
    except asyncio.TimeoutError as exc:
        proc.kill()
        await proc.communicate()
        raise RuntimeError(f"financial OCR {phase} timed out after {timeout}s") from exc

    out = stdout.decode("utf-8", errors="replace")
    err = stderr.decode("utf-8", errors="replace")
    if proc.returncode != 0:
        raise RuntimeError(f"financial OCR {phase} failed: {err[-1000:] or out[-1000:]}")
    for line in reversed(out.splitlines()):
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            return json.loads(line)
        except json.JSONDecodeError:
            continue
    raise RuntimeError(f"financial OCR {phase} returned no JSON")


async def _communicate_with_progress(
    proc: asyncio.subprocess.Process,
    *,
    timeout: int,
    progress_user: str,
    phase: str,
) -> tuple[bytes, bytes]:
    task = asyncio.create_task(proc.communicate())
    start = time.monotonic()
    progress_interval = int(os.environ.get("FINANCIAL_OCR_PROGRESS_INTERVAL", "180"))
    progress_interval = max(60, progress_interval)
    next_progress = start + progress_interval
    try:
        while True:
            remaining = timeout - (time.monotonic() - start)
            if remaining <= 0:
                raise asyncio.TimeoutError
            wait_for = min(remaining, max(0.1, next_progress - time.monotonic()))
            done, _ = await asyncio.wait({task}, timeout=wait_for)
            if done:
                return task.result()
            if progress_user and time.monotonic() >= next_progress:
                elapsed_minutes = max(1, int((time.monotonic() - start) // 60))
                if phase == "redact_only":
                    message = f"脱敏仍在处理中，已运行约 {elapsed_minutes} 分钟。文件页数较多时会更慢，请稍等。"
                else:
                    message = f"财报识别仍在处理中，已运行约 {elapsed_minutes} 分钟，请稍等。"
                with suppress(Exception):
                    await safe_send_app_text_message(progress_user, message)
                next_progress = time.monotonic() + progress_interval
    finally:
        if not task.done():
            task.cancel()
            with suppress(Exception):
                await task


async def _start_financial_redaction(
    *,
    from_user: str,
    input_paths: list[str],
    file_names: list[str],
    user_message: str,
) -> str:
    _clear_financial_redaction_context(from_user, "new_redaction_started")
    await safe_send_app_text_message(from_user, "正在筛选财报页并做脱敏处理，完成后会把脱敏预览发给你确认。")
    result = await _run_financial_ocr_script(
        phase="redact_only",
        input_paths=input_paths,
        user_message=user_message,
        progress_user=from_user,
    )
    if not result.get("success"):
        raise RuntimeError(result.get("error") or "redaction failed")

    outputs = result.get("outputs", {}) or {}
    redaction = result.get("redaction", {}) or {}
    manifest_path = str(outputs.get("redaction_manifest_path") or "")
    redacted_pdf_path = str(outputs.get("redacted_pdf_path") or "")
    redacted_pages = redaction.get("redacted_pages", []) or []

    delivered = False
    if redacted_pdf_path and os.path.isfile(redacted_pdf_path):
        delivered = await safe_send_app_file_message(from_user, redacted_pdf_path)
    if not delivered:
        for page in redacted_pages[:8]:
            path = str(page.get("redacted_image_path") or "")
            if path and os.path.isfile(path):
                delivered = await safe_send_app_image_message(from_user, path) or delivered
    await safe_send_app_text_message(
        from_user,
        "财报页脱敏预览已生成。确认无误可回复「确认识别」；如果还需要补充脱敏要求，直接说明。",
    )
    redacted_page_lines = "\n".join(
        f"  - page {page.get('page_no')}: {page.get('redacted_image_path')}"
        for page in redacted_pages
    )
    context_text = (
        "[财报脱敏预览已生成，已发送给用户]\n"
        f"redaction_manifest_path: {manifest_path}\n"
        f"redacted_pdf_path: {redacted_pdf_path}\n"
        f"source_paths: {json.dumps(input_paths, ensure_ascii=False)}\n"
        f"file_names: {json.dumps(file_names, ensure_ascii=False)}\n"
        f"redacted_pages:\n{redacted_page_lines}\n"
        "后续如果用户确认识别，请使用 FINANCIAL_OCR_PHASE=recognize_redacted "
        "和 FINANCIAL_OCR_REDACTION_MANIFEST 调用 financial-report-ocr；"
        "如果用户补充脱敏要求，请先处理补充脱敏，不要直接识别。\n"
        f"[用户原始要求]：{user_message}"
    )
    _financial_redaction_contexts[from_user] = {
        "created_at": time.time(),
        "manifest_path": manifest_path,
        "redacted_pdf_path": redacted_pdf_path,
        "source_paths": input_paths,
        "file_names": file_names,
        "content": context_text[:3000],
    }
    try:
        from clawwork.conversation_store import get_history_store
        task_conv_key = _financial_task_conv_key(from_user, manifest_path)
        messages = [
            {"role": "user", "content": user_message},
            {"role": "assistant", "content": context_text},
        ]
        get_history_store().append(
            _pm_runtime_user_id("", from_user),
            messages,
        )
        get_history_store().append(task_conv_key, messages)
    except Exception as exc:
        logger.warning("Save financial redaction context failed for %s: %s", from_user, exc)
    return context_text


async def _start_financial_recognition(
    *,
    from_user: str,
    manifest_path: str,
    redacted_pdf_path: str = "",
    user_message: str,
) -> str:
    await safe_send_app_text_message(from_user, "正在基于已脱敏文件识别财报数据，完成后会发送 Excel。")
    confirmed_redacted_path = _confirmed_redacted_file_path(manifest_path, redacted_pdf_path)
    result = await _run_financial_ocr_script(
        phase="recognize_redacted",
        input_paths=[confirmed_redacted_path or manifest_path],
        user_message=user_message,
        redaction_manifest_path=manifest_path,
        confirmed_redacted_file_path=confirmed_redacted_path,
        progress_user=from_user,
    )
    if not result.get("success"):
        raise RuntimeError(result.get("error") or "financial recognition failed")
    outputs = result.get("outputs", {}) or {}
    excel_path = str(outputs.get("excel_path") or "")
    if excel_path and os.path.isfile(excel_path):
        await safe_send_app_file_message(from_user, excel_path)
    await safe_send_app_text_message(from_user, "财报识别已完成，Excel 已发送。")
    context_text = (
        "[财报识别已完成，已发送给用户]\n"
        f"redaction_manifest_path: {manifest_path}\n"
        f"confirmed_redacted_file_path: {confirmed_redacted_path}\n"
        f"excel_path: {excel_path}\n"
        f"[用户确认消息]：{user_message}"
    )
    _financial_redaction_contexts[from_user] = {
        "created_at": time.time(),
        "manifest_path": manifest_path,
        "redacted_pdf_path": confirmed_redacted_path,
        "source_paths": [],
        "file_names": [],
        "content": context_text[:3000],
    }
    try:
        from clawwork.conversation_store import get_history_store
        task_conv_key = _financial_task_conv_key(from_user, manifest_path)
        messages = [
            {"role": "user", "content": user_message},
            {"role": "assistant", "content": context_text},
        ]
        get_history_store().append(_pm_runtime_user_id("", from_user), messages)
        get_history_store().append(task_conv_key, messages)
    except Exception as exc:
        logger.warning("Save financial recognition context failed for %s: %s", from_user, exc)
    return context_text


async def _append_financial_redaction(
    *,
    from_user: str,
    manifest_path: str,
    user_message: str,
) -> str:
    await safe_send_app_text_message(from_user, "正在根据补充要求继续脱敏，完成后会发送新版预览。")
    result = await _run_financial_ocr_script(
        phase="redact_append",
        input_paths=[manifest_path],
        user_message=user_message,
        redaction_manifest_path=manifest_path,
        progress_user=from_user,
    )
    if not result.get("success"):
        raise RuntimeError(result.get("error") or "append redaction failed")

    outputs = result.get("outputs", {}) or {}
    redaction = result.get("redaction", {}) or {}
    new_manifest_path = str(outputs.get("redaction_manifest_path") or "")
    redacted_pdf_path = str(outputs.get("redacted_pdf_path") or "")
    redacted_pages = redaction.get("redacted_pages", []) or []

    delivered = False
    if redacted_pdf_path and os.path.isfile(redacted_pdf_path):
        delivered = await safe_send_app_file_message(from_user, redacted_pdf_path)
    if not delivered:
        for page in redacted_pages[:8]:
            path = str(page.get("redacted_image_path") or "")
            if path and os.path.isfile(path):
                delivered = await safe_send_app_image_message(from_user, path) or delivered
    await safe_send_app_text_message(
        from_user,
        "新版脱敏预览已生成。确认无误可回复「确认识别」；如果还需要补充脱敏要求，继续直接说明。",
    )
    redacted_page_lines = "\n".join(
        f"  - page {page.get('page_no')}: {page.get('redacted_image_path')}"
        for page in redacted_pages
    )
    context_text = (
        "[财报补充脱敏预览已生成，已发送给用户]\n"
        f"redaction_manifest_path: {new_manifest_path}\n"
        f"previous_redaction_manifest_path: {manifest_path}\n"
        f"redacted_pdf_path: {redacted_pdf_path}\n"
        f"redacted_pages:\n{redacted_page_lines}\n"
        "后续如果用户确认识别，请使用最新版 redaction_manifest_path 调用 recognize_redacted。\n"
        f"[用户补充要求]：{user_message}"
    )
    _financial_redaction_contexts[from_user] = {
        "created_at": time.time(),
        "manifest_path": new_manifest_path,
        "redacted_pdf_path": redacted_pdf_path,
        "source_paths": [],
        "file_names": [],
        "content": context_text[:3000],
    }
    try:
        from clawwork.conversation_store import get_history_store
        task_conv_key = _financial_task_conv_key(from_user, new_manifest_path)
        messages = [
            {"role": "user", "content": user_message},
            {"role": "assistant", "content": context_text},
        ]
        get_history_store().append(
            _pm_runtime_user_id("", from_user),
            messages,
        )
        get_history_store().append(task_conv_key, messages)
    except Exception as exc:
        logger.warning("Save appended financial redaction context failed for %s: %s", from_user, exc)
    return context_text


def register_uploaded_image(from_user: str, image_path: str) -> int:
    key = _file_buffer_key(from_user)
    buf = _get_or_create_app_image_buffer(key)
    buf.paths.append(image_path)
    buf.last_time = time.time()
    return len(buf.paths)


def create_upload_token(from_user: str) -> str:
    token = secrets.token_urlsafe(24)
    _upload_tokens[token] = (from_user, time.time() + _UPLOAD_TOKEN_TTL_SECONDS)
    return token


def resolve_upload_token(token: str) -> str:
    item = _upload_tokens.get(token)
    if not item:
        return ""
    from_user, expires_at = item
    if expires_at < time.time():
        _upload_tokens.pop(token, None)
        return ""
    return from_user


def build_upload_url(from_user: str) -> str:
    base = (settings.public_base_url or "https://work.yubinglabs.com").rstrip("/")
    token = create_upload_token(from_user)
    return f"{base}/wecom/upload?token={token}"


def register_uploaded_file(from_user: str, file_path: str, file_name: str) -> int:
    key = _file_buffer_key(from_user)
    buf = _get_or_create_app_file_buffer(key)
    buf.paths.append(file_path)
    buf.file_names.append(file_name)
    buf.last_time = time.time()
    return len(buf.paths)


def _save_progress_card_state(task_id: str, state: dict):
    if not task_id:
        return
    try:
        redis_client.setex(
            _progress_card_key(task_id),
            24 * 3600,
            json.dumps(state, ensure_ascii=False),
        )
    except Exception as e:
        logger.error(f"Failed to save wecom progress card state {task_id}: {e}")


def _load_progress_card_state(task_id: str) -> dict:
    if not task_id:
        return {}
    try:
        raw = redis_client.get(_progress_card_key(task_id))
        if not raw:
            return {}
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8", errors="replace")
        return json.loads(raw)
    except Exception as e:
        logger.error(f"Failed to load wecom progress card state {task_id}: {e}")
        return {}


def _progress_detail_text(state: dict) -> str:
    status = state.get("status") or "running"
    status_label = {
        "running": "处理中",
        "done": "已完成",
        "failed": "处理失败",
    }.get(status, status)
    lines = [
        f"执行状态：{status_label}",
        f"任务：{state.get('title') or '-'}",
    ]
    current = state.get("current") or ""
    if current:
        lines.append(f"当前步骤：{current}")
    steps = state.get("steps") or []
    if steps:
        lines.append("")
        lines.append("步骤记录：")
        for item in steps[-12:]:
            marker = "完成" if item.get("status") == "done" else "进行中"
            lines.append(f"- {marker} {item.get('name') or item.get('tool') or '-'}")
    if state.get("result"):
        lines.append("")
        lines.append(f"结果摘要：{state['result'][:500]}")
    if state.get("error"):
        lines.append("")
        lines.append(f"错误：{state['error'][:500]}")
    return "\n".join(lines)


async def _handle_template_card_event(msg: dict):
    if msg.get("event") not in {"template_card_event", "template_card_menu_event"}:
        return
    event_key = msg.get("event_key", "")
    task_id = msg.get("task_id", "")
    response_code = msg.get("response_code", "")
    from_user = msg.get("from_user", "")
    if event_key != "view_progress":
        logger.info(f"Ignoring wecom template card event key={event_key} task_id={task_id}")
        return
    state = _load_progress_card_state(task_id)
    if not state:
        await safe_send_app_text_message(from_user, "暂未找到这次执行的进度记录，可能已过期。")
        return
    await safe_send_app_text_message(from_user, _progress_detail_text(state))


async def _handle_upload_menu_event(msg: dict) -> bool:
    if msg.get("event") != "click":
        return False
    event_key = msg.get("event_key", "")
    logger.info(f"WeCom app click event from {msg.get('from_user', '')}: key={event_key}")
    if event_key not in _UPLOAD_MENU_EVENT_KEYS:
        # Current WeCom admin UI may auto-generate opaque keys for custom
        # menus. Treat all app click menu events as upload entrypoints for now.
        logger.info(f"Treating unrecognized wecom click key as upload entrypoint: {event_key}")
    from_user = msg.get("from_user", "")
    if not from_user:
        return True
    await safe_send_app_text_message(
        from_user,
        "请打开下面的链接上传文件，上传完成后再发一条消息告诉我要做什么：\n" + build_upload_url(from_user),
    )
    return True


def _begin_message_processing(from_user: str, msg_id: str) -> Optional[str]:
    if not msg_id:
        return None
    state_key = _message_state_key(from_user, msg_id)
    token = f"processing:{secrets.token_hex(8)}"
    script = """
local key = KEYS[1]
local token = ARGV[1]
local ttl = tonumber(ARGV[2])
if redis.call('EXISTS', key) == 0 then
  redis.call('SET', key, token, 'EX', ttl)
  return 1
end
return 0
"""
    try:
        claimed = redis_client.eval(script, 1, state_key, token, _MSG_PROCESSING_TTL_SECONDS)
        return token if claimed == 1 else ""
    except Exception as e:
        logger.error(f"Failed to claim wecom app message {msg_id}: {e}")
        return _LOCK_ERROR_SENTINEL


def _refresh_message_processing(from_user: str, msg_id: str, token: Optional[str]) -> bool:
    if not msg_id or not token:
        return False
    state_key = _message_state_key(from_user, msg_id)
    script = """
local key = KEYS[1]
local token = ARGV[1]
local ttl = tonumber(ARGV[2])
if redis.call('GET', key) == token then
  redis.call('EXPIRE', key, ttl)
  return 1
end
return 0
"""
    try:
        return redis_client.eval(script, 1, state_key, token, _MSG_PROCESSING_TTL_SECONDS) == 1
    except Exception as e:
        logger.error(f"Failed to refresh wecom app message {msg_id}: {e}")
        return False


def _finish_message_processing(from_user: str, msg_id: str, token: Optional[str], *, success: bool):
    if not msg_id or not token:
        return
    state_key = _message_state_key(from_user, msg_id)
    script = """
local key = KEYS[1]
local token = ARGV[1]
local success = ARGV[2]
local done_value = ARGV[3]
if redis.call('GET', key) ~= token then
  return 0
end
if success == '1' then
  redis.call('SET', key, done_value)
else
  redis.call('DEL', key)
end
return 1
"""
    try:
        redis_client.eval(
            script,
            1,
            state_key,
            token,
            "1" if success else "0",
            _MSG_DONE_SENTINEL,
        )
    except Exception as e:
        logger.error(f"Failed to finalize wecom app message {msg_id}: {e}")


async def _maintain_message_processing(from_user: str, msg_id: str, token: Optional[str]):
    if not msg_id or not token:
        return
    while True:
        await asyncio.sleep(_MSG_LOCK_HEARTBEAT_SECONDS)
        if not _refresh_message_processing(from_user, msg_id, token):
            return


def _record_chat_delivery_failure(user_id: str, message: str, error_text: str, msg_id: str):
    title = f"[chat-delivery-failed:{msg_id}]" if msg_id else "[chat-delivery-failed]"
    try:
        with get_db() as db:
            existing = (
                db.query(WorkTask)
                .filter_by(
                    workspace_id=_WORKSPACE_ID,
                    user_id=user_id,
                    channel="wecom_app",
                    title=title,
                )
                .first()
            )
            if existing:
                existing.status = "failed"
                existing.input = message
                existing.result = error_text
                existing.updated_at = datetime.now()
                db.commit()
                return
        task = create_task(user_id=user_id, message=message, channel="wecom_app", title=title)
        update_task_status(task.id, "failed", result=error_text)
    except Exception as e:
        logger.error(f"Failed to record chat delivery failure for {user_id}: {e}")


def _task_title_for_message(message: str, msg_id: str) -> str:
    summary = message[:60] + ("..." if len(message) > 60 else "")
    return f"[wecom-msg:{msg_id}] {summary}" if msg_id else summary


def _get_existing_message_task(user_id: str, msg_id: str) -> Optional[WorkTask]:
    if not msg_id:
        return None
    prefix = f"[wecom-msg:{msg_id}]"
    try:
        with get_db() as db:
            task = (
                db.query(WorkTask)
                .filter_by(
                    workspace_id=_WORKSPACE_ID,
                    user_id=user_id,
                    channel="wecom_app",
                )
                .filter(WorkTask.title.like(f"{prefix}%"))
                .order_by(WorkTask.updated_at.desc(), WorkTask.created_at.desc())
                .first()
            )
            if task:
                _ = (
                    task.id, task.workspace_id, task.user_id, task.title, task.status,
                    task.input, task.result, task.channel, task.card_id,
                    task.created_at, task.updated_at,
                )
            return task
    except Exception as e:
        logger.error(f"Failed to look up wecom task for msg_id {msg_id}: {e}")
        return None


def _get_bound_user_id(wecom_user_id: str) -> Optional[str]:
    try:
        with get_db() as db:
            binding = db.query(UserBinding).filter_by(
                workspace_id=_WORKSPACE_ID,
                channel=_BINDING_CHANNEL,
                channel_user_id=wecom_user_id,
            ).first()
            return str(binding.user_id) if binding else None
    except Exception as e:
        logger.error(f"Failed to query wecom app binding: {e}")
        return None


def _ensure_binding(wecom_user_id: str) -> str:
    scoped_user_id = f"wecom_{wecom_user_id}"
    try:
        with get_db() as db:
            binding = db.query(UserBinding).filter_by(
                workspace_id=_WORKSPACE_ID,
                channel=_BINDING_CHANNEL,
                channel_user_id=wecom_user_id,
            ).first()
            if binding:
                if binding.user_id != scoped_user_id:
                    binding.user_id = scoped_user_id
                    db.commit()
                return str(binding.user_id)
            db.add(UserBinding(
                workspace_id=_WORKSPACE_ID,
                channel=_BINDING_CHANNEL,
                channel_user_id=wecom_user_id,
                user_id=scoped_user_id,
            ))
            db.commit()
    except Exception as e:
        logger.error(f"Failed to ensure wecom app binding: {e}")
    return scoped_user_id


def _family_workspace(user_id: str) -> str:
    return os.path.join(_FAMILIES_DIR, f"family-{user_id}", "workspace")


def _pm_runtime_user_id(agent_id: str, fallback_from_user: str) -> str:
    raw = f"app_{agent_id}" if agent_id else fallback_from_user
    return normalize_instance_user_id(raw, "wecom")


def _pm_script_path(user_id: str) -> str:
    return os.path.join(_family_workspace(user_id), "skills", "project-pm-ops", "scripts", "pm_ops.py")


def _pm_store_path(user_id: str) -> str:
    return os.path.join(_family_workspace(user_id), "pm-data", "task_graph.json")


def _pm_channel_config_path(user_id: str) -> str:
    return os.path.join(_family_workspace(user_id), "pm-data", "channel_config.json")


async def _run_pm_ops(user_id: str, args: list[str]) -> dict:
    from clawwork.instance_manager import get_instance_manager

    mgr = get_instance_manager()
    await mgr.get_instance(user_id)
    script = _pm_script_path(user_id)
    store = _pm_store_path(user_id)
    channel_config = _pm_channel_config_path(user_id)
    proc = await asyncio.create_subprocess_exec(
        "python3",
        script,
        "--store",
        store,
        "--channel-config",
        channel_config,
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await proc.communicate()
    output = stdout.decode("utf-8", errors="replace").strip()
    err = stderr.decode("utf-8", errors="replace").strip()
    if proc.returncode != 0:
        raise RuntimeError(err or output or f"pm_ops failed with code {proc.returncode}")
    if not output:
        return {}
    try:
        return json.loads(output)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"invalid pm_ops output: {output}") from exc



_GROUP_ACTION_RE = re.compile(r"(建群|拉群|创建群|建个群|拉个群|创建一个群)")


def _is_group_action(text: str) -> bool:
    return bool(_GROUP_ACTION_RE.search(text))


async def _handle_create_group(user_id: str, from_user: str, args: list[str], raw_content: str) -> str:
    """Handle /pm 建群 <项目名> [userid1 userid2 ...]"""
    from clawwork.channels.wecom_group import create_group, list_department_users

    project_name = args[0] if args else "未命名项目群"
    explicit_members = args[1:] if len(args) > 1 else []

    # Try to bind to existing active project first, create only if needed
    pm_result = await _run_pm_ops(user_id, [
        "wecom-intake",
        "--message", f"新项目：{project_name}",
        "--from-user-id", from_user,
        "--from-name", from_user,
        "--project-title-hint", project_name,
    ])
    project_id = pm_result.get("project_id")

    if explicit_members:
        # User specified members directly
        members = [from_user] + [m for m in explicit_members if m != from_user]
    else:
        # List available contacts and ask user to pick
        try:
            users = await list_department_users(department_id=1)
            if users:
                user_lines = [f"- {u['userid']} ({u.get('name', '?')})" for u in users[:30]]
                return (
                    f"项目「{project_name}」已建立。\n\n"
                    f"以下是可以加入群的成员：\n"
                    + "\n".join(user_lines)
                    + "\n\n请回复 /pm 拉人 <userid1> <userid2> ... 来创建群聊。"
                )
            else:
                return f"项目「{project_name}」已建立，但通讯录为空。请直接用 /pm 拉人 <userid1> <userid2> 指定成员。"
        except Exception as e:
            logger.error(f"Failed to list contacts: {e}")
            return f"项目「{project_name}」已建立。通讯录查询失败：{e}\n请直接用 /pm 拉人 <userid1> <userid2> 指定成员。"

    # Create the group
    try:
        result = await create_group(
            name=f"PM-{project_name}",
            owner_userid=from_user,
            member_userids=members,
        )
        chatid = result.get("chatid", "")

        # Bind chatid to project
        if project_id:
            await _run_pm_ops(user_id, [
                "set-group-chatid",
                "--project-id", project_id,
                "--chatid", chatid,
            ])

        # Register members
        if project_id:
            for member_id in members:
                await _run_pm_ops(user_id, [
                    "register-member",
                    "--project-id", project_id,
                    "--wecom-userid", member_id,
                    "--name", member_id,
                ])

        return f"群「PM-{project_name}」已创建，{len(members)} 人已入群。\n群成员可以直接私聊本应用回复进度。"
    except Exception as e:
        logger.error(f"Failed to create group: {e}")
        return f"建群失败：{e}"


async def _handle_add_members(user_id: str, from_user: str, args: list[str]) -> str:
    """Handle /pm 拉人 <userid1> <userid2> ..."""
    from clawwork.channels.wecom_group import create_group, update_group

    if not args:
        return "请指定要拉入群聊的成员 userid，例如：/pm 拉人 zhangsan lisi"

    member_ids = args
    members_with_owner = list(set([from_user] + member_ids))

    # Find active project with group
    pm_data = await _run_pm_ops(user_id, ["show"])
    projects = pm_data.get("projects", []) if isinstance(pm_data, dict) else []
    active_project = None
    for p in projects:
        if p.get("status") in ("intaking", "clarifying", "planned", "executing", "blocked", "at_risk"):
            active_project = p
            break

    if active_project and active_project.get("group_chatid"):
        # Group exists, add members
        chatid = active_project["group_chatid"]
        try:
            await update_group(chatid=chatid, add_userids=member_ids)
            if active_project.get("id"):
                for mid in member_ids:
                    await _run_pm_ops(user_id, [
                        "register-member",
                        "--project-id", active_project["id"],
                        "--wecom-userid", mid,
                        "--name", mid,
                    ])
            return f"已将 {', '.join(member_ids)} 加入项目群。"
        except Exception as e:
            logger.error(f"Failed to add members to group: {e}")
            return f"拉人失败：{e}"
    else:
        # No group yet, create one
        project_name = active_project["title"] if active_project else "项目群"
        project_id = active_project["id"] if active_project else None
        try:
            result = await create_group(
                name=f"PM-{project_name}",
                owner_userid=from_user,
                member_userids=members_with_owner,
            )
            chatid = result.get("chatid", "")
            if project_id:
                await _run_pm_ops(user_id, [
                    "set-group-chatid",
                    "--project-id", project_id,
                    "--chatid", chatid,
                ])
            if project_id:
                for mid in members_with_owner:
                    await _run_pm_ops(user_id, [
                        "register-member",
                        "--project-id", project_id,
                        "--wecom-userid", mid,
                        "--name", mid,
                    ])
            return f"项目群「PM-{project_name}」已创建，{len(members_with_owner)} 人已入群。\n群成员可以直接私聊本应用回复进度。"
        except Exception as e:
            logger.error(f"Failed to create group: {e}")
            return f"建群失败：{e}"


async def _handle_list_contacts(user_id: str) -> str:
    """Handle /pm 成员 — list available contacts"""
    from clawwork.channels.wecom_group import list_department_users
    try:
        users = await list_department_users(department_id=1)
        if not users:
            return "通讯录为空，可能是应用没有通讯录读取权限。"
        lines = [f"- {u['userid']} ({u.get('name', '?')})" for u in users[:50]]
        return "可用成员列表：\n" + "\n".join(lines)
    except Exception as e:
        return f"查询通讯录失败：{e}"


def _parse_pm_command(content: str) -> Optional[list[str]]:
    if not content.startswith(_PM_COMMAND_PREFIX):
        return None
    raw = content[len(_PM_COMMAND_PREFIX):].strip()
    if not raw:
        return []
    try:
        parts = shlex.split(raw)
    except ValueError:
        parts = raw.split()
    if not parts:
        return []
    command = parts[0]
    rest = parts[1:]
    if command == "finalize":
        return ["finalize-work-item", *rest]
    if command in {"finalize-work-item", "show", "daily-report",
                   "register-member", "list-members", "set-group-chatid"}:
        return [command, *rest]
    # Chinese shorthand commands
    if command in {"建群", "创建群"}:
        return ["__create_group__", *rest]
    if command in {"绑定仓库", "添加仓库", "git"}:
        return ["add-git-repo", *rest]
    if command in {"仓库", "查看仓库"}:
        return ["list-git-repos", *rest]
    if command in {"拉人", "加人"}:
        return ["__add_members__", *rest]
    if command in {"成员", "群成员"}:
        return ["__list_contacts__", *rest]
    return ["__unsupported__", command]



async def _download_wecom_media(media_id: str) -> str:
    """Download a media file from WeCom and save to workspace/uploads/"""
    if not media_id:
        return ""
    try:
        token = await get_app_access_token()
        url = f"https://qyapi.weixin.qq.com/cgi-bin/media/get?access_token={token}&media_id={media_id}"
        upload_dir = Path(os.environ.get("WECOM_MEDIA_UPLOAD_DIR", "/home/invest/.hermes/cache/uploads/wecom_app"))
        upload_dir.mkdir(parents=True, exist_ok=True)

        async with httpx.AsyncClient() as client:
            resp = await client.get(url, timeout=30, follow_redirects=True)
            if resp.status_code != 200:
                logger.error(f"Media download failed: HTTP {resp.status_code}")
                return ""

            # R1-3: Reject JSON/text error responses disguised as 200 OK
            ct = resp.headers.get("content-type", "")
            if "json" in ct:
                try:
                    err = resp.json()
                    logger.error(f"WeCom media API returned error: {err}")
                except Exception:
                    logger.error(f"WeCom media API returned non-media content-type: {ct}")
                return ""

            # Determine file extension from content-type
            ext = ".dat"
            if "image" in ct:
                ext = ".jpg" if "jpeg" in ct else ".png"
            elif "pdf" in ct:
                ext = ".pdf"
            elif "word" in ct or "document" in ct:
                ext = ".docx"
            elif "excel" in ct or "sheet" in ct:
                ext = ".xlsx"
            elif "amr" in ct:
                ext = ".amr"

            # R1-4: Sanitize media_id to prevent path traversal
            safe_id = re.sub(r"[/\\]+", "_", media_id[:16]).replace("..", "_")
            filename = f"{safe_id}{ext}"
            filepath = upload_dir / filename
            if not filepath.resolve().is_relative_to(upload_dir.resolve()):
                logger.error(f"Path traversal attempt blocked: {media_id!r}")
                return ""
            filepath.write_bytes(resp.content)
            logger.info(f"Downloaded media {safe_id} -> {filepath}")
            return str(filepath)
    except Exception as e:
        logger.error(f"Failed to download media {media_id[:16]}: {e}")
        return ""




def _extract_file_text(filepath: str, max_chars: int = 3000) -> str:
    """Extract text content from downloaded files (PDF, Word, Excel, text)."""
    fp = filepath.lower()
    # Skip files larger than 20MB to avoid OOM
    try:
        file_size = Path(filepath).stat().st_size
        if file_size > 20 * 1024 * 1024:
            logger.warning(f"File too large to extract ({file_size} bytes): {filepath}")
            return ""
    except OSError:
        return ""
    try:
        if fp.endswith(".pdf"):
            import fitz
            doc = fitz.open(filepath)
            try:
                text = ""
                for page in doc:
                    text += page.get_text()
                    if len(text) > max_chars:
                        break
            finally:
                doc.close()
            return text[:max_chars].strip()

        elif fp.endswith((".docx", ".doc")):
            from docx import Document
            doc = Document(filepath)
            text = "\n".join(p.text for p in doc.paragraphs if p.text.strip())
            return text[:max_chars].strip()

        elif fp.endswith((".xlsx", ".xls")):
            from openpyxl import load_workbook
            wb = load_workbook(filepath, read_only=True)
            lines = []
            for ws in wb.worksheets[:3]:
                lines.append(f"[Sheet: {ws.title}]")
                for row in ws.iter_rows(max_row=50, values_only=True):
                    cells = [str(c) if c is not None else "" for c in row]
                    if any(cells):
                        lines.append(" | ".join(cells))
            wb.close()
            return "\n".join(lines)[:max_chars].strip()

        elif fp.endswith((".txt", ".md", ".csv", ".json", ".log")):
            with open(filepath, "r", encoding="utf-8", errors="replace") as f:
                return f.read(max_chars).strip()

    except Exception as e:
        logger.error(f"Failed to extract text from {filepath}: {e}")
    return ""


def _parse_message(xml_text: str) -> dict:
    tree = ET.fromstring(xml_text)
    return {
        "to_user": tree.findtext("ToUserName", ""),
        "from_user": tree.findtext("FromUserName", ""),
        "msg_type": tree.findtext("MsgType", ""),
        "content": tree.findtext("Content", "").strip(),
        "msg_id": tree.findtext("MsgId", ""),
        "agent_id": tree.findtext("AgentID", ""),
        "event": tree.findtext("Event", ""),
        "event_key": tree.findtext("EventKey", ""),
        "task_id": tree.findtext("TaskId", ""),
        "response_code": tree.findtext("ResponseCode", ""),
        # Media fields
        "media_id": tree.findtext("MediaId", ""),
        "file_name": tree.findtext("FileName", ""),
        "pic_url": tree.findtext("PicUrl", ""),
        "format": tree.findtext("Format", ""),
        # Link fields
        "title": tree.findtext("Title", ""),
        "description": tree.findtext("Description", ""),
        "url": tree.findtext("Url", ""),
    }


async def _drain_outbox(user_id: str):
    """Read and deliver all queued send-message entries, then clear the file."""
    outbox_path = os.path.join(_family_workspace(user_id), "pm-data", "outbox.jsonl")
    if not os.path.exists(outbox_path):
        return
    try:
        with open(outbox_path, "r", encoding="utf-8") as f:
            lines = f.readlines()
        if not lines:
            return
        # Clear outbox immediately to avoid double-send on retry
        with open(outbox_path, "w", encoding="utf-8") as f:
            f.truncate(0)
        for line in lines:
            line = line.strip()
            if not line:
                continue
            try:
                entry = json.loads(line)
            except json.JSONDecodeError:
                logger.warning(f"Skipping malformed outbox line: {line[:100]}")
                continue
            to_user = entry.get("to", "")
            message = entry.get("message", "")
            if to_user and message:
                # WeCom group chat IDs start with "wr"; they require /appchat/send
                if to_user.startswith("wr"):
                    try:
                        from clawwork.channels.wecom_group import send_group_message
                        await send_group_message(to_user, message)
                        ok = True
                    except Exception as grp_err:
                        logger.error(f"Outbox group delivery failed to {to_user}: {grp_err}")
                        ok = False
                else:
                    ok = await safe_send_app_text_message(to_user, message)
                if ok:
                    logger.info(f"Outbox delivered to {to_user}: {message[:60]}")
                else:
                    logger.error(f"Outbox delivery failed to {to_user}")
    except Exception as e:
        logger.error(f"Failed to drain outbox for {user_id}: {e}")


async def handle_app_callback(xml_text: str):
    if not xml_text.strip():
        return

    try:
        msg = _parse_message(xml_text)
    except Exception as e:
        logger.error(f"Failed to parse wecom app callback xml: {e}")
        return

    msg_type = msg.get("msg_type", "")
    from_user = msg.get("from_user", "")
    content = msg.get("content", "")
    msg_id = msg.get("msg_id", "")
    agent_id = msg.get("agent_id", "")
    image_paths: list[str] = []
    is_admin = is_system_admin("wecom_app", from_user) if from_user else False
    agent_history_tail_override: Optional[int] = None
    agent_conv_key_override: Optional[str] = None

    if not from_user:
        return
    if msg_type == "event" and msg.get("event") in {"template_card_event", "template_card_menu_event"}:
        await _handle_template_card_event(msg)
        return
    if msg_type == "event" and await _handle_upload_menu_event(msg):
        return
    if msg_type == "event":
        logger.info(f"Ignoring wecom app event from {from_user}: {msg.get('event')}")
        return
    if msg_type not in ("text", "image", "voice", "file", "link"):
        logger.info(f"Ignoring unsupported wecom app message type={msg_type} from {from_user}")
        return
    if msg_type == "text" and content.strip() in {"上传文件", "传文件", "上传", "发文件"}:
        await safe_send_app_text_message(
            from_user,
            "请打开下面的链接上传文件，上传完成后再发一条消息告诉我要做什么：\n" + build_upload_url(from_user),
        )
        return

    # For non-text messages, convert to a text description for PM processing
    media_id = msg.get("media_id", "")
    if msg_type == "image":
        lock_token = _begin_message_processing(from_user, msg_id)
        if lock_token == _LOCK_ERROR_SENTINEL:
            logger.error(f"WeCom app de-dup unavailable for image message {msg_id} from {from_user}")
            await safe_send_app_text_message(from_user, "系统繁忙，请稍后重试。")
            return
        if lock_token == "":
            logger.info(f"Ignoring duplicate wecom app image message {msg_id} from {from_user}")
            return
        processed_successfully = False
        try:
            media_file = await _download_wecom_media(media_id) if media_id else None
            if not media_file:
                await safe_send_app_text_message(from_user, "图片下载失败，请重新发送。")
                return
            count = register_uploaded_image(from_user, media_file)
            trigger_hint = "、".join(settings.ocr_trigger_keywords_list[:3]) or "开始识别"
            await safe_send_app_text_message(
                from_user,
                f"收到第 {count} 张图片。发完请说「{trigger_hint}」开始处理。",
            )
            processed_successfully = True
        finally:
            _finish_message_processing(
                from_user,
                msg_id,
                lock_token,
                success=processed_successfully,
            )
        return
    elif msg_type == "voice":
        content = "[用户发送了一条语音消息]"
    elif msg_type == "file":
        media_file = await _download_wecom_media(media_id) if media_id else None
        file_name = msg.get("file_name") or msg.get("title") or (os.path.basename(media_file) if media_file else "文件")
        if not media_file:
            await safe_send_app_text_message(from_user, f"文件 {file_name} 下载失败，请重试。")
            return
        count = register_uploaded_file(from_user, media_file, file_name)
        await safe_send_app_text_message(
            from_user,
            f"收到第 {count} 个文件（{file_name}），下一条消息告诉我要做什么。",
        )
        return
    elif msg_type == "link":
        link_title = msg.get("title", "")
        link_url = msg.get("url", "")
        link_desc = msg.get("description", "")
        content = f"[用户分享了链接] {link_title}: {link_url}"
        if link_desc:
            content += f"\n摘要：{link_desc}"
        content += "\n请将链接内容的关键信息整理进 wiki。"

    if not content:
        return
    if msg_type == "text":
        key = _file_buffer_key(from_user)
        pending_image_buf = _app_image_buffers.get(key)
        has_pending_images = bool(pending_image_buf and pending_image_buf.paths)
        image_triggered = False
        pending_file_paths, pending_file_names = _peek_app_file_buffer(key)
        has_pending_files = bool(pending_file_paths)
        if has_pending_images:
            start_image_ocr = _is_ocr_trigger_text(content)
            if not start_image_ocr:
                intent = await _classify_message_intent(
                    content=content,
                    has_pending_images=True,
                    has_pending_files=has_pending_files,
                    is_admin=is_admin,
                )
                start_image_ocr = intent["intent"] == _INTENT_START_IMAGE_OCR
                logger.info("LLM image intent for %s: %s", from_user, intent)
            if start_image_ocr:
                image_paths = _flush_app_image_buffer(key)
                if image_paths:
                    image_triggered = True
                    content = (
                        f"[用户已发送 {len(image_paths)} 张图片，本地路径如下：]\n"
                        + "\n".join(f"  - {path}" for path in image_paths)
                        + f"\n[用户说]：{content}"
                    )
                    logger.info(f"Image OCR trigger, flushing {len(image_paths)} wecom app images for {from_user}")
                else:
                    await safe_send_app_text_message(from_user, "之前发送的图片已过期，请重新发送后再开始识别。")
                    return
            else:
                logger.info(
                    f"WeCom app text from {from_user} did not trigger {len(pending_image_buf.paths)} buffered images"
                )
        file_paths, file_names = ([], []) if image_triggered else (pending_file_paths, pending_file_names)
        if image_paths:
            image_file_names = [os.path.basename(path) for path in image_paths]
            image_financial_intent = await _classify_financial_file_intent(content, image_file_names, image_paths)
            logger.info("Financial image intent for %s: %s", from_user, image_financial_intent)
        else:
            image_financial_intent = {"intent": _FINANCIAL_INTENT_NORMAL_CHAT}
        if image_paths and image_financial_intent["intent"] == _FINANCIAL_INTENT_REDACT_START:
            try:
                await _start_financial_redaction(
                    from_user=from_user,
                    input_paths=image_paths,
                    file_names=image_file_names,
                    user_message=content,
                )
            except Exception as exc:
                logger.error("Financial redaction failed for images from %s: %s", from_user, exc)
                await safe_send_app_text_message(from_user, "脱敏处理失败，请稍后重试或联系管理员。")
            return
        if file_paths:
            financial_intent = await _classify_financial_file_intent(content, file_names, file_paths)
            logger.info("Financial file intent for %s: %s", from_user, financial_intent)
        else:
            financial_intent = {"intent": _FINANCIAL_INTENT_NORMAL_CHAT}
        if file_paths and financial_intent["intent"] in {
            _FINANCIAL_INTENT_REDACT_START,
            _FINANCIAL_INTENT_RECOGNIZE_CONFIRM,
        }:
            file_paths, file_names = _flush_app_file_buffer(key)
            try:
                await _start_financial_redaction(
                    from_user=from_user,
                    input_paths=file_paths,
                    file_names=file_names,
                    user_message=content,
                )
            except Exception as exc:
                logger.error("Financial redaction failed for files from %s: %s", from_user, exc)
                await safe_send_app_text_message(from_user, "脱敏处理失败，请稍后重试或联系管理员。")
            return
        if file_paths and financial_intent["intent"] == _FINANCIAL_INTENT_ADD_REDACTION:
            redaction_context = _recent_financial_redaction_context(from_user)
            if not redaction_context:
                await safe_send_app_text_message(from_user, "已收到补充脱敏要求，但没有找到上一版脱敏预览，请先发起一次财报脱敏。")
                return
            manifest_path = str(redaction_context.get("manifest_path") or "")
            try:
                await _append_financial_redaction(
                    from_user=from_user,
                    manifest_path=manifest_path,
                    user_message=content,
                )
            except Exception as exc:
                logger.error("Append financial redaction failed for %s: %s", from_user, exc)
                await safe_send_app_text_message(from_user, "补充脱敏失败，请稍后重试或联系管理员。")
                _clear_financial_redaction_context(from_user, "append_redaction_failed", manifest_path)
            return
        if file_paths and financial_intent["intent"] == _FINANCIAL_INTENT_ASK_CLARIFICATION:
            await safe_send_app_text_message(from_user, "已收到文件。请说明是要做财报识别，还是普通 Agent 处理。")
            return
        if file_paths:
            file_paths, file_names = _flush_app_file_buffer(key)
            file_lines = "\n".join(f"  - {name} -> {path}" for name, path in zip(file_names, file_paths))
            content = (
                f"[用户已上传 {len(file_paths)} 个文件，本地路径如下：]\n"
                f"{file_lines}\n"
                f"[用户说]：{content}"
            )
            logger.info(f"Injected {len(file_paths)} wecom app file paths into message from {from_user}")
        elif not image_paths:
            redaction_context = _recent_financial_redaction_context(from_user)
            followup_intent = await _classify_financial_followup_intent(content, redaction_context)
            logger.info("Financial followup intent for %s: %s", from_user, followup_intent)
            if followup_intent["intent"] == _FINANCIAL_INTENT_RECOGNIZE_CONFIRM:
                manifest_path = str(redaction_context.get("manifest_path") or "")
                redacted_pdf_path = str(redaction_context.get("redacted_pdf_path") or "")
                try:
                    await _start_financial_recognition(
                        from_user=from_user,
                        manifest_path=manifest_path,
                        redacted_pdf_path=redacted_pdf_path,
                        user_message=content,
                    )
                except Exception as exc:
                    logger.error("Financial recognition failed for %s: %s", from_user, exc)
                    await safe_send_app_text_message(from_user, "财报识别失败，请稍后重试或联系管理员。")
                return
            if followup_intent["intent"] == _FINANCIAL_INTENT_ADD_REDACTION:
                manifest_path = str(redaction_context.get("manifest_path") or "")
                try:
                    await _append_financial_redaction(
                        from_user=from_user,
                        manifest_path=manifest_path,
                        user_message=content,
                    )
                except Exception as exc:
                    logger.error("Append financial redaction failed for %s: %s", from_user, exc)
                    await safe_send_app_text_message(from_user, "补充脱敏失败，请稍后重试或联系管理员。")
                    _clear_financial_redaction_context(from_user, "append_redaction_failed", manifest_path)
                return
            if redaction_context:
                manifest_path = str(redaction_context.get("manifest_path") or "")
                redacted_pdf_path = str(redaction_context.get("redacted_pdf_path") or "")
                context_text = str(redaction_context.get("content") or "")[:1200]
                content = (
                    "[当前财报任务状态]\n"
                    f"phase: {'recognition_completed_followup' if _is_financial_context_completed(redaction_context) else 'redaction_preview_waiting_followup'}\n"
                    f"redaction_manifest_path: {manifest_path}\n"
                    f"redacted_pdf_path: {redacted_pdf_path}\n"
                    f"{context_text}\n"
                    "这是当前财报任务上下文。用户可能是在确认识别、补充脱敏、重试、反馈页码缺失或普通追问。"
                    "请优先围绕这份当前财报任务回答和处理，不要引用旧财报 OCR 任务结果。\n"
                    f"[用户说]：{content}"
                )
                agent_history_tail_override = 10
                agent_conv_key_override = _financial_task_conv_key(from_user, manifest_path)
    lock_token = _begin_message_processing(from_user, msg_id)
    if lock_token == _LOCK_ERROR_SENTINEL:
        logger.error(f"WeCom app de-dup unavailable for message {msg_id} from {from_user}")
        await safe_send_app_text_message(from_user, "系统繁忙，请稍后重试。")
        return
    if lock_token == "":
        logger.info(f"Ignoring duplicate wecom app message {msg_id} from {from_user}")
        return

    user_id = _pm_runtime_user_id(agent_id, from_user)
    start_time = time.time()
    task_id: Optional[str] = None
    processed_successfully = False
    heartbeat_task: Optional[asyncio.Task] = None
    if lock_token:
        heartbeat_task = asyncio.create_task(_maintain_message_processing(from_user, msg_id, lock_token))

    try:
        from clawwork.agent import get_agent_backend
        agent_backend = get_agent_backend()
        pm_command = _parse_pm_command(content)
        if pm_command is not None:
            task = _get_existing_message_task(user_id, msg_id) or create_task(
                user_id=user_id,
                message=content,
                channel="wecom_app",
                title=_task_title_for_message(content, msg_id),
            )
            task_id = task.id
            update_task_status(task.id, "running")
            if not pm_command:
                raise RuntimeError("empty /pm command")
            if pm_command[0] == "__unsupported__":
                raise RuntimeError(f"unsupported /pm command: {pm_command[1]}")
            # Handle group management commands specially
            if pm_command[0] == "__create_group__":
                reply = await _handle_create_group(user_id, from_user, pm_command[1:], content)
                if not await safe_send_app_text_message(from_user, reply):
                    raise RuntimeError("failed to deliver group creation reply")
                update_task_status(task.id, "done", result=reply)
                processed_successfully = True
            elif pm_command[0] == "__add_members__":
                reply = await _handle_add_members(user_id, from_user, pm_command[1:])
                if not await safe_send_app_text_message(from_user, reply):
                    raise RuntimeError("failed to deliver add members reply")
                update_task_status(task.id, "done", result=reply)
                processed_successfully = True
            elif pm_command[0] == "__list_contacts__":
                reply = await _handle_list_contacts(user_id)
                if not await safe_send_app_text_message(from_user, reply):
                    raise RuntimeError("failed to deliver contacts reply")
                update_task_status(task.id, "done", result=reply)
                processed_successfully = True
            else:
                result = await _run_pm_ops(user_id, pm_command)
                reply = result.get("response_text") or json.dumps(result, ensure_ascii=False, indent=2)
                elapsed = int(time.time() - start_time)
                final_text = f"PM 命令已处理完成（{elapsed}秒）\n\n{reply}"
                if not await safe_send_app_text_message(from_user, final_text):
                    raise RuntimeError("failed to deliver wecom app reply")
                update_task_status(task.id, "done", result=reply)
                processed_successfully = True
        else:
            # Route: deterministic group regex, then LLM structured intent, then Agent backend.
            if _is_group_action(content):
                intent = {"intent": _INTENT_GROUP_ACTION, "confidence": 1.0, "reason": "regex"}
            else:
                intent = await _classify_message_intent(
                    content=content,
                    has_pending_images=bool(image_paths),
                    has_pending_files=bool(file_paths),
                    is_admin=is_admin,
                )
            if intent["intent"] == _INTENT_IGNORE and not image_paths and not file_paths:
                logger.info("Ignoring wecom app message by LLM intent from %s: %s", from_user, intent)
                processed_successfully = True
            elif intent["intent"] == _INTENT_GROUP_ACTION:
                task = _get_existing_message_task(user_id, msg_id) or create_task(
                    user_id=user_id, message=content, channel="wecom_app",
                    title=_task_title_for_message(content, msg_id),
                )
                task_id = task.id
                update_task_status(task.id, "running")
                reply = await _handle_create_group(user_id, from_user, [], content)
                if not await safe_send_app_text_message(from_user, reply):
                    raise RuntimeError("failed to deliver group creation reply")
                update_task_status(task.id, "done", result=reply)
                processed_successfully = True
            else:
                logger.info(f"Routing wecom app message from {from_user} to Agent backend")
                task = _get_existing_message_task(user_id, msg_id) or create_task(
                    user_id=user_id, message=content, channel="wecom_app",
                    title=_task_title_for_message(content, msg_id),
                )
                task_id = task.id
                update_task_status(task.id, "running")
                progress_task_id = f"wecom_app_{msg_id or secrets.token_hex(8)}"
                progress_state = {
                    "task_id": progress_task_id,
                    "status": "running",
                    "title": content[:80] or "企业微信 Agent 任务",
                    "current": "",
                    "steps": [],
                    "result": "",
                    "error": "",
                    "updated_at": int(time.time()),
                }
                _save_progress_card_state(progress_task_id, progress_state)
                try:
                    card_resp = await send_app_template_card_message(
                        from_user,
                        title="Agent 正在处理",
                        description=content[:60] or "正在分析你的消息",
                        task_id=progress_task_id,
                        button_text="详情",
                        source_desc="Hagent",
                    )
                    progress_state["response_code"] = card_resp.get("response_code", "")
                    _save_progress_card_state(progress_task_id, progress_state)
                except Exception as e:
                    logger.warning(f"Failed to send wecom app progress card: {e}")

                async def _on_progress(event_type: str, data: dict):
                    tool_name = data.get("tool") or data.get("name") or ""
                    if event_type == "tool.started" and tool_name:
                        progress_state["current"] = tool_name
                        progress_state["steps"].append({
                            "status": "running",
                            "name": tool_name,
                            "event": event_type,
                            "ts": int(time.time()),
                        })
                    elif event_type == "tool.completed" and tool_name:
                        progress_state["current"] = ""
                        progress_state["steps"].append({
                            "status": "done",
                            "name": tool_name,
                            "event": event_type,
                            "ts": int(time.time()),
                        })
                    elif event_type and data:
                        progress_state["steps"].append({
                            "status": "running",
                            "name": tool_name or event_type,
                            "event": event_type,
                            "ts": int(time.time()),
                        })
                    progress_state["steps"] = progress_state["steps"][-30:]
                    progress_state["updated_at"] = int(time.time())
                    _save_progress_card_state(progress_task_id, progress_state)

                reply, _ = await agent_backend.call(
                    user_id,
                    content,
                    agent="pm",
                    channel="wecom_app",
                    open_id=from_user,
                    chat_type="p2p",
                    is_admin=is_admin,
                    image_paths=image_paths or None,
                    on_progress=_on_progress,
                    conv_key=agent_conv_key_override,
                    history_tail=agent_history_tail_override,
                )
                await _drain_outbox(user_id)
                progress_state["status"] = "done"
                progress_state["current"] = ""
                progress_state["result"] = reply
                progress_state["updated_at"] = int(time.time())
                _save_progress_card_state(progress_task_id, progress_state)
                await _finish_progress_card(progress_state, from_user, "已完成")
                if not await safe_send_app_text_message(from_user, reply):
                    raise RuntimeError("failed to deliver wecom app reply")
                update_task_status(task.id, "done", result=reply)
                processed_successfully = True
    except Exception as e:
        logger.error(f"WeCom app Agent backend failed for user {user_id}: {e}")
        with suppress(Exception):
            if "progress_state" in locals() and "progress_task_id" in locals():
                progress_state["status"] = "failed"
                progress_state["current"] = ""
                progress_state["error"] = str(e)
                progress_state["updated_at"] = int(time.time())
                _save_progress_card_state(progress_task_id, progress_state)
                await _finish_progress_card(progress_state, from_user, "处理失败")
        if task_id:
            update_task_status(task_id, "failed", result=str(e))
        else:
            _record_chat_delivery_failure(user_id, content, str(e), msg_id)
        await safe_send_app_text_message(from_user, "抱歉，处理失败，请稍后重试。")
    finally:
        if heartbeat_task:
            heartbeat_task.cancel()
            with suppress(asyncio.CancelledError):
                await heartbeat_task
        _finish_message_processing(from_user, msg_id, lock_token, success=processed_successfully)


async def register(app) -> None:
    """Channel loader entry for WeCom app callbacks."""
    logger.info("wecom_app channel registered (routes provided by main app)")


async def shutdown() -> None:
    pass
