"""
ClawWork 内部 API：对外开放的通用接口（外部项目调用）

目前提供：
- POST /internal/conversation/history/append
    追加历史消息到指定 conversation（供外部项目把"旁路"发出的消息
    同步进 ClawWork 的自管 history，让 Agent 看见上下文）

鉴权：CLAWWORK_INTERNAL_API_TOKEN env 配置后要求 Bearer token；
留空则不鉴权（兼容旧行为，仅限内网可达时使用）。
"""
from __future__ import annotations

import logging
from typing import Any, Literal, Optional

from fastapi import APIRouter, Depends, Header, HTTPException
from pydantic import BaseModel, Field, field_validator
from sqlalchemy import select

from clawwork.config import settings
from clawwork.conversation_store import get_history_store
from clawwork.database import get_db
from clawwork.models import DingTalkOfferMessageMap

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/internal", tags=["internal"])


def _require_internal_token(authorization: Optional[str] = Header(default=None)):
    """如果配置了 CLAWWORK_INTERNAL_API_TOKEN，则要求 Bearer token 匹配。"""
    expected = settings.internal_api_token
    if not expected:
        return  # 未配置则跳过鉴权
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="missing Bearer token")
    if authorization[len("Bearer "):].strip() != expected:
        raise HTTPException(status_code=403, detail="invalid token")


# ===== /internal/conversation/history/append =====

class HistoryMessage(BaseModel):
    """与 OpenAI Chat Completions 兼容的消息格式。"""
    role: Literal["user", "assistant", "system", "tool"]
    content: Any = Field(default="")  # str 或 list[dict]（多模态）
    tool_calls: Optional[list[dict]] = None
    tool_call_id: Optional[str] = None
    name: Optional[str] = None  # tool role 下的 tool 名


class AppendHistoryRequest(BaseModel):
    """
    追加消息到 ClawWork 自管 conversation history。

    conversation_key 生成方式（任选其一）：
    - 直接传 `conversation_key`（优先）
    - 或传 `channel` + `user_id`（私聊）→ `{channel}:dm:{user_id}`
    - 或传 `channel` + `chat_id` + `user_id`（群聊）→ `{channel}:group:{chat_id}:{user_id}`
    """
    conversation_key: Optional[str] = None
    channel: Optional[str] = None
    user_id: Optional[str] = None
    chat_id: Optional[str] = None
    messages: list[HistoryMessage]

    @field_validator("messages")
    @classmethod
    def _non_empty(cls, v):
        if not v:
            raise ValueError("messages 不能为空")
        return v

    def resolve_key(self) -> str:
        if self.conversation_key:
            return self.conversation_key
        if not self.channel:
            raise ValueError("缺少 conversation_key 或 (channel + user_id/chat_id)")
        # 群共享 key：只给了 chat_id，没给 user_id
        if self.chat_id and not self.user_id:
            return f"{self.channel}:group:{self.chat_id}"
        if not self.user_id:
            raise ValueError("缺少 user_id（DM 模式必填；群共享请只传 chat_id）")
        # 群里某人单独的 conv（旧风格，per-user-in-group）
        if self.chat_id:
            return f"{self.channel}:group:{self.chat_id}:{self.user_id}"
        return f"{self.channel}:dm:{self.user_id}"


@router.post("/conversation/history/append", dependencies=[Depends(_require_internal_token)])
async def append_conversation_history(req: AppendHistoryRequest):
    """
    追加一条或多条消息到 ClawWork 自管 conversation history。

    使用场景：
    - 外部项目通过自己的渠道发送了"机器人→用户"的消息（例如直接调钉钉
      机器人 API 推送通知卡片），需要让 ClawWork Agent 在后续对话中"知道"
      这条消息是它之前说的 → 使用 role="assistant" 追加。
    - 外部系统代用户输入消息（如后台操作触发的提示）→ 使用 role="user"。

    返回：
    - conversation_key: 最终解析出的 conv key
    - last_seq_no: 追加后最后一条消息的 seq_no
    - appended_count: 本次追加的消息条数
    """
    try:
        conv_key = req.resolve_key()
    except ValueError as e:
        raise HTTPException(status_code=422, detail=str(e))

    msgs = [m.model_dump(exclude_none=True) for m in req.messages]
    store = get_history_store()
    last_seq = store.append(conv_key, msgs)
    logger.info(
        "internal.append_history conv=%s roles=%s last_seq=%d",
        conv_key, [m["role"] for m in msgs], last_seq,
    )
    return {
        "ok": True,
        "conversation_key": conv_key,
        "last_seq_no": last_seq,
        "appended_count": len(msgs),
    }


# ===== /internal/dingtalk/offer-message-map =====

class DingTalkOfferMessageMapRequest(BaseModel):
    message_id: str
    offer_id: str
    conversation_id: Optional[str] = None
    message_type: Optional[str] = None
    title: Optional[str] = None
    content: Optional[str] = None

    @field_validator("message_id", "offer_id")
    @classmethod
    def _required(cls, v):
        value = (v or "").strip()
        if not value:
            raise ValueError("不能为空")
        return value


@router.post("/dingtalk/offer-message-map", dependencies=[Depends(_require_internal_token)])
async def upsert_dingtalk_offer_message_map(req: DingTalkOfferMessageMapRequest):
    """登记钉钉消息 ID → JAgent Offer ID。message_id 唯一，offer_id 可重复。"""
    with get_db() as db:
        existing = db.execute(
            select(DingTalkOfferMessageMap).where(
                DingTalkOfferMessageMap.message_id == req.message_id
            )
        ).scalar_one_or_none()
        if existing:
            existing.offer_id = req.offer_id
            existing.conversation_id = req.conversation_id
            existing.message_type = req.message_type
            existing.title = req.title
            existing.content = req.content
            action = "updated"
        else:
            db.add(DingTalkOfferMessageMap(
                message_id=req.message_id,
                offer_id=req.offer_id,
                conversation_id=req.conversation_id,
                message_type=req.message_type,
                title=req.title,
                content=req.content,
            ))
            action = "created"
        db.commit()
    logger.info(
        "internal.dingtalk_offer_message_map %s message_id=%s offer_id=%s",
        action,
        req.message_id,
        req.offer_id,
    )
    return {"ok": True, "action": action, "message_id": req.message_id, "offer_id": req.offer_id}


@router.get("/dingtalk/offer-message-map/{message_id}", dependencies=[Depends(_require_internal_token)])
async def get_dingtalk_offer_message_map(message_id: str):
    """按钉钉消息 ID 查询 Offer ID。"""
    with get_db() as db:
        row = db.execute(
            select(DingTalkOfferMessageMap).where(
                DingTalkOfferMessageMap.message_id == message_id
            )
        ).scalar_one_or_none()
        if not row:
            raise HTTPException(status_code=404, detail="message_id 未登记")
        return {
            "ok": True,
            "message_id": row.message_id,
            "offer_id": row.offer_id,
            "conversation_id": row.conversation_id,
            "message_type": row.message_type,
            "title": row.title,
            "content": row.content,
        }
