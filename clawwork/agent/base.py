"""
Agent 后端抽象接口

所有 Agent 后端（OpenClaw、Hermes 等）都实现此接口，
使上层业务代码（渠道、调度器）无需关心底层实现。
"""
from abc import ABC, abstractmethod
from typing import Optional, Tuple


def parse_responses_output(data: dict) -> Tuple[str, bool]:
    """
    解析 /v1/responses 格式的返回值。

    OpenClaw 和 Hermes Gateway 都使用此格式，提取为公共函数避免重复。

    Returns:
        (reply_text, has_tool_calls)
    """
    output = data.get("output", [])
    reply_text = ""
    has_tool_calls = False

    if isinstance(output, list):
        texts = []
        for item in output:
            item_type = item.get("type", "")
            if item_type == "message":
                for content_item in item.get("content", []):
                    content_type = content_item.get("type")
                    if content_type == "output_text":
                        texts.append(content_item.get("text", ""))
                    elif content_type == "toolCall":
                        has_tool_calls = True
            elif item_type not in ("", None):
                has_tool_calls = True
        reply_text = "\n".join(texts) if texts else "我暂时无法回答这个问题。"
    elif isinstance(output, str):
        reply_text = output
    else:
        reply_text = "我暂时无法回答这个问题。"

    return reply_text, has_tool_calls


class AgentBackend(ABC):
    @abstractmethod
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
        """
        调用 Agent 获取回复。

        Args:
            user_id: 业务用户 ID
            message: 用户消息
            agent: 可选的 agent 名称（如 "pm"）
            channel: 可选的渠道标识（如 "feishu", "wecom"）
            open_id: 飞书 open_id
            chat_id: 飞书 chat_id（群聊时非空）
            chat_type: "p2p" 或 "group"
            image_paths: 用户上传的图片路径列表
            is_admin: 是否为管理员
            history_tail: 可选，覆盖本次请求携带的 managed history 条数

        Returns:
            (reply_text, has_tool_calls) 元组
        """
        ...
