"""
WorkflowContext — 传递给每个 workflow 的上下文数据
"""
from dataclasses import dataclass, field
from typing import Optional


@dataclass
class WorkflowContext:
    open_id: str                       # 发送者 open_id
    chat_id: Optional[str]             # 群 chat_id（DM 为 None）
    chat_type: str                     # "p2p" | "group"
    is_admin: bool
    user_id: str                       # feishu_ou_xxx（ClawWork 内部 ID）
    text: str                          # 原始消息文字
    image_paths: list[str] = field(default_factory=list)
    company_id: Optional[int] = None   # 由 step 填充
    quarter: Optional[str] = None      # 如 "2026Q1"，由 step 填充
