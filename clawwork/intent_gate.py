"""
文本入口意图分流。

卡片生命周期已移交给 Hermes 管理（delegate_task 时自行创建/更新卡片）。
ClawWork 统一走 chat 路由，直接发文本回复。
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class IntentDecision:
    route: str      # 始终为 "chat"
    reason: str


def classify_text(text: str) -> IntentDecision:
    return IntentDecision(route="chat", reason="hermes_managed")
