"""
Agent 后端工厂

根据 AGENT_BACKEND 配置选择对应的 Agent 后端实现。
"""
from clawwork.agent.base import AgentBackend
from clawwork.config import settings

_backend_instance: AgentBackend | None = None


def get_agent_backend() -> AgentBackend:
    """
    获取 Agent 后端单例。

    根据 settings.agent_backend 返回对应实现：
    - "openclaw" → OpenClawBackend（默认，行为与改动前完全一致）
    - "hermes"  → HermesBackend
    """
    global _backend_instance
    if _backend_instance is not None:
        return _backend_instance

    if settings.agent_backend == "hermes":
        from clawwork.agent.hermes_backend import HermesBackend
        _backend_instance = HermesBackend()
    else:
        from clawwork.agent.openclaw_backend import OpenClawBackend
        _backend_instance = OpenClawBackend()

    return _backend_instance


def _reset_backend() -> None:
    """重置后端单例（仅供测试使用）。"""
    global _backend_instance
    _backend_instance = None
