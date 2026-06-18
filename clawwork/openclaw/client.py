"""
OpenClaw /v1/responses 客户端

DEPRECATED: 此模块保留用于向后兼容。
新代码应使用 clawwork.agent.get_agent_backend() 替代。
"""
import logging
import warnings
from typing import Optional, Tuple

logger = logging.getLogger(__name__)


async def call_openclaw(
    user_id: str,
    message: str,
    agent: Optional[str] = None,
    channel: Optional[str] = None,
) -> Tuple[str, bool]:
    """
    调用 Agent 获取回复（向后兼容 wrapper）。

    DEPRECATED: 请改用 ``from clawwork.agent import get_agent_backend``。
    此函数现在根据 AGENT_BACKEND 配置自动路由到对应后端。
    """
    warnings.warn(
        "call_openclaw() is deprecated, use get_agent_backend().call() instead",
        DeprecationWarning,
        stacklevel=2,
    )
    from clawwork.agent import get_agent_backend
    backend = get_agent_backend()
    return await backend.call(user_id, message, agent=agent, channel=channel)
