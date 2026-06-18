"""
通道适配器 - 兼容现有代码的接口层
"""
import logging
from typing import Optional

from .manager import channel_manager

logger = logging.getLogger(__name__)


async def send_text_message(user_id: str, content: str) -> bool:
    """
    发送文本消息（使用当前激活的通道）
    兼容原有的 send_app_text_message 接口
    """
    channel = channel_manager.get_active_channel()
    if not channel:
        logger.error("No active channel configured")
        return False

    return await channel.send_text_message(user_id, content)


async def send_group_message(chat_id: str, content: str) -> bool:
    """
    发送群消息（使用当前激活的通道）
    """
    channel = channel_manager.get_active_channel()
    if not channel:
        logger.error("No active channel configured")
        return False

    return await channel.send_group_message(chat_id, content)


async def create_group(name: str, owner_id: str, member_ids: list) -> Optional[str]:
    """
    创建群聊（使用当前激活的通道）
    """
    channel = channel_manager.get_active_channel()
    if not channel:
        logger.error("No active channel configured")
        return None

    return await channel.create_group(name, owner_id, member_ids)


async def update_group(chat_id: str, **kwargs) -> bool:
    """
    更新群信息（使用当前激活的通道）
    """
    channel = channel_manager.get_active_channel()
    if not channel:
        logger.error("No active channel configured")
        return False

    return await channel.update_group(chat_id, **kwargs)


async def list_department_users(dept_id: Optional[str] = None) -> list:
    """
    获取部门成员列表（使用当前激活的通道）
    """
    channel = channel_manager.get_active_channel()
    if not channel:
        logger.error("No active channel configured")
        return []

    return await channel.list_department_users(dept_id)


async def get_access_token() -> str:
    """
    获取访问令牌（使用当前激活的通道）
    """
    channel = channel_manager.get_active_channel()
    if not channel:
        raise Exception("No active channel configured")

    return await channel.get_access_token()


# 兼容旧接口名称
send_app_text_message = send_text_message
safe_send_app_text_message = send_text_message
