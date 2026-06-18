"""
飞书消息发送 steps
"""
import logging
from typing import Optional

logger = logging.getLogger(__name__)


async def ack_contact(open_id: str, chat_id: Optional[str], chat_type: str,
                      message: str = "收到了，正在处理～"):
    """回复对接人"""
    from clawwork.channels.feishu import reply_text
    await reply_text(open_id, chat_id, chat_type, message)


async def notify_admin(message: str):
    """通知所有管理员"""
    from clawwork.channels.feishu import send_text_message
    from clawwork.config import settings
    admin_ids = settings.admin_open_ids_set
    if not admin_ids:
        logger.warning("No admin_open_ids configured, skipping admin notification")
        return
    for admin_id in admin_ids:
        try:
            await send_text_message(admin_id, message)
        except Exception as e:
            logger.error(f"Failed to notify admin {admin_id}: {e}")
