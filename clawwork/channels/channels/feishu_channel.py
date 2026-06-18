"""
飞书通道实现
"""
import asyncio
import time
import httpx
import json
import logging
from typing import Optional, Dict, Any, List

from .base import MessageChannel, IncomingMessage, MessageType, ChannelConfig

logger = logging.getLogger(__name__)


class FeishuChannel(MessageChannel):
    """飞书通道"""

    def __init__(self, config: ChannelConfig):
        super().__init__(config)
        self.app_id = config.config["app_id"]
        self.app_secret = config.config["app_secret"]
        self.verification_token = config.config.get("verification_token", "")
        self.encrypt_key = config.config.get("encrypt_key", "")
        self._token_cache = {"token": "", "expires_at": 0}
        self._token_lock = asyncio.Lock()

    async def get_access_token(self) -> str:
        """获取飞书访问令牌（带并发保护）"""
        now = time.time()
        # 快速路径：token 未过期
        if self._token_cache["token"] and self._token_cache["expires_at"] > now + 300:
            return self._token_cache["token"]

        # 慢速路径：需要刷新 token
        async with self._token_lock:
            # 双重检查：可能其他协程已经刷新了
            now = time.time()
            if self._token_cache["token"] and self._token_cache["expires_at"] > now + 300:
                return self._token_cache["token"]

            # 刷新 token
            async with httpx.AsyncClient() as client:
                resp = await client.post(
                    "https://open.feishu.cn/open-api/auth/v3/tenant_access_token/internal",
                    json={"app_id": self.app_id, "app_secret": self.app_secret},
                    timeout=10,
                )
                data = resp.json()

            if data.get("code", 0) != 0:
                raise Exception(f"Feishu token error: {data.get('msg')}")

            # 原子更新缓存
            self._token_cache = {
                "token": data["tenant_access_token"],
                "expires_at": now + data.get("expire", 7200)
            }
            logger.info("Feishu access token refreshed")
            return self._token_cache["token"]

    async def send_text_message(self, user_id: str, content: str) -> bool:
        """发送文本消息"""
        try:
            token = await self.get_access_token()
            url = "https://open.feishu.cn/open-api/im/v1/messages"
            headers = {"Authorization": f"Bearer {token}"}

            # 转义JSON字符串中的特殊字符
            escaped_content = content.replace('"', '\\"').replace('\n', '\\n')

            payload = {
                "receive_id": user_id,
                "msg_type": "text",
                "content": json.dumps({"text": content}),
            }
            params = {"receive_id_type": "open_id"}

            async with httpx.AsyncClient() as client:
                resp = await client.post(url, headers=headers, json=payload, params=params, timeout=10)
                data = resp.json()

            if data.get("code", 0) != 0:
                logger.error(f"Feishu send message failed: {data}")
                return False
            return True
        except Exception as e:
            logger.error(f"Feishu send_text_message error: {e}")
            return False

    async def send_group_message(self, chat_id: str, content: str) -> bool:
        """发送群消息"""
        try:
            token = await self.get_access_token()
            url = "https://open.feishu.cn/open-api/im/v1/messages"
            headers = {"Authorization": f"Bearer {token}"}

            payload = {
                "receive_id": chat_id,
                "msg_type": "text",
                "content": json.dumps({"text": content}),
            }
            params = {"receive_id_type": "chat_id"}

            async with httpx.AsyncClient() as client:
                resp = await client.post(url, headers=headers, json=payload, params=params, timeout=10)
                data = resp.json()

            if data.get("code", 0) != 0:
                logger.error(f"Feishu send group message failed: {data}")
                return False
            return True
        except Exception as e:
            logger.error(f"Feishu send_group_message error: {e}")
            return False

    async def create_group(
        self,
        name: str,
        owner_id: str,
        member_ids: List[str]
    ) -> Optional[str]:
        """创建群聊（飞书必须指定自然人为群主）"""
        try:
            token = await self.get_access_token()
            url = "https://open.feishu.cn/open-api/im/v1/chats"
            headers = {"Authorization": f"Bearer {token}"}

            payload = {
                "name": name,
                "owner_id": owner_id,
                "user_id_list": member_ids,
                "chat_mode": "group",  # 群模式
            }

            async with httpx.AsyncClient() as client:
                resp = await client.post(url, headers=headers, json=payload, timeout=10)
                data = resp.json()

            if data.get("code", 0) == 0:
                return data.get("data", {}).get("chat_id")
            else:
                logger.error(f"Feishu create group failed: {data}")
                return None
        except Exception as e:
            logger.error(f"Feishu create_group error: {e}")
            return None

    async def update_group(self, chat_id: str, **kwargs) -> bool:
        """更新群信息"""
        try:
            token = await self.get_access_token()
            url = f"https://open.feishu.cn/open-api/im/v1/chats/{chat_id}"
            headers = {"Authorization": f"Bearer {token}"}

            # 飞书支持的更新字段：name, description, owner_id 等
            payload = {}
            if "name" in kwargs:
                payload["name"] = kwargs["name"]
            if "description" in kwargs:
                payload["description"] = kwargs["description"]
            if "owner_id" in kwargs:
                payload["owner_id"] = kwargs["owner_id"]

            async with httpx.AsyncClient() as client:
                resp = await client.patch(url, headers=headers, json=payload, timeout=10)
                data = resp.json()

            if data.get("code", 0) != 0:
                logger.error(f"Feishu update group failed: {data}")
                return False
            return True
        except Exception as e:
            logger.error(f"Feishu update_group error: {e}")
            return False

    async def download_media(self, file_key: str, save_path: str) -> bool:
        """下载媒体文件"""
        try:
            token = await self.get_access_token()
            # 飞书需要先获取文件内容
            url = f"https://open.feishu.cn/open-api/im/v1/messages/{file_key}/resources/{file_key}"
            headers = {"Authorization": f"Bearer {token}"}

            async with httpx.AsyncClient() as client:
                resp = await client.get(url, headers=headers, timeout=30)
                if resp.status_code == 200:
                    with open(save_path, "wb") as f:
                        f.write(resp.content)
                    return True
                return False
        except Exception as e:
            logger.error(f"Feishu download_media error: {e}")
            return False

    async def list_department_users(self, dept_id: Optional[str] = None) -> List[Dict[str, Any]]:
        """获取部门成员列表"""
        try:
            token = await self.get_access_token()
            url = "https://open.feishu.cn/open-api/contact/v3/users"
            headers = {"Authorization": f"Bearer {token}"}

            params = {}
            if dept_id:
                params["department_id"] = dept_id
            params["page_size"] = 50

            async with httpx.AsyncClient() as client:
                resp = await client.get(url, headers=headers, params=params, timeout=10)
                data = resp.json()

            if data.get("code", 0) == 0:
                return data.get("data", {}).get("items", [])
            else:
                logger.error(f"Feishu list_department_users failed: {data}")
                return []
        except Exception as e:
            logger.error(f"Feishu list_department_users error: {e}")
            return []

    def parse_incoming_message(self, raw_data: Dict[str, Any]) -> Optional[IncomingMessage]:
        """解析飞书JSON消息"""
        try:
            # 飞书消息结构
            event = raw_data.get("event", {})
            message = event.get("message", {})

            msg_type_str = message.get("message_type", "text")
            msg_type_map = {
                "text": MessageType.TEXT,
                "image": MessageType.IMAGE,
                "file": MessageType.FILE,
                "audio": MessageType.AUDIO,
                "media": MessageType.VIDEO,
            }

            content = message.get("content", "{}")
            if isinstance(content, str):
                content_obj = json.loads(content)
                content_text = content_obj.get("text", "")
            else:
                content_text = str(content)

            return IncomingMessage(
                msg_id=message.get("message_id", ""),
                from_user=event.get("sender", {}).get("sender_id", {}).get("open_id", ""),
                msg_type=msg_type_map.get(msg_type_str, MessageType.TEXT),
                content=content_text,
                timestamp=int(message.get("create_time", 0)),
                chat_id=message.get("chat_id"),
                raw_data=raw_data,
            )
        except Exception as e:
            logger.error(f"Feishu parse_incoming_message error: {e}")
            return None

    async def verify_callback(self, request_data: Dict[str, Any]) -> Optional[str]:
        """验证飞书回调"""
        try:
            # 飞书URL验证
            if request_data.get("type") == "url_verification":
                challenge = request_data.get("challenge", "")
                return json.dumps({"challenge": challenge})
            return None
        except Exception as e:
            logger.error(f"Feishu verify_callback error: {e}")
            return None
