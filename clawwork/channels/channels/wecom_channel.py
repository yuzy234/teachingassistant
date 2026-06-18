"""
企业微信通道实现
"""
import asyncio
import time
import httpx
import logging
from typing import Optional, Dict, Any, List

from .base import MessageChannel, IncomingMessage, MessageType, ChannelConfig

logger = logging.getLogger(__name__)


class WeComChannel(MessageChannel):
    """企业微信通道"""

    def __init__(self, config: ChannelConfig):
        super().__init__(config)
        self.corp_id = config.config["corp_id"]
        self.app_secret = config.config["app_secret"]
        self.agent_id = config.config["agent_id"]
        self.token = config.config.get("token", "")
        self.encoding_aes_key = config.config.get("encoding_aes_key", "")
        self._token_cache = {"token": "", "expires_at": 0}
        self._token_lock = asyncio.Lock()

    async def get_access_token(self) -> str:
        """获取企业微信访问令牌（带并发保护）"""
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
                resp = await client.get(
                    "https://qyapi.weixin.qq.com/cgi-bin/gettoken",
                    params={"corpid": self.corp_id, "corpsecret": self.app_secret},
                    timeout=10,
                )
                data = resp.json()

            if data.get("errcode", 0) != 0:
                raise Exception(f"WeCom token error: {data.get('errmsg')}")

            # 原子更新缓存
            self._token_cache = {
                "token": data["access_token"],
                "expires_at": now + data.get("expires_in", 7200)
            }
            logger.info("WeCom access token refreshed")
            return self._token_cache["token"]

    async def send_text_message(self, user_id: str, content: str) -> bool:
        """发送文本消息"""
        try:
            token = await self.get_access_token()
            url = f"https://qyapi.weixin.qq.com/cgi-bin/message/send?access_token={token}"
            payload = {
                "touser": user_id,
                "msgtype": "text",
                "agentid": int(self.agent_id),
                "text": {"content": content[:4000]},
                "safe": 0,
            }
            async with httpx.AsyncClient() as client:
                resp = await client.post(url, json=payload, timeout=10)
                data = resp.json()

            if data.get("errcode", 0) != 0:
                logger.error(f"WeCom send message failed: {data}")
                return False
            return True
        except Exception as e:
            logger.error(f"WeCom send_text_message error: {e}")
            return False

    async def send_group_message(self, chat_id: str, content: str) -> bool:
        """发送群消息"""
        try:
            token = await self.get_access_token()
            url = f"https://qyapi.weixin.qq.com/cgi-bin/appchat/send?access_token={token}"
            payload = {
                "chatid": chat_id,
                "msgtype": "text",
                "text": {"content": content[:4000]},
            }
            async with httpx.AsyncClient() as client:
                resp = await client.post(url, json=payload, timeout=10)
                data = resp.json()

            if data.get("errcode", 0) != 0:
                logger.error(f"WeCom send group message failed: {data}")
                return False
            return True
        except Exception as e:
            logger.error(f"WeCom send_group_message error: {e}")
            return False

    async def create_group(
        self,
        name: str,
        owner_id: str,
        member_ids: List[str]
    ) -> Optional[str]:
        """创建群聊"""
        try:
            token = await self.get_access_token()
            url = f"https://qyapi.weixin.qq.com/cgi-bin/appchat/create?access_token={token}"
            payload = {
                "name": name,
                "owner": owner_id,
                "userlist": member_ids,
            }
            async with httpx.AsyncClient() as client:
                resp = await client.post(url, json=payload, timeout=10)
                data = resp.json()

            if data.get("errcode", 0) == 0:
                return data.get("chatid")
            else:
                logger.error(f"WeCom create group failed: {data}")
                return None
        except Exception as e:
            logger.error(f"WeCom create_group error: {e}")
            return None

    async def update_group(self, chat_id: str, **kwargs) -> bool:
        """更新群信息"""
        try:
            token = await self.get_access_token()
            url = f"https://qyapi.weixin.qq.com/cgi-bin/appchat/update?access_token={token}"
            payload = {"chatid": chat_id}
            payload.update(kwargs)

            async with httpx.AsyncClient() as client:
                resp = await client.post(url, json=payload, timeout=10)
                data = resp.json()

            if data.get("errcode", 0) != 0:
                logger.error(f"WeCom update group failed: {data}")
                return False
            return True
        except Exception as e:
            logger.error(f"WeCom update_group error: {e}")
            return False

    async def download_media(self, media_id: str, save_path: str) -> bool:
        """下载媒体文件"""
        try:
            token = await self.get_access_token()
            url = f"https://qyapi.weixin.qq.com/cgi-bin/media/get?access_token={token}&media_id={media_id}"

            async with httpx.AsyncClient() as client:
                resp = await client.get(url, timeout=30)
                if resp.status_code == 200:
                    with open(save_path, "wb") as f:
                        f.write(resp.content)
                    return True
                return False
        except Exception as e:
            logger.error(f"WeCom download_media error: {e}")
            return False

    async def list_department_users(self, dept_id: Optional[str] = None) -> List[Dict[str, Any]]:
        """获取部门成员列表"""
        try:
            token = await self.get_access_token()
            url = f"https://qyapi.weixin.qq.com/cgi-bin/user/simplelist?access_token={token}"
            params = {"department_id": dept_id or "1", "fetch_child": 1}

            async with httpx.AsyncClient() as client:
                resp = await client.get(url, params=params, timeout=10)
                data = resp.json()

            if data.get("errcode", 0) == 0:
                return data.get("userlist", [])
            else:
                logger.error(f"WeCom list_department_users failed: {data}")
                return []
        except Exception as e:
            logger.error(f"WeCom list_department_users error: {e}")
            return []

    def parse_incoming_message(self, raw_data: Dict[str, Any]) -> Optional[IncomingMessage]:
        """解析企微XML消息（需要在实际使用时实现XML解析）"""
        # 这里需要根据实际的XML结构来解析
        # 暂时返回None，在实际集成时补充
        return None

    async def verify_callback(self, request_data: Dict[str, Any]) -> Optional[str]:
        """验证企微回调（需要实现AES解密）"""
        # 这里需要实现企微的回调验证逻辑
        # 暂时返回None，在实际集成时补充
        return None
