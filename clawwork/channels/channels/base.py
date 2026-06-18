"""
消息通道抽象基类
"""
from abc import ABC, abstractmethod
from typing import Optional, Dict, Any, List
from dataclasses import dataclass
from enum import Enum


class MessageType(Enum):
    """消息类型"""
    TEXT = "text"
    IMAGE = "image"
    FILE = "file"
    AUDIO = "audio"
    VIDEO = "video"
    LINK = "link"


@dataclass
class IncomingMessage:
    """统一的消息结构"""
    msg_id: str
    from_user: str  # 通道内的用户ID
    msg_type: MessageType
    content: str  # 文本内容或文件路径
    timestamp: int
    chat_id: Optional[str] = None  # 群聊ID（如果是群消息）
    raw_data: Optional[Dict[str, Any]] = None


@dataclass
class ChannelConfig:
    """通道配置"""
    channel_type: str  # "wecom" or "feishu"
    enabled: bool
    config: Dict[str, Any]  # 各通道特定配置


class MessageChannel(ABC):
    """消息通道抽象基类"""

    def __init__(self, config: ChannelConfig):
        self.config = config
        self.channel_type = config.channel_type

    @abstractmethod
    async def get_access_token(self) -> str:
        """获取访问令牌"""
        pass

    @abstractmethod
    async def send_text_message(self, user_id: str, content: str) -> bool:
        """发送文本消息"""
        pass

    @abstractmethod
    async def send_group_message(self, chat_id: str, content: str) -> bool:
        """发送群消息"""
        pass

    @abstractmethod
    async def create_group(
        self,
        name: str,
        owner_id: str,
        member_ids: List[str]
    ) -> Optional[str]:
        """创建群聊，返回群ID"""
        pass

    @abstractmethod
    async def download_media(self, media_id: str, save_path: str) -> bool:
        """下载媒体文件"""
        pass

    @abstractmethod
    async def list_department_users(self, dept_id: Optional[str] = None) -> List[Dict[str, Any]]:
        """获取部门成员列表"""
        pass

    @abstractmethod
    def parse_incoming_message(self, raw_data: Dict[str, Any]) -> Optional[IncomingMessage]:
        """解析收到的消息"""
        pass

    @abstractmethod
    async def verify_callback(self, request_data: Dict[str, Any]) -> Optional[str]:
        """验证回调请求，返回验证响应"""
        pass

    @abstractmethod
    async def update_group(self, chat_id: str, **kwargs) -> bool:
        """更新群信息"""
        pass
