"""
通道管理器
"""
import json
import logging
import os
import threading
from pathlib import Path
from typing import Optional, Dict, Any

from .base import MessageChannel, ChannelConfig
from .wecom_channel import WeComChannel
from .feishu_channel import FeishuChannel

logger = logging.getLogger(__name__)


class ChannelManager:
    """通道管理器（单例）"""

    _instance = None
    _lock = threading.Lock()

    def __new__(cls):
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:  # 双重检查
                    cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self):
        if not hasattr(self, '_initialized'):
            with self._lock:
                if not hasattr(self, '_initialized'):
                    self.config_file = Path.home() / ".clawwork" / "channels.json"
                    self.config_file.parent.mkdir(parents=True, exist_ok=True)
                    self._channels: Dict[str, MessageChannel] = {}
                    self._active_channel: Optional[str] = None
                    self._initialized = True
                    self._load_config()

    def _load_config(self):
        """加载配置"""
        if not self.config_file.exists():
            self._save_default_config()
            return

        try:
            with open(self.config_file) as f:
                config_data = json.load(f)

            self._active_channel = config_data.get("active_channel")

            # 清空现有通道
            self._channels.clear()

            for channel_name, channel_data in config_data.get("channels", {}).items():
                if not channel_data.get("enabled", False):
                    continue

                config = ChannelConfig(
                    channel_type=channel_data["type"],
                    enabled=True,
                    config=channel_data["config"]
                )

                if channel_data["type"] == "wecom":
                    self._channels[channel_name] = WeComChannel(config)
                elif channel_data["type"] == "feishu":
                    self._channels[channel_name] = FeishuChannel(config)

            logger.info(f"Loaded {len(self._channels)} channel(s), active: {self._active_channel}")
        except Exception as e:
            logger.error(f"Failed to load channel config: {e}")

    def _save_default_config(self):
        """保存默认配置"""
        default_config = {
            "active_channel": "wecom",
            "channels": {
                "wecom": {
                    "type": "wecom",
                    "enabled": False,
                    "config": {
                        "corp_id": "",
                        "app_secret": "",
                        "agent_id": "",
                        "token": "",
                        "encoding_aes_key": ""
                    }
                },
                "feishu": {
                    "type": "feishu",
                    "enabled": False,
                    "config": {
                        "app_id": "",
                        "app_secret": "",
                        "verification_token": "",
                        "encrypt_key": ""
                    }
                }
            }
        }
        with open(self.config_file, "w") as f:
            json.dump(default_config, f, indent=2, ensure_ascii=False)
        # 设置严格权限：仅所有者可读写
        os.chmod(self.config_file, 0o600)
        logger.info(f"Created default channel config at {self.config_file}")

    def get_active_channel(self) -> Optional[MessageChannel]:
        """获取当前激活的通道"""
        if self._active_channel and self._active_channel in self._channels:
            return self._channels[self._active_channel]
        return None

    def get_channel(self, name: str) -> Optional[MessageChannel]:
        """获取指定通道"""
        return self._channels.get(name)

    def list_channels(self) -> Dict[str, Dict[str, Any]]:
        """列出所有通道"""
        result = {}
        try:
            with open(self.config_file) as f:
                config_data = json.load(f)

            for name, data in config_data.get("channels", {}).items():
                result[name] = {
                    "type": data["type"],
                    "enabled": data["enabled"],
                    "is_active": name == self._active_channel
                }
        except Exception as e:
            logger.error(f"Failed to list channels: {e}")
        return result

    def set_active_channel(self, name: str) -> bool:
        """设置激活通道"""
        try:
            with open(self.config_file) as f:
                config_data = json.load(f)

            if name not in config_data.get("channels", {}):
                logger.error(f"Channel {name} not found")
                return False

            config_data["active_channel"] = name

            with open(self.config_file, "w") as f:
                json.dump(config_data, f, indent=2, ensure_ascii=False)
            # 确保权限正确
            os.chmod(self.config_file, 0o600)

            self._active_channel = name
            self._load_config()
            logger.info(f"Switched to channel: {name}")
            return True
        except Exception as e:
            logger.error(f"Failed to set active channel: {e}")
            return False

    def configure_channel(self, name: str, config: Dict[str, Any]) -> bool:
        """配置通道"""
        try:
            with open(self.config_file) as f:
                config_data = json.load(f)

            if name not in config_data.get("channels", {}):
                logger.error(f"Channel {name} not found")
                return False

            config_data["channels"][name]["config"].update(config)
            config_data["channels"][name]["enabled"] = True

            with open(self.config_file, "w") as f:
                json.dump(config_data, f, indent=2, ensure_ascii=False)
            # 确保权限正确
            os.chmod(self.config_file, 0o600)

            self._load_config()
            logger.info(f"Configured channel: {name}")
            return True
        except Exception as e:
            logger.error(f"Failed to configure channel: {e}")
            return False

    def reload(self):
        """重新加载配置"""
        self._load_config()


# 全局单例
channel_manager = ChannelManager()
