"""Channel plugin loader.

CHANNELS_ENABLED .env 列出多个 channel 名（逗号分隔），每项对应
`clawwork/channels/<name>.py` 文件，需实现：

    async def register(app: FastAPI) -> None: ...
    async def shutdown() -> None: ...   # 可选

main.py 的 lifespan 在 startup 时遍历调用 register；shutdown 时反向调
shutdown（如果有）。Channel 自己负责挂路由 / 启 WS / 起后台 task。

新增一个 channel 的步骤：
  1. 写 clawwork/channels/<name>.py 实现 register
  2. .env 在 CHANNELS_ENABLED 加上 <name>
  3. 重启
"""
from __future__ import annotations

import importlib
import logging
from typing import Any, Callable, Coroutine

from clawwork.config import settings

logger = logging.getLogger(__name__)

# Channel name 别名：CHANNELS_ENABLED 写简称，loader 映射到实际入口模块
# 例：CHANNELS_ENABLED=feishu → clawwork.channels.feishu_ws（feishu.py 是 send helper）
_ALIASES: dict[str, str] = {
    "feishu": "feishu_ws",
}

# 已注册的 shutdown hook，按注册顺序倒序执行
_shutdown_hooks: list[tuple[str, Callable[[], Coroutine[Any, Any, None]]]] = []


async def register_enabled_channels(app) -> None:
    names = settings.channels_enabled_list
    if not names:
        logger.info("channels_loader: CHANNELS_ENABLED 为空，跳过")
        return
    for name in names:
        if not name.replace("_", "").isalnum():
            logger.error(f"channels_loader: invalid channel name '{name}', skip")
            continue
        mod_name = _ALIASES.get(name, name)
        try:
            mod = importlib.import_module(f"clawwork.channels.{mod_name}")
        except ImportError as e:
            logger.error(f"channels_loader: import clawwork.channels.{mod_name} failed: {e}")
            continue
        register = getattr(mod, "register", None)
        if not callable(register):
            logger.error(
                f"channels_loader: clawwork.channels.{mod_name} 缺少 async def register(app)"
            )
            continue
        try:
            await register(app)
            logger.info(f"channels_loader: '{name}' registered (module={mod_name})")
        except Exception as e:
            logger.error(f"channels_loader: register '{name}' failed: {e}", exc_info=True)
            continue
        shutdown = getattr(mod, "shutdown", None)
        if callable(shutdown):
            _shutdown_hooks.append((name, shutdown))


async def shutdown_enabled_channels() -> None:
    while _shutdown_hooks:
        name, fn = _shutdown_hooks.pop()
        try:
            await fn()
            logger.info(f"channels_loader: '{name}' shutdown")
        except Exception as e:
            logger.warning(f"channels_loader: shutdown '{name}' failed: {e}")
