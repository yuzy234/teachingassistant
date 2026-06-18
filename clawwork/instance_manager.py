"""
OpenClaw User Instance Manager

Manages per-user OpenClaw instances via Host Service HTTP API.
"""

import logging
import secrets
from datetime import datetime
from typing import Optional
from dataclasses import dataclass

import httpx

from clawwork.models import UserInstance
from clawwork.database import get_db
from clawwork.config import settings

logger = logging.getLogger(__name__)

PORT_MIN = 19001
PORT_MAX = 19999
_CHANNEL_PREFIX = {
    "feishu": "feishu",
    "wecom": "wecom",
    "wecom_app": "wecom",
    "wecom-kf": "wecom",
}


def normalize_instance_user_id(user_id: str, channel: Optional[str] = None) -> str:
    raw = str(user_id)
    if not channel:
        return raw
    prefix = _CHANNEL_PREFIX.get(channel, channel.replace("-", "_"))
    if raw.startswith(f"{prefix}_"):
        return raw
    return f"{prefix}_{raw}"


@dataclass
class InstanceInfo:
    user_id: str
    host_url: str
    port: int
    token: str
    base_url: str
    status: str


class InstanceManager:
    def __init__(self, default_host_url: str):
        self.default_host_url = default_host_url
        self._cache: dict[str, InstanceInfo] = {}

    async def get_instance(self, user_id: str, channel: Optional[str] = None) -> InstanceInfo:
        scoped_user_id = normalize_instance_user_id(user_id, channel)
        cached = self._cache.get(scoped_user_id)
        if cached and cached.status == "running":
            self._update_last_active(scoped_user_id)
            return cached

        with get_db() as db:
            instance = db.query(UserInstance).filter_by(user_id=str(scoped_user_id)).first()
            if instance is None:
                logger.info(f"Auto-provisioning instance for user {scoped_user_id}")
                instance = await self._provision_instance(db, scoped_user_id, channel=channel)
                db.commit()
            info = self._to_info(instance)

        if info.status != "running":
            await self._call_host_start(info)
            with get_db() as db:
                inst = db.query(UserInstance).filter_by(user_id=str(scoped_user_id)).first()
                if inst:
                    inst.status = "running"
                    inst.last_active_at = datetime.now()
                    db.commit()
            info.status = "running"

        self._cache[scoped_user_id] = info
        return info

    async def provision(
        self,
        user_id: str,
        host_url: Optional[str] = None,
        user_context: Optional[dict] = None,
        channel: Optional[str] = None,
    ) -> InstanceInfo:
        scoped_user_id = normalize_instance_user_id(user_id, channel)
        merged_context = dict(user_context or {})
        if channel and not merged_context.get("channel"):
            merged_context["channel"] = _CHANNEL_PREFIX.get(channel, channel)
        with get_db() as db:
            existing = db.query(UserInstance).filter_by(user_id=str(scoped_user_id)).first()
            if existing:
                logger.info(f"Instance already exists for user {scoped_user_id}")
                return self._to_info(existing)
            instance = await self._provision_instance(db, scoped_user_id, host_url, merged_context, channel=channel)
            db.commit()
            return self._to_info(instance)

    async def stop_instance(self, user_id: str, channel: Optional[str] = None):
        scoped_user_id = normalize_instance_user_id(user_id, channel)
        with get_db() as db:
            instance = db.query(UserInstance).filter_by(user_id=str(scoped_user_id)).first()
            if not instance:
                return
            info = self._to_info(instance)
            await self._call_host_stop(info)
            instance.status = "stopped"
            db.commit()
        self._cache.pop(scoped_user_id, None)

    def get_all_instances(self) -> list[dict]:
        with get_db() as db:
            instances = db.query(UserInstance).all()
            return [
                {
                    "user_id": i.user_id,
                    "host_url": i.host_url,
                    "port": i.port,
                    "status": i.status,
                    "base_url": i.instance_base_url,
                    "created_at": i.created_at.isoformat() if i.created_at else None,
                    "last_active_at": i.last_active_at.isoformat() if i.last_active_at else None,
                }
                for i in instances
            ]

    async def _provision_instance(
        self,
        db,
        user_id: str,
        host_url: Optional[str] = None,
        user_context: Optional[dict] = None,
        channel: Optional[str] = None,
    ) -> UserInstance:
        target_host = host_url or self.default_host_url
        port = self._allocate_port(db, target_host)
        token = secrets.token_hex(24)

        await self._call_host_create(target_host, user_id, port, token, user_context, channel=channel)

        instance = UserInstance(
            user_id=str(user_id),
            host_url=target_host,
            port=port,
            token=token,
            status="created",
        )
        db.add(instance)
        logger.info(f"Provisioned instance: user={user_id}, host={target_host}, port={port}")
        return instance

    def _allocate_port(self, db, host_url: str) -> int:
        import socket
        used_ports = {row[0] for row in db.query(UserInstance.port).filter_by(host_url=host_url).all()}
        for port in range(PORT_MIN, PORT_MAX + 1):
            if port in used_ports:
                continue
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                try:
                    s.bind(("127.0.0.1", port))
                    return port
                except OSError:
                    continue
        raise RuntimeError(f"No available ports on {host_url}")

    def _to_info(self, instance: UserInstance) -> InstanceInfo:
        return InstanceInfo(
            user_id=instance.user_id,
            host_url=instance.host_url,
            port=instance.port,
            token=instance.token,
            base_url=instance.instance_base_url,
            status=instance.status,
        )

    def _update_last_active(self, user_id: str):
        try:
            with get_db() as db:
                inst = db.query(UserInstance).filter_by(user_id=str(user_id)).first()
                if inst:
                    inst.last_active_at = datetime.now()
                    db.commit()
        except Exception as e:
            logger.debug(f"Failed to update last_active: {e}")

    async def _call_host_create(
        self,
        host_url: str,
        user_id: str,
        port: int,
        token: str,
        user_context: Optional[dict] = None,
        channel: Optional[str] = None,
    ):
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.post(
                f"{host_url}/instances",
                json={
                    "user_id": str(user_id),
                    "port": port,
                    "token": token,
                    "user_context": user_context,
                    "channel": channel,
                },
            )
            resp.raise_for_status()

    async def _call_host_start(self, info: InstanceInfo):
        async with httpx.AsyncClient(timeout=20.0) as client:
            resp = await client.post(f"{info.host_url}/instances/{info.user_id}/start")
            resp.raise_for_status()

    async def _call_host_stop(self, info: InstanceInfo):
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(f"{info.host_url}/instances/{info.user_id}/stop")
            resp.raise_for_status()


_instance_manager: Optional[InstanceManager] = None


def get_instance_manager() -> InstanceManager:
    global _instance_manager
    if _instance_manager is None:
        host_url = settings.openclaw_host_service_url
        if not host_url:
            raise ValueError("OPENCLAW_HOST_SERVICE_URL not configured")
        _instance_manager = InstanceManager(default_host_url=host_url)
    return _instance_manager
