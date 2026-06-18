"""
简单的 JWT token 认证（供任务看板使用）
"""
import logging
from datetime import datetime, timedelta
from typing import Optional

import jwt
from fastapi import HTTPException, Security
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import select

from clawwork.config import settings
from clawwork.database import get_db
from clawwork.models import SystemAdminUser

logger = logging.getLogger(__name__)

_security = HTTPBearer(auto_error=False)


def create_taskboard_token(user_id: str, expire_minutes: Optional[int] = None) -> str:
    """Generate a short-lived JWT for taskboard access."""
    exp = expire_minutes or settings.jwt_expire_minutes
    payload = {
        "sub": user_id,
        "exp": datetime.utcnow() + timedelta(minutes=exp),
        "type": "taskboard",
    }
    return jwt.encode(payload, settings.jwt_secret_key, algorithm=settings.jwt_algorithm)


def get_current_user_id(
    credentials: HTTPAuthorizationCredentials = Security(_security),
) -> str:
    """FastAPI dependency: extract user_id from Bearer JWT."""
    if not credentials:
        raise HTTPException(401, "Not authenticated")
    try:
        payload = jwt.decode(
            credentials.credentials,
            settings.jwt_secret_key,
            algorithms=[settings.jwt_algorithm],
        )
        user_id = payload.get("sub")
        if not user_id:
            raise HTTPException(401, "Invalid token")
        return user_id
    except jwt.ExpiredSignatureError:
        raise HTTPException(401, "Token expired")
    except jwt.InvalidTokenError:
        raise HTTPException(401, "Invalid token")


def is_system_admin(channel: str, userid: str) -> bool:
    """Return whether a channel userid is enabled as a system administrator."""
    if not channel or not userid:
        return False
    try:
        with get_db() as db:
            row = db.execute(
                select(SystemAdminUser.id).where(
                    SystemAdminUser.channel == channel,
                    SystemAdminUser.userid == userid,
                    SystemAdminUser.enabled == 1,
                )
            ).first()
            return row is not None
    except Exception as exc:
        logger.error("system admin lookup failed for %s:%s: %s", channel, userid, exc)
        return False
