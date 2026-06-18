"""
Recent Turns Buffer — lightweight anti-forgetting mechanism

Stores the last N conversation turns per user in Redis.
Injected into OpenClaw instructions so recent context survives context compression.
"""

import json
import logging
from clawwork.redis_client import redis_client

logger = logging.getLogger(__name__)

REDIS_KEY_PREFIX = "clawwork:recent:"
MAX_TURNS = 10
TTL_SECONDS = 7 * 24 * 60 * 60  # 1 week


def save_turn(user_id: str, user_input: str, ai_response: str) -> None:
    """Save a conversation turn (fire-and-forget, never raises)."""
    try:
        key = f"{REDIS_KEY_PREFIX}{user_id}"
        turn = json.dumps({"u": user_input, "a": ai_response}, ensure_ascii=False)

        pipe = redis_client.pipeline()
        pipe.rpush(key, turn)
        pipe.ltrim(key, -MAX_TURNS, -1)
        pipe.expire(key, TTL_SECONDS)
        pipe.execute()
    except Exception as e:
        logger.warning(f"save_turn failed [{user_id}]: {e}")


def get_recent_context(user_id: str) -> str:
    """Build a recent conversation summary string for instructions."""
    try:
        key = f"{REDIS_KEY_PREFIX}{user_id}"
        raw_list = redis_client.lrange(key, 0, -1)
        if not raw_list:
            return ""

        lines = []
        for raw in raw_list:
            turn = json.loads(raw if isinstance(raw, str) else raw.decode("utf-8"))
            u = turn.get("u", "")
            a = turn.get("a", "")
            if len(a) > 150:
                a = a[:147] + "..."
            lines.append(f"- User: {u}")
            lines.append(f"  AI: {a}")

        return "\n".join(lines)
    except Exception as e:
        logger.warning(f"get_recent_context failed [{user_id}]: {e}")
        return ""
