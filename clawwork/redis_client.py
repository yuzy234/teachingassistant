import logging

import redis
from clawwork.config import settings

logger = logging.getLogger(__name__)
_redis_client = None


class _MemoryRedis:
    def __init__(self):
        self._store = {}

    def get(self, key):
        item = self._store.get(key)
        if item is None:
            return None
        value, expires_at = item
        if expires_at is not None:
            import time
            if time.time() >= expires_at:
                self._store.pop(key, None)
                return None
        return value

    def set(self, key, value, ex=None):
        expires_at = None
        if ex:
            import time
            expires_at = time.time() + int(ex)
        self._store[key] = (value, expires_at)
        return True


def get_redis():
    global _redis_client
    if _redis_client is None:
        client = redis.from_url(settings.redis_url, decode_responses=False)
        try:
            client.ping()
            _redis_client = client
        except Exception as exc:
            logger.warning("Redis unavailable, using in-memory cache: %s", exc)
            _redis_client = _MemoryRedis()
    return _redis_client


redis_client = get_redis()
