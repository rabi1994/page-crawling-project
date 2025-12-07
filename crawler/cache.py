import json
import time
from typing import Any, Optional

import redis

from crawler.config import settings

_client = redis.Redis(
    host=settings.redis_host,
    port=settings.redis_port,
    db=settings.redis_db,
    decode_responses=True,
)

_KEY_TRACKING_SET = "cache:keys"


def _cap_keys(max_keys: int) -> None:
    """Trim cached keys to the max size using LRU-ish tracking."""
    current = _client.zcard(_KEY_TRACKING_SET)
    if current and current > max_keys:
        to_trim = current - max_keys
        victims = _client.zpopmin(_KEY_TRACKING_SET, to_trim)  # returns list of (key, score)
        if victims:
            keys = [key for key, _ in victims]
            _client.delete(*keys)


def set_json(key: str, value: Any, ttl_seconds: Optional[int] = None) -> None:
    payload = json.dumps(value, default=str)
    ttl = ttl_seconds or settings.cache_ttl_seconds
    _client.set(key, payload, ex=ttl)
    now = time.time()
    _client.zadd(_KEY_TRACKING_SET, {key: now})
    _cap_keys(settings.cache_max_keys)


def get_json(key: str) -> Optional[Any]:
    payload = _client.get(key)
    if payload is None:
        return None
    try:
        return json.loads(payload)
    except json.JSONDecodeError:
        return None


def invalidate(keys: list[str]) -> None:
    if not keys:
        return
    _client.delete(*keys)
    _client.zrem(_KEY_TRACKING_SET, *keys)


def invalidate_prefix(prefix: str) -> None:
    match = f"{prefix}*"
    keys = list(_client.scan_iter(match))
    if keys:
        invalidate(keys)
