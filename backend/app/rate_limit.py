"""
Per-IP rate limiting for the public Hub API.

This is the cheap insurance the project didn't have: nothing previously
stopped a single misbehaving client, scraper, or a frontend bug that loops a
request from hammering Supabase with unbounded traffic and turning into a
surprise bill. A simple in-process fixed-window counter is enough at this
project's scale -- no Redis dependency required, though it will use Redis
for the counters if one is already configured (cache.create_redis_client),
so limits are shared across multiple worker processes instead of each
process getting its own independent allowance.
"""
from __future__ import annotations

import time
from typing import Callable

from fastapi import Request
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import JSONResponse

from . import config

# Paths exempt from rate limiting: deploy-platform health checks shouldn't
# ever be throttled, or the platform may decide the service is down.
_EXEMPT_PATHS = {"/health"}

# In-process fallback store: ip -> (window_start_epoch_seconds, count).
# Cleared lazily (expired entries are overwritten in place, never explicitly
# swept) -- at this project's traffic volume the dict size is bounded by
# "distinct IPs seen in the last window", which is small.
_local_counters: dict[str, tuple[float, int]] = {}


def _client_ip(request: Request) -> str:
    # Trust X-Forwarded-For's first hop only if the deploy sits behind a
    # reverse proxy that sets it (Cloudflare, nginx, etc.) -- falls back to
    # the direct connecting IP otherwise.
    forwarded = request.headers.get("x-forwarded-for")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return request.client.host if request.client else "unknown"


async def _check_local(ip: str, limit: int, window_seconds: int) -> tuple[bool, int]:
    now = time.time()
    window_start, count = _local_counters.get(ip, (now, 0))
    if now - window_start >= window_seconds:
        window_start, count = now, 0
    count += 1
    _local_counters[ip] = (window_start, count)
    retry_after = max(1, int(window_seconds - (now - window_start)))
    return count <= limit, retry_after


async def _check_redis(redis_client, ip: str, limit: int, window_seconds: int) -> tuple[bool, int]:
    key = f"{config.REDIS_KEY_PREFIX}:ratelimit:{ip}"
    try:
        count = await redis_client.incr(key)
        if count == 1:
            await redis_client.expire(key, window_seconds)
        ttl = await redis_client.ttl(key)
        retry_after = ttl if ttl and ttl > 0 else window_seconds
        return count <= limit, retry_after
    except Exception:
        # Redis hiccup -- fail open to the in-process counter rather than
        # either blocking every request or letting rate limiting silently
        # stop working entirely.
        return await _check_local(ip, limit, window_seconds)


class RateLimitMiddleware(BaseHTTPMiddleware):
    def __init__(self, app, *, limit: int, window_seconds: int):
        super().__init__(app)
        self.limit = limit
        self.window_seconds = window_seconds

    async def dispatch(self, request: Request, call_next: Callable):
        if request.url.path in _EXEMPT_PATHS or self.limit <= 0:
            return await call_next(request)

        ip = _client_ip(request)
        redis_client = getattr(request.app.state, "redis", None)
        if redis_client is not None:
            allowed, retry_after = await _check_redis(redis_client, ip, self.limit, self.window_seconds)
        else:
            allowed, retry_after = await _check_local(ip, self.limit, self.window_seconds)

        if not allowed:
            return JSONResponse(
                status_code=429,
                content={"error": "Too many requests. Please slow down and try again shortly."},
                headers={"Retry-After": str(retry_after)},
            )

        return await call_next(request)
