"""用 Redis CAS 把熔断计数和半开租约作为同一状态更新。"""
import asyncio
from dataclasses import asdict
import json
import logging

from redis.exceptions import WatchError

from app.infrastructure.resilience import CircuitBreakerRegistry, _CircuitState

logger = logging.getLogger(__name__)


class SharedCircuitBreakerRegistry(CircuitBreakerRegistry):
    def __init__(self, cache, failure_threshold=3, reset_seconds=60.0):
        super().__init__(failure_threshold=failure_threshold, reset_seconds=reset_seconds)
        self._cache = cache

    @property
    def shared(self):
        return self._cache.enabled

    def _key(self, tool_name):
        return f"cartbridge:breaker:v2:{tool_name}"

    async def _atomic(self, tool_name, action, now, **details):
        key = self._key(tool_name)
        async with asyncio.timeout(2):
            while True:
                try:
                    async with self._cache.client.pipeline(transaction=True) as pipe:
                        await pipe.watch(key)
                        raw = await pipe.get(key)
                        original = _CircuitState(**json.loads(raw)) if raw is not None else None
                        if now is None:
                            seconds, micros = await pipe.time()
                            stamp = seconds + micros / 1_000_000
                        else:
                            stamp = now
                        state, result = self._transition(original, action, stamp, shared=True, **details)
                        if state != original:
                            ttl = int(max(600, self.reset_seconds * 10,
                                          state.probe_until - stamp + self.reset_seconds)) + 1
                            pipe.multi()
                            pipe.set(key, json.dumps(asdict(state)), ex=ttl)
                            await pipe.execute()
                        return result
                except WatchError:
                    # 并发更改后需重读持有者和冷却时间。
                    continue

    async def acquire(self, tool_name, *, lease_seconds, now=None):
        if self.shared:
            try:
                return await self._atomic(tool_name, "acquire", now, lease_seconds=lease_seconds)
            except Exception as error:
                logger.warning("共享熔断暂不可用，使用本地状态：%s", type(error).__name__)
        return await super().acquire(tool_name, lease_seconds=lease_seconds, now=now)

    async def resolve(self, tool_name, permit, outcome, *, now=None):
        if not permit.shared:
            return await super().resolve(tool_name, permit, outcome, now=now)
        try:
            return await self._atomic(tool_name, outcome, now, permit=permit)
        except Exception as error:
            logger.warning("共享熔断未收到结果，保留到租约到期：%s", type(error).__name__)
            return False

    async def inspect_status(self, tool_name, *, now=None):
        if self.shared:
            try:
                return await self._atomic(tool_name, "status", now)
            except Exception as error:
                logger.warning("共享熔断读取失败：%s", type(error).__name__)
        return await super().inspect_status(tool_name, now=now)
