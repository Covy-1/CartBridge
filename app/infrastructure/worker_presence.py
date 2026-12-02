"""使用 Redis 服务端时钟维护执行 Worker 的存活租约。"""
import asyncio
import hashlib

from sqlalchemy.engine import make_url


class WorkerPresence:
    interval = 3
    ttl = 12

    def __init__(self, redis, database_url):
        self.redis = redis
        url = make_url(database_url)
        identity = f"{url.get_backend_name()}://{url.host or ''}:{url.port or ''}/{url.database or ''}"
        self.key = "cartbridge:run-workers:" + hashlib.sha256(identity.encode()).hexdigest()[:24]

    async def _now(self):
        seconds, micros = await self.redis.time()
        return seconds + micros / 1_000_000

    async def pulse(self, worker_id):
        async with asyncio.timeout(2):
            now = await self._now()
            async with self.redis.pipeline(transaction=True) as transaction:
                transaction.zadd(self.key, {worker_id: now + self.ttl})
                transaction.zremrangebyscore(self.key, "-inf", now)
                transaction.expire(self.key, 2 * self.ttl)
                await transaction.execute()

    async def count(self):
        async with asyncio.timeout(2):
            now = await self._now()
            return await self.redis.zcount(self.key, f"({now}", "+inf")

    async def remove(self, worker_id):
        async with asyncio.timeout(2):
            await self.redis.zrem(self.key, worker_id)
