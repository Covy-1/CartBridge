"""按签名买家限制触发模型的操作，多个 API 共用 Redis 滚动窗口。"""
import asyncio
import hashlib
import uuid

from sqlalchemy.engine import make_url


_ADMIT = """
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
local window = 60000
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window)
if redis.call('ZSCORE', KEYS[1], ARGV[2]) then return 0 end
if redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[1]) then
  local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
  return math.max(1, math.ceil((tonumber(oldest[2]) + window - now) / 1000))
end
redis.call('ZADD', KEYS[1], now, ARGV[2])
redis.call('PEXPIRE', KEYS[1], window)
return 0
"""


class BuyerAdmissionError(RuntimeError):
    def __init__(self, status: int, detail: str, retry_after: int):
        super().__init__(detail)
        self.status = status
        self.retry_after = retry_after


class BuyerAdmissionLimiter:
    def __init__(self, redis, database_url: str, max_per_minute: int):
        self.redis = redis
        self.max_per_minute = max_per_minute
        url = make_url(database_url)
        scope = f"{url.get_backend_name()}://{url.host or ''}:{url.port or ''}/{url.database or ''}"
        self.key_prefix = "cartbridge:buyer-admission:" + self._digest(scope)[:24]

    @staticmethod
    def _digest(value: str) -> str:
        return hashlib.sha256(value.encode()).hexdigest()

    async def check(self, buyer: str, operation: str | None = None) -> None:
        key = f"{self.key_prefix}:{self._digest(buyer)}"
        member = self._digest(operation) if operation is not None else uuid.uuid4().hex
        try:
            async with asyncio.timeout(2):
                retry = int(await self.redis.eval(_ADMIT, 1, key, self.max_per_minute, member))
        except Exception as error:
            raise BuyerAdmissionError(503, "暂时无法校验账号请求额度，请稍后重试", 3) from error
        if retry:
            raise BuyerAdmissionError(429, "该账号的选购与模型操作过于频繁，请稍后重试", retry)
