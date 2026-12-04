"""MySQL 买家账号与 Redis 浏览器会话。"""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import re
import secrets
from dataclasses import dataclass
from uuid import uuid4

from anyio import CapacityLimiter, to_thread
from redis.exceptions import RedisError
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

SESSION_TTL = 8 * 60 * 60
PASSWORD_MIN_LENGTH = 15
PASSWORD_MAX_LENGTH = 128
_USERNAME = re.compile(r"[a-z0-9][a-z0-9_-]{2,31}", re.ASCII | re.IGNORECASE)
_SESSION_TOKEN = re.compile(r"[A-Za-z0-9_-]{43}")
_DUMMY_SALT = secrets.token_bytes(16)
_INCREMENT = """
local count = redis.call('INCR', KEYS[1])
if count == 1 then redis.call('EXPIRE', KEYS[1], ARGV[1]) end
return count
"""


class AccountError(ValueError):
    def __init__(self, status: int, message: str, *, retry_after: int | None = None):
        super().__init__(message)
        self.status = status
        self.retry_after = retry_after


@dataclass(frozen=True)
class BrowserBuyer:
    buyer_id: str
    username: str


def account_credentials(value: object) -> tuple[str, bytes]:
    if not isinstance(value, dict) or set(value) != {"username", "password"}:
        raise AccountError(422, "请输入用户名和密码。")
    username = value["username"]
    if not isinstance(username, str) or not _USERNAME.fullmatch(username.strip()):
        raise AccountError(422, "用户名需为 3 至 32 位英文字母、数字、下划线或连字符，且以字母或数字开头。")
    password = value["password"]
    if not isinstance(password, str) or not PASSWORD_MIN_LENGTH <= len(password) <= PASSWORD_MAX_LENGTH:
        raise AccountError(422, f"密码需为 {PASSWORD_MIN_LENGTH} 至 {PASSWORD_MAX_LENGTH} 个字符。")
    try:
        encoded = password.encode("utf-8")
    except UnicodeEncodeError:
        raise AccountError(422, "密码包含无效字符。") from None
    return username.strip().lower(), encoded


def _derive(password: bytes, salt: bytes) -> bytes:
    return hashlib.scrypt(password, salt=salt, n=2**15, r=8, p=3, maxmem=64 * 1024**2, dklen=32)


def _digest(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


class BrowserAccounts:
    def __init__(self, engine, redis):
        self.engine = engine
        self.redis = redis
        url = engine.url
        scope = f"{url.host or ''}:{url.port or 3306}/{url.database or ''}"
        self.prefix = "cartbridge:browser-accounts:" + _digest(scope)[:24]
        self.password_workers = CapacityLimiter(2)

    async def throttle(self, method: str, client_ip: str, username: str) -> None:
        limits = [(f"{method}:ip:{_digest(client_ip)}", 6 if method == "register" else 40)]
        if method == "login":
            limits.append((f"login:user:{_digest(username)}", 10))
        try:
            async with asyncio.timeout(2):
                for key, limit in limits:
                    count = await self.redis.eval(_INCREMENT, 1, f"{self.prefix}:rate:{key}", 60)
                    if count > limit:
                        raise AccountError(429, "尝试次数过多，请稍后重试。", retry_after=60)
        except (RedisError, TimeoutError) as error:
            raise AccountError(503, "暂时无法校验登录请求，请稍后重试。") from error

    async def register(self, username: str, password: bytes) -> BrowserBuyer:
        buyer = BrowserBuyer("acct_" + uuid4().hex, username)
        salt = secrets.token_bytes(16)
        digest = await to_thread.run_sync(_derive, password, salt, limiter=self.password_workers)
        encoded = f"scrypt-v1${salt.hex()}${digest.hex()}"
        try:
            async with self.engine.begin() as db:
                await db.execute(text("INSERT INTO buyer_accounts (buyer_id, username, password_hash) "
                                      "VALUES (:buyer, :name, :hash)"),
                                 {"buyer": buyer.buyer_id, "name": username, "hash": encoded})
        except IntegrityError as error:
            if error.orig.args and error.orig.args[0] == 1062:
                raise AccountError(409, "该用户名已被使用。") from error
            raise AccountError(503, "账号存储暂不可用，请稍后重试。") from error
        except SQLAlchemyError as error:
            raise AccountError(503, "账号存储暂不可用，请稍后重试。") from error
        return buyer

    async def authenticate(self, username: str, password: bytes) -> BrowserBuyer:
        try:
            async with self.engine.connect() as db:
                row = (await db.execute(text("SELECT buyer_id, password_hash FROM buyer_accounts "
                                             "WHERE username = :name"), {"name": username})).one_or_none()
        except SQLAlchemyError as error:
            raise AccountError(503, "账号存储暂不可用，请稍后重试。") from error
        salt, expected = _DUMMY_SALT, bytes(32)
        if row is not None:
            try:
                version, salt_hex, digest_hex = row.password_hash.split("$")
                salt, expected = bytes.fromhex(salt_hex), bytes.fromhex(digest_hex)
                if version != "scrypt-v1" or len(salt) != 16 or len(expected) != 32:
                    raise ValueError("账号哈希格式无效")
            except ValueError as error:
                raise AccountError(503, "账号暂不可用，请稍后重试。") from error
        actual = await to_thread.run_sync(_derive, password, salt, limiter=self.password_workers)
        if not hmac.compare_digest(actual, expected) or row is None:
            raise AccountError(401, "用户名或密码错误。")
        return BrowserBuyer(row.buyer_id, username)

    def _session_key(self, token: str) -> str:
        return f"{self.prefix}:session:{_digest(token)}"

    async def start_session(self, buyer: BrowserBuyer, previous: str) -> str:
        token = secrets.token_urlsafe(32)
        try:
            async with asyncio.timeout(2), self.redis.pipeline(transaction=True) as pipe:
                pipe.set(self._session_key(token), f"{buyer.buyer_id}:{buyer.username}", ex=SESSION_TTL)
                if _SESSION_TOKEN.fullmatch(previous):
                    pipe.delete(self._session_key(previous))
                await pipe.execute()
        except (RedisError, TimeoutError) as error:
            raise AccountError(503, "暂时无法建立登录会话，请稍后重新登录。") from error
        return token

    async def read_session(self, token: str) -> BrowserBuyer | None:
        if not _SESSION_TOKEN.fullmatch(token):
            return None
        try:
            async with asyncio.timeout(2):
                entry = await self.redis.get(self._session_key(token))
        except (RedisError, TimeoutError) as error:
            raise AccountError(503, "登录会话暂不可用，请稍后重试。") from error
        if entry:
            buyer, username = entry.split(":", 1)
            return BrowserBuyer(buyer, username)
        return None

    async def end_session(self, token: str) -> None:
        if not _SESSION_TOKEN.fullmatch(token):
            return
        try:
            async with asyncio.timeout(2):
                await self.redis.delete(self._session_key(token))
        except (RedisError, TimeoutError) as error:
            raise AccountError(503, "暂时无法退出登录，请稍后重试。") from error
