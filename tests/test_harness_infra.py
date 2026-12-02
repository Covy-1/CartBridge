# -*- coding: utf-8 -*-
"""P3 基础设施单测：熔断跨实例共享 + 队列双流优先级。

用内存替身验证路由契约；真实 Redis 的原子性、重投与租约
由 test_queue_reliability.py 启动隔离 Redis 进程验证。
"""
import asyncio
import json
import os
from uuid import uuid4

import pytest

from app.domain.queue.ports.task_queue import IntentTask
from app.infrastructure.queue.redis_stream_queue import (
    _LARGE_STREAM,
    _STREAM,
    RedisStreamTaskQueue,
)
from app.infrastructure.cache.redis_cache import RedisCache
from app.infrastructure.resilience import CircuitBreakerRegistry
from app.infrastructure.shared_breaker import SharedCircuitBreakerRegistry
from tests.test_phase4_queue import FakeStreamClient


async def assert_leases(a, b, tool):
    pending = await a.acquire(tool, lease_seconds=5, now=0)
    first = await b.acquire(tool, lease_seconds=5, now=0)
    assert await b.resolve(tool, first, "failure", now=0)
    assert not await a.resolve(tool, pending, "success", now=1)
    assert await a.inspect_status(tool, now=9) == "open"
    assert await b.acquire(tool, lease_seconds=5, now=9) is None
    leases = await asyncio.gather(*(registry.acquire(tool, lease_seconds=5, now=10)
                                    for registry in [a, b] * 12))
    assert sum(permit is not None for permit in leases) == 1
    expired = next(permit for permit in leases if permit is not None)
    assert await a.inspect_status(tool, now=10) == "half_open"
    replacement = await b.acquire(tool, lease_seconds=5, now=16)
    assert replacement is not None
    assert not await a.resolve(tool, expired, "success", now=16)
    assert await b.resolve(tool, replacement, "abandon", now=17)
    probe = await a.acquire(tool, lease_seconds=5, now=17)
    assert probe is not None
    assert await a.resolve(tool, probe, "failure", now=18)
    assert await b.acquire(tool, lease_seconds=5, now=27) is None
    probe = await b.acquire(tool, lease_seconds=5, now=28)
    assert probe is not None
    assert await b.resolve(tool, probe, "success", now=29)
    assert await a.inspect_status(tool, now=29) == "closed"
    print(json.dumps({"contenders": len(leases), "granted": 1, "stale_results_ignored": 2,
                      "expired_reacquired": True, "abandon_released": True, "reopened": True, "closed": True}))


async def test_local_half_open_permit_fences_old_results():
    registry = CircuitBreakerRegistry(failure_threshold=1, reset_seconds=10)
    await assert_leases(registry, registry, "test")


async def test_redis_half_open_permit_across_clients():
    url = os.environ.get("CARTBRIDGE_P1_REDIS_URL")
    if not url:
        pytest.skip("需要显式指定测试 Redis")
    cache_a, cache_b = RedisCache(url), RedisCache(url)
    a = SharedCircuitBreakerRegistry(cache_a, failure_threshold=1, reset_seconds=10)
    b = SharedCircuitBreakerRegistry(cache_b, failure_threshold=1, reset_seconds=10)
    tool = f"p1-{uuid4().hex}"
    try:
        assert await cache_a.ping() and await cache_b.ping()
        await assert_leases(a, b, tool)
    finally:
        await cache_a.client.delete(a._key(tool))
        await cache_a.close()
        await cache_b.close()


async def test_redis_failure_falls_back_to_local():
    class BrokenClient:
        def pipeline(self, **kwargs):
            raise RuntimeError("redis down")

    class BrokenCache:
        enabled = True
        client = BrokenClient()

    registry = SharedCircuitBreakerRegistry(BrokenCache(), failure_threshold=1)
    permit = await registry.acquire("tool", lease_seconds=5)
    assert permit is not None and not permit.shared
    assert await registry.resolve("tool", permit, "failure")
    assert await registry.inspect_status("tool") == "open"


class FakeRedisClient(FakeStreamClient):
    """记录 xadd 目标流，够用来验证路由。"""

    def __init__(self) -> None:
        super().__init__()
        self.added: list[tuple[str, dict]] = []
        self.groups: list[tuple[str, str]] = []
        self.acked: list[tuple[str, str]] = []

    async def xgroup_create(self, stream, group, id="0", mkstream=True):
        self.groups.append((stream, group))

    async def xadd(self, stream, fields):
        self.added.append((stream, fields))

    async def xack(self, stream, group, message_id):
        self.acked.append((stream, message_id))

    async def xinfo_groups(self, stream):
        return [{"name": "cartbridge-workers", "lag": 2}]


def _task(priority: int) -> IntentTask:
    return IntentTask(
        task_id="t1",
        shopping_session_id="s1",
        buyer_id="b1",
        locale="zh-CN",
        currency="CNY",
        raw_query="找个登机箱",
        priority=priority,
    )


class TestQueuePriorityRouting:
    async def test_normal_task_goes_to_normal_stream(self):
        client = FakeRedisClient()
        queue = RedisStreamTaskQueue(client)
        await queue.enqueue(_task(priority=0))
        assert client.added[0][0] == _STREAM

    async def test_large_task_goes_to_large_stream(self):
        client = FakeRedisClient()
        queue = RedisStreamTaskQueue(client)
        await queue.enqueue(_task(priority=1))
        assert client.added[0][0] == _LARGE_STREAM

    async def test_priority_survives_serialization(self):
        payload = _task(priority=1).to_dict()
        restored = IntentTask.from_dict(json.loads(json.dumps(payload)))
        assert restored.priority == 1

    async def test_priority_defaults_to_zero_for_legacy_payload(self):
        """老消息没有 priority 字段，反序列化不能炸。"""
        legacy = {
            "task_id": "t1",
            "shopping_session_id": "s1",
            "buyer_id": "b1",
            "locale": "zh-CN",
            "currency": "CNY",
            "raw_query": "q",
            "enqueued_at": "",
        }
        assert IntentTask.from_dict(legacy).priority == 0

    async def test_ensure_group_creates_both_streams(self):
        client = FakeRedisClient()
        await RedisStreamTaskQueue(client).ensure_group()
        assert {stream for stream, _ in client.groups} == {_STREAM, _LARGE_STREAM}

    async def test_depth_sums_both_streams(self):
        client = FakeRedisClient()
        assert await RedisStreamTaskQueue(client).depth() == 4  # 两条流各 lag=2

    async def test_handle_one_acks_originating_stream(self):
        """ack 必须回到消息所属的流，否则大请求流的消息永远不被确认。"""
        client = FakeRedisClient()
        queue = RedisStreamTaskQueue(client)
        handled: list[IntentTask] = []

        async def handler(task: IntentTask) -> None:
            handled.append(task)

        payload = json.dumps(_task(priority=1).to_dict(), ensure_ascii=False)
        await queue._handle_one(  # noqa: SLF001
            _LARGE_STREAM, "1-0", {"payload": payload}, handler, max_deliveries=3,
        )

        assert len(handled) == 1
        assert client.acked == [(_LARGE_STREAM, "1-0")]
