"""在发布验收提供的隔离 MySQL 与 Redis 上验证并发读取、分页和 Worker 恢复。"""
import asyncio
from contextlib import asynccontextmanager
import os
import re
import socket
from time import perf_counter
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
import uvicorn
from redis.asyncio import Redis
from sqlalchemy import event
from sqlalchemy.engine import make_url

from fastapi import FastAPI
from app.infrastructure.ag_ui_journal import AGUIJournal
from app.infrastructure.eventbus import TradeEventBus
from app.infrastructure.persistence.sql.mysql_transactions import lock_writes
from app.infrastructure.persistence.sql.repositories import SqlSessionStore, create_engine
from app.infrastructure.worker_presence import WorkerPresence
from app.presentation import server
from app.presentation.ag_ui import register_ag_ui_routes
from app.presentation.ag_ui_runtime import AGUIRuntime
from tests.test_ag_ui_journal import ControlledOrchestrator, body, frames, wait_status


@pytest.fixture
async def live(tmp_path):
    if os.getenv("CARTBRIDGE_VERIFY_STORAGE") != "1":
        pytest.skip("需要独立的 MySQL 与 Redis 验收环境")
    url = os.environ["CARTBRIDGE_MYSQL_URL"]
    parsed = make_url(url)
    if parsed.host not in {"localhost", "127.0.0.1", "::1"} or not re.fullmatch(
            r"cartbridge_(?:prod|p2)_[0-9a-f]+", parsed.database or ""):
        pytest.fail("本验收只接受专用的本机临时库")
    reader, writer = create_engine(url), create_engine(url)
    try:
        async with Redis.from_url(os.environ["REDIS_URL"], decode_responses=True) as redis:
            yield SimpleNamespace(reader=reader, writer=writer, redis=redis, root=tmp_path, url=url,
                journal=AGUIJournal(tmp_path / "unused.db", mysql_engine=reader), store=SqlSessionStore(reader))
    finally:
        await reader.dispose()
        await writer.dispose()


async def test_sse_and_history_do_not_wait_for_mysql_global_write_lock(live):
    scope = "history-" + uuid4().hex
    buyer = "b1"
    await live.store.assert_owner(scope, buyer, create=True)
    for i in range(24):
        run = f"{scope}-{i}"
        await live.journal.reserve(body(run=run, session=scope, query=f"message-{i:02}"), buyer, "fixture")
        await live.journal.append(run, "fixture", [
            {"type": "RUN_STARTED", "threadId": scope, "runId": run},
            {"type": "TEXT_MESSAGE_START", "messageId": f"assistant-{i}", "role": "assistant"},
            {"type": "TEXT_MESSAGE_CONTENT", "messageId": f"assistant-{i}", "delta": f"answer-{i:02}"},
            {"type": "TEXT_MESSAGE_END", "messageId": f"assistant-{i}"},
            {"type": "STATE_SNAPSHOT", "snapshot": {"products": [{"product_id": f"snapshot-{i}"}]}},
            {"type": "RUN_FINISHED", "threadId": scope, "runId": run},
        ])
    latest = f"{scope}-23"
    api = FastAPI()
    api.state.session_store = live.store
    register_ag_ui_routes(api, lambda: None, get_runtime=lambda: SimpleNamespace(journal=live.journal))
    write_queries = []

    @event.listens_for(live.reader.sync_engine, "before_cursor_execute")
    def record_locks(_connection, _cursor, statement, _parameters, _context, _many):
        if "FOR UPDATE" in statement.upper():
            write_queries.append(statement)

    url = f"/commerce/ag-ui/sessions/{scope}"
    stream_path = f"/commerce/ag-ui/runs/{latest}/events"
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api), base_url="http://test") as client:
        async with live.writer.begin() as connection:
            await lock_writes(connection, "session")
            began = perf_counter()
            async with asyncio.timeout(3):
                reply, *streams = await asyncio.gather(client.get(url, params={"buyer_id": buyer}), *(
                    client.get(stream_path, params={"buyer_id": buyer}, headers={"Last-Event-ID": f"{latest}:3"})
                    for _ in range(8)
                ))
            elapsed_ms = round((perf_counter() - began) * 1000, 1)
        assert not write_queries
        assert all(stream.status_code == 200 and [seq for seq, _ in frames(stream.text)] ==
                   [f"{latest}:4", f"{latest}:5", f"{latest}:6"] for stream in streams)
        assert reply.status_code == 200, reply.text
        newest = reply.json()
        assert len(newest["messages"]) == 40 and len(newest["productHistory"]) == 8
        assert len(newest["events"]) <= 80
        messages = await client.get(url + "/history", params={"buyer_id": buyer, "kind": "messages",
            "before": newest["messageCursor"]})
        older = messages.json()
        assert len(older["items"]) == 8 and older["nextCursor"] is None
        all_messages = older["items"] + newest["messages"]
        assert [m["content"] for m in all_messages[::2]] == [f"message-{i:02}" for i in range(24)]
        products = await client.get(url + "/history", params={"buyer_id": buyer, "kind": "products",
            "before": newest["productCursor"], "limit": 8})
        assert len(products.json()["items"]) == 8 and products.json()["nextCursor"]
        assert not ({r["runId"] for r in products.json()["items"]} &
                    {r["runId"] for r in newest["productHistory"]})
        assert (await client.get(url + "/history", params={"buyer_id": "another", "kind": "messages",
            "before": newest["messageCursor"]})).status_code == 403
        # 断连后用最后接收的序号重连，取到未收到的事件且保持唯一。
        assert all(frames(result.text)[-1][1]["type"] == "RUN_FINISHED" for result in streams)
        print(f"MySQL global write lock held: 8 SSE replays plus history in {elapsed_ms} ms; "
              "zero read-lock statements; 48 messages and 23 historical product batches paged.")


async def test_tcp_event_delivery_latency_and_resume_with_mysql(live):
    session, run = uuid4().hex, uuid4().hex
    await live.store.assert_owner(session, "b1", create=True)
    await live.journal.reserve(body(run=run, session=session), "b1", "fixture")
    await live.journal.append(run, "fixture", [{"type": "RUN_STARTED", "threadId": session, "runId": run}])
    api = FastAPI()
    api.state.session_store = live.store
    register_ag_ui_routes(api, lambda: None, get_runtime=lambda: SimpleNamespace(journal=live.journal))
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    port = listener.getsockname()[1]
    uv = uvicorn.Server(uvicorn.Config(api, lifespan="off", log_level="error"))
    serving = asyncio.create_task(uv.serve(sockets=[listener]))
    path = f"/commerce/ag-ui/runs/{run}/events?buyer_id=b1"
    readers = []
    try:
        async with asyncio.timeout(5):
            while not uv.started:
                await asyncio.sleep(.01)
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=5, trust_env=False) as client:
            opened = [asyncio.Event() for _ in range(8)]
            async def read_stream(index):
                async with client.stream("GET", path) as response:
                    assert response.status_code == 200
                    async for line in response.aiter_lines():
                        if line == f"id: {run}:1":
                            opened[index].set()
                            if index == 0:
                                return None
                        if line == f"id: {run}:2":
                            return perf_counter()
                raise AssertionError("SSE closed before the next durable event")

            readers = [asyncio.create_task(read_stream(i)) for i in range(8)]
            async with asyncio.timeout(5):
                await asyncio.gather(*(flag.wait() for flag in opened))
                assert await readers[0] is None
                await asyncio.sleep(.25)  # 等待其余连接进入空闲退避。
                started = perf_counter()
                await live.journal.append(run, "fixture", [
                    {"type": "STATE_SNAPSHOT", "snapshot": {"products": []}},
                    {"type": "RUN_FINISHED", "threadId": session, "runId": run},
                ])
                delays = [round((arrived - started) * 1000, 1) for arrived in await asyncio.gather(*readers[1:])]
                replay = await client.get(path, headers={"Last-Event-ID": f"{run}:1"})
                assert [event_id for event_id, _ in frames(replay.text)] == [f"{run}:2", f"{run}:3"]
                print(f"TCP SSE with 7 live MySQL subscribers: write-to-event delays ms {delays}; "
                      "eighth subscriber reconnected and received exactly the two missed events.")
    finally:
        for reader in readers:
            reader.cancel()
        await asyncio.gather(*readers, return_exceptions=True)
        uv.should_exit = True
        await asyncio.wait_for(serving, 5)
        listener.close()


async def test_worker_outage_blocks_admission_and_recovers_backlog(live, monkeypatch):
    presence = WorkerPresence(live.redis, live.url)
    core = AGUIRuntime(live.journal, ControlledOrchestrator(), durable=True,
                      poll_seconds=.05, recovery_seconds=.05, worker_presence=presence)
    def worker(orchestrator):
        journal = AGUIJournal(live.root / "unused.db", mysql_engine=live.writer)
        return AGUIRuntime(journal, orchestrator, durable=True, poll_seconds=.05, concurrency=1,
                           worker_presence=WorkerPresence(live.redis, live.url))

    first = worker(ControlledOrchestrator(block=True))
    replacement = worker(ControlledOrchestrator())
    container = SimpleNamespace(ag_ui_runtime=core, orchestrator=core.orchestrator, confirmations=None,
        session_store=live.store, task_queue=None, cache=SimpleNamespace(enabled=True, ping=live.redis.ping),
        bus=TradeEventBus(), backplane=None, db_engine=None, trade_db_engine=live.reader, mysql_engine=live.reader,
        settings=SimpleNamespace(run_executor="worker", worker_queue_alert_seconds=1))

    async def startup():
        await core.startup(execute=False)

    @asynccontextmanager
    async def serve():
        container.startup, container.shutdown = startup, core.shutdown
        async def build():
            return container
        monkeypatch.setattr(server, "build_container", build)
        api = server.build_app()
        async with api.router.lifespan_context(api), httpx.AsyncClient(transport=httpx.ASGITransport(api), base_url="http://test") as client:
            yield client

    async def ready(client):
        async with asyncio.timeout(5):
            while (await client.get("/health/ready")).status_code != 200:
                await asyncio.sleep(.05)

    try:
        async with serve() as client:
            assert (await client.get("/health/live")).status_code == 200
            assert (await client.get("/health/ready")).status_code == 503
            await first.startup()
            await ready(client)
            active = {"buyer_id": "b1", "request_id": uuid4().hex, "raw_query": "active"}
            accepted = await client.post("/commerce/intents/async", json=active)
            assert accepted.status_code == 200
            await asyncio.wait_for(first.orchestrator.entered.wait(), 3)
            pending = {**active, "request_id": uuid4().hex, "raw_query": "pending"}
            queued = await client.post("/commerce/intents/async", json=pending)
            assert queued.status_code == 200 and queued.json()["state"] == "queued"
            task_id = queued.json()["task_id"]
            await first.shutdown()
            await asyncio.sleep(1.05)
            assert (await client.get("/health/ready")).status_code == 503
            report = (await client.get("/health/dependencies")).json()
            assert report["mysql_database"] == report["redis"] == "ok"
            assert report["run_worker"] == {"status": "unavailable", "active": 0}
            assert report["run_queue"]["queued"] == 1
            assert report["run_queue"]["oldest_queued_seconds"] >= 1
            assert {alert["name"] for alert in report["alerts"]} == {"run_worker_unavailable", "run_queue_wait_seconds"}
            blocked = await client.post("/commerce/intents/async", json={**pending, "request_id": uuid4().hex})
            assert blocked.status_code == 503 and blocked.headers["Retry-After"] == "3"
            assert (await client.post("/commerce/intents/async", json=pending)).json()["task_id"] == task_id
            await replacement.startup()
            await ready(client)
            await wait_status(core.journal, task_id, "completed")
            assert replacement.orchestrator.calls == 1 and core.orchestrator.calls == 0
            clean = (await client.get("/health/dependencies")).json()
            assert clean["run_queue"]["oldest_queued_seconds"] is None and not clean["alerts"]
            await replacement.shutdown()
            orphan = WorkerPresence(live.redis, live.url)
            orphan.ttl = 1
            await orphan.pulse("synthetic-process-that-no-longer-renews")
            assert (await client.get("/health/ready")).status_code == 200
            await asyncio.sleep(1.05)
            assert (await client.get("/health/ready")).status_code == 503
            print("Worker stopped: HTTP 503, aged backlog alert, new writes rejected. Replacement claimed existing run once, "
                  "readiness and queue recovered. An unrenewed heartbeat expired without deregistration.")
    finally:
        await first.shutdown()
        await replacement.shutdown()
