# -*- coding: utf-8 -*-
"""运行独立于 HTTP 订阅存在；日志写入成功后事件才对 SSE 可见。"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
import logging
import time
from types import SimpleNamespace
import uuid

from ag_ui.core import RunAgentInput

from app.application.agents.ag_ui_adapter import AGUIRunAdapter
from app.application.agents.orchestrator import SubmitIntentInput
from app.infrastructure.ag_ui_journal import AGUIJournal, JournalLeaseLost, JournalWorkerUnavailable, PENDING_RUN_STATES
from app.infrastructure.buyer_admission import BuyerAdmissionError
from app.infrastructure.eventbus import observe_run_events
from app.infrastructure.tracing import inject_task_context, trace_worker_task

logger = logging.getLogger(__name__)


@dataclass
class Running:
    owner: str
    deadline: float
    valid: bool = True
    reason: str = ""
    task: asyncio.Task | None = None

    def is_valid(self):
        return self.valid and time.monotonic() < self.deadline


class AGUIRuntime:
    def __init__(self, journal: AGUIJournal, orchestrator, confirmations=None, *, lease_seconds=30, heartbeat_seconds=5,
                 durable=False, concurrency=2, poll_seconds=0.3, recovery_seconds=1, worker_presence=None,
                 buyer_admission=None):
        self.journal, self.orchestrator, self.confirmations = journal, orchestrator, confirmations
        self.lease_seconds, self.heartbeat_seconds = lease_seconds, heartbeat_seconds
        self.running: dict[str, Running] = {}
        self.durable = durable
        self.concurrency, self.poll_seconds = max(1, concurrency), poll_seconds
        self._dispatcher: asyncio.Task | None = None
        self._recovery: asyncio.Task | None = None
        self._recovery_seconds = recovery_seconds
        self.worker_presence = worker_presence
        self.buyer_admission = buyer_admission
        self._worker_id = uuid.uuid4().hex
        self._wake = asyncio.Event()

    async def startup(self, *, execute=True):
        await self.journal.initialize()
        if self._recovery is None:
            await self.journal.recover_expired()
            self._recovery = asyncio.create_task(self._recover(), name="commerce-run-recovery")
        if self.durable and execute and self._dispatcher is None:
            self._dispatcher = asyncio.create_task(self._dispatch(), name="commerce-run-dispatch")

    async def shutdown(self, *, drain_seconds=0):
        if self._dispatcher is not None:
            self._dispatcher.cancel()
            await asyncio.gather(self._dispatcher, return_exceptions=True)
            self._dispatcher = None
            if self.worker_presence is not None:
                try:
                    await self.worker_presence.remove(self._worker_id)
                except Exception as error:
                    logger.warning("Worker 心跳注销失败：%s", type(error).__name__)
        if self._recovery is not None:
            self._recovery.cancel()
            await asyncio.gather(self._recovery, return_exceptions=True)
            self._recovery = None
        if drain_seconds and self.running:
            await asyncio.wait([entry.task for entry in self.running.values() if entry.task], timeout=drain_seconds)
        active = list(self.running.items())
        for _, entry in active:
            entry.reason = "restart"
            entry.valid = False
            if entry.task:
                entry.task.cancel()
        await asyncio.gather(*(entry.task for _, entry in active if entry.task), return_exceptions=True)
        for run_id, entry in active:
            if not self.durable or not await self.journal.release_claim(run_id, entry.owner):
                await self.journal.end_owned(run_id, entry.owner)
            self.running.pop(run_id, None)

    async def start(self, body: RunAgentInput, intent: SubmitIntentInput, *, origin="web", bind_session=None):
        owner = uuid.uuid4().hex
        started = time.monotonic()
        trace = inject_task_context(session_id=body.thread_id, task_id=body.run_id) if self.durable else None
        allow_new = self.worker_presence is None or (await self.worker_status())["status"] == "available"
        limited = None
        if allow_new and self.buyer_admission is not None:
            try:
                await self.buyer_admission.check(intent.buyer_id, f"run:{body.run_id}")
            except BuyerAdmissionError as error:
                limited = error
                allow_new = False
        if allow_new and bind_session is not None:
            await bind_session(create=True)
        try:
            run, created = await self.journal.reserve(body.model_dump(mode="json", by_alias=True), intent.buyer_id, owner,
                self.lease_seconds, queued=self.durable, origin=origin, trace_context=trace, allow_new=allow_new)
        except JournalWorkerUnavailable as error:
            if limited is not None:
                raise limited from error
            raise
        if not allow_new and bind_session is not None:
            await bind_session(create=False)
        if self.durable:
            self._wake.set()
        elif created:
            entry = self._entry(body.run_id, owner, started)
            effective = RunAgentInput.model_validate(run["input"])
            scoped = replace(intent, shopping_session_id=run.get("topicId") or intent.shopping_session_id)
            entry.task = asyncio.create_task(self._produce(effective, scoped, entry), name=f"commerce-run:{body.run_id}")
        return run

    async def worker_status(self):
        if self.worker_presence is None:
            return {"status": "unavailable", "active": 0}
        try:
            workers = await self.worker_presence.count()
        except Exception as error:
            logger.warning("读取 Worker 心跳失败：%s", type(error).__name__)
            return {"status": "error", "active": None}
        return {"status": "available" if workers else "unavailable", "active": workers}

    async def _recover(self):
        while True:
            await asyncio.sleep(self._recovery_seconds)
            try:
                await self.journal.recover_expired()
            except Exception as error:
                logger.warning("运行租约回收暂不可用：%s", type(error).__name__)

    def _entry(self, run_id, owner, started):
        entry = Running(owner, started + self.lease_seconds)
        self.running[run_id] = entry
        return entry

    async def _dispatch(self):
        next_pulse = 0.0
        while True:
            self._wake.clear()
            try:
                while len(self.running) < self.concurrency:
                    owner = uuid.uuid4().hex
                    run = await self.journal.claim_next(owner, self.lease_seconds)
                    if run is None:
                        break
                    run_id = run["runId"]
                    entry = self._entry(run_id, owner, time.monotonic())
                    entry.task = asyncio.create_task(self._run_claimed(run, entry), name=f"commerce-run:{run_id}")
                if self.worker_presence is not None and time.monotonic() >= next_pulse:
                    next_pulse = time.monotonic() + self.worker_presence.interval
                    await self.worker_presence.pulse(self._worker_id)
            except Exception as error:
                logger.warning("运行领取暂不可用：%s", type(error).__name__)
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=self.poll_seconds)
            except TimeoutError:
                pass

    async def _run_claimed(self, run, entry):
        from app.presentation.ag_ui import parse_intent

        run_id = run["runId"]
        try:
            effective = RunAgentInput.model_validate(run["input"])
            intent = replace(parse_intent(effective), shopping_session_id=run.get("topicId") or run["threadId"])
            started = time.monotonic()
            if not await self.journal.activate(run_id, entry.owner, self.lease_seconds):
                return
            entry.deadline = started + self.lease_seconds
            dispatch = run["dispatch"]
            with trace_worker_task(SimpleNamespace(task_id=run_id, shopping_session_id=intent.shopping_session_id,
                                                   **dispatch.get("trace", {}))):
                await self._produce(effective, intent, entry, origin=dispatch.get("origin", "web"))
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("运行执行入口失败：%s", run_id)
            await self.journal.end_owned(run_id, entry.owner)
        finally:
            self.running.pop(run_id, None)
            self._wake.set()

    async def wait(self, run_id, buyer_id, timeout):
        try:
            async with asyncio.timeout(timeout):
                while True:
                    run = await self.journal.run(run_id, buyer_id)
                    if run["status"] not in PENDING_RUN_STATES:
                        return run
                    await asyncio.sleep(self.poll_seconds)
        except TimeoutError:
            return None

    async def cancel(self, run_id, buyer_id):
        run = await self.journal.request_stop(run_id, buyer_id)
        entry = self.running.get(run_id)
        if run["status"] == "running" and entry and entry.task:
            entry.reason = "stop"
            entry.valid = False
            entry.task.cancel()
            await asyncio.shield(asyncio.gather(entry.task, return_exceptions=True))
            await self.journal.end_owned(run_id, entry.owner, stopped=True)
            self.running.pop(run_id, None)
            run = await self.journal.run(run_id, buyer_id)
        return run

    async def _produce(self, body, intent, entry, *, origin="web"):
        queue = asyncio.Queue()
        adapter = AGUIRunAdapter(body, queue.put_nowait, authoritative_state=body.state,
                                 scope_id=intent.shopping_session_id)

        async def write_events():
            while True:
                event = await queue.get()
                if event is None:
                    return
                events = [event]
                ending = False
                while len(events) < 64 and not queue.empty():
                    following = queue.get_nowait()
                    if following is None:
                        ending = True
                        break
                    events.append(following)
                payloads = [value.model_dump(mode="json", by_alias=True, exclude_none=True) for value in events]
                if entry.reason == "restart":
                    for value in payloads:
                        if value["type"] == "RUN_ERROR":
                            value["code"] = "SERVER_RESTART"
                try:
                    if not await self.journal.append(body.run_id, entry.owner, payloads):
                        entry.valid = False
                        entry.reason = "stop"
                        if entry.task and not entry.task.done():
                            entry.task.cancel()
                        return
                except Exception:
                    entry.valid = False
                    entry.reason = "restart"
                    if entry.task:
                        entry.task.cancel()
                    raise
                if ending:
                    return

        async def heartbeat():
            while True:
                await asyncio.sleep(self.heartbeat_seconds)
                started = time.monotonic()
                try:
                    renewed = await asyncio.wait_for(self.journal.renew(body.run_id, entry.owner, self.lease_seconds),
                                                    max(0.001, entry.deadline - started))
                    if not renewed:
                        run = await self.journal.run(body.run_id, intent.buyer_id)
                        entry.reason = "stop" if run["stopRequested"] else "restart"
                        raise JournalLeaseLost("运行日志租约失效或收到跨实例停止请求")
                    entry.deadline = started + self.lease_seconds
                except Exception:
                    entry.valid = False
                    if entry.task:
                        entry.task.cancel()
                    return

        writer = asyncio.create_task(write_events())
        lease_task = asyncio.create_task(heartbeat())
        adapter.start()
        try:
            if self.confirmations is not None:
                saved = await self.confirmations.list(intent.buyer_id, intent.shopping_session_id)
                adapter.state["confirmations"] = saved["confirmations"]
                adapter.snapshot()
            with observe_run_events(adapter.on_trade_event):
                result = await self.orchestrator.handle_intent(intent, event_observer=adapter.on_agent_event,
                    use_semantic_cache=origin == "intent", persistence_guard=entry.is_valid,
                    **({"journal_records_messages": True} if self.journal.owns_message_history else {}))
            if not entry.is_valid():
                raise asyncio.CancelledError()
            if getattr(result,"error_code",None)=="SESSION_VERSION_CHANGED":
                args = (body.thread_id, intent.buyer_id)
                if intent.shopping_session_id != body.thread_id:
                    args += (intent.shopping_session_id,)
                adapter.state["resumeDestination"] = await self.journal.latest_destination(*args)
            if result.error or adapter.error:
                adapter.fail(result.error if getattr(result,"error_code",None) in {"SESSION_VERSION_CHANGED","CONTEXT_CAPACITY_EXCEEDED"} else adapter.error or "本轮服务暂时未能完成请求，请重试。", code=getattr(result,"error_code",None))
            else:
                adapter.finish(result.final_text)
        except asyncio.CancelledError:
            adapter.fail("本轮已明确停止" if entry.reason == "stop" else "服务重启或执行中断，已保存的内容仍可恢复。", cancelled=entry.reason == "stop")
        except Exception:
            logger.exception("AG-UI 运行失败：%s", body.run_id)
            adapter.fail("本轮服务暂时未能完成请求，请重试。")
        finally:
            lease_task.cancel()
            await asyncio.gather(lease_task, return_exceptions=True)
            queue.put_nowait(None)
            try:
                await writer
            except Exception:
                logger.exception("AG-UI 日志写入失败，等待持久租约过期后标记中断：%s", body.run_id)
            entry.valid = False
            self.running.pop(body.run_id, None)
