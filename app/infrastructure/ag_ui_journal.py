# -*- coding: utf-8 -*-
"""AG-UI 持久事件日志：事务内追加序号、更新投影并绑定买家归属。"""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import hashlib
import json
from pathlib import Path
import time
from typing import Any
from uuid import uuid4

import aiosqlite
from sqlalchemy.ext.asyncio import AsyncEngine

from app.infrastructure.persistence.sql.mysql_transactions import lock_writes


class JournalConflict(ValueError):
    pass


class JournalForbidden(PermissionError):
    pass


class JournalNotFound(LookupError):
    pass


class JournalLeaseLost(RuntimeError):
    pass


class JournalWorkerUnavailable(RuntimeError):
    pass


PENDING_RUN_STATES = frozenset({"queued", "claimed", "running"})


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


class AGUIJournal:
    def __init__(self, path: str | Path, *, mysql_engine: AsyncEngine | None = None):
        self.path = Path(path)
        self._mysql_engine = mysql_engine
        self._initialized = False
        self._init_lock = asyncio.Lock()

    @property
    def owns_message_history(self):
        return self._mysql_engine is not None

    async def initialize(self):
        if self._mysql_engine is not None:
            return  # MySQL 由 Alembic 显式迁移。
        async with self._init_lock:
            if self._initialized:
                return
            self.path.parent.mkdir(parents=True, exist_ok=True)
            # 初始化短等待；总体期限避免 busy_timeout × 重试次数形成长时间挂起。
            deadline = time.monotonic() + 8.0
            for attempt in range(20):
                try:
                    # 每次失败都关闭连接，不能带着上一轮未完成游标/事务重试。
                    async with aiosqlite.connect(self.path, timeout=0.5) as db:
                        async with db.execute("PRAGMA busy_timeout=500") as cursor:
                            await cursor.fetchall()
                        # PRAGMA 会返回结果行；显式耗尽并关闭，避免游标持锁阻碍后续 DDL。
                        async with db.execute("PRAGMA journal_mode=WAL") as cursor:
                            await cursor.fetchall()
                        await db.executescript("""
                BEGIN IMMEDIATE;
                CREATE TABLE IF NOT EXISTS agui_sessions (
                  session_id TEXT PRIMARY KEY, buyer_id TEXT NOT NULL, title TEXT NOT NULL,
                  messages_json TEXT NOT NULL, state_json TEXT NOT NULL, last_run_id TEXT NOT NULL,
                  updated_at REAL NOT NULL);
                CREATE INDEX IF NOT EXISTS agui_buyer_sessions ON agui_sessions(buyer_id,updated_at);
                CREATE TABLE IF NOT EXISTS agui_runs (
                  run_id TEXT PRIMARY KEY, session_id TEXT NOT NULL, buyer_id TEXT NOT NULL,
                  fingerprint TEXT NOT NULL, input_json TEXT NOT NULL, projection_json TEXT NOT NULL,
                  status TEXT NOT NULL, owner TEXT NOT NULL, lease_until REAL NOT NULL,
                  last_seq INTEGER NOT NULL DEFAULT 0, stop_requested INTEGER NOT NULL DEFAULT 0,
                  created_at REAL NOT NULL, updated_at REAL NOT NULL);
                CREATE INDEX IF NOT EXISTS agui_run_session ON agui_runs(session_id,status);
                CREATE INDEX IF NOT EXISTS agui_run_queue ON agui_runs(status,lease_until,created_at);
                CREATE TABLE IF NOT EXISTS agui_events (
                  run_id TEXT NOT NULL, seq INTEGER NOT NULL, event_json TEXT NOT NULL,
                  PRIMARY KEY(run_id,seq));
                COMMIT;
                        """)
                    self._initialized = True
                    return
                except aiosqlite.OperationalError as err:
                    if (not any(marker in str(err).lower() for marker in ("locked", "busy"))
                            or attempt == 19 or time.monotonic() >= deadline):
                        raise
                    await asyncio.sleep(min(0.05, max(0, deadline - time.monotonic())))

    @asynccontextmanager
    async def _db(self, write=False):
        await self.initialize()
        if self._mysql_engine is not None:
            async with self._mysql_engine.begin() as db:
                if write:
                    await lock_writes(db, "session")
                yield db
            return
        async with aiosqlite.connect(self.path, timeout=10) as db:
            db.row_factory = aiosqlite.Row
            if write:
                await db.execute("BEGIN IMMEDIATE")
            try:
                yield db
                if write:
                    await db.commit()
            except BaseException:
                if write:
                    await db.rollback()
                raise

    async def _execute(self, db, sql, params=()):
        if self._mysql_engine is not None:
            return await db.exec_driver_sql(sql.replace("?", "%s"), params)
        return await db.execute(sql, params)

    async def _all(self, db, sql, params=()):
        if self._mysql_engine is not None:
            result = await self._execute(db, sql, params)
            return result.mappings().all()
        async with db.execute(sql, params) as cursor:
            return await cursor.fetchall()

    async def _one(self, db, sql, params=()):
        rows = await self._all(db, sql, params)
        return rows[0] if rows else None

    async def _messages(self, db, topic_id, buyer_id, limit=None):
        sql = """SELECT message_id,`role`,content FROM conversation_messages
                 WHERE session_id=? AND buyer_id=? AND message_key IS NOT NULL"""
        params = (topic_id, buyer_id)
        if limit is not None:
            rows = list(reversed(await self._all(db, sql + " ORDER BY turn_index DESC,id DESC LIMIT ?", (*params, limit))))
        else:
            rows = await self._all(db, sql + " ORDER BY turn_index,id", params)
        return [{"id": item["message_id"], "role": "user" if item["role"] == "buyer" else "assistant",
                 "content": item["content"]} for item in rows]

    async def _write_messages(self, db, topic_id, buyer_id, messages):
        if not messages:
            return
        previous = await self._one(db, "SELECT COALESCE(MAX(turn_index),0) AS last_index FROM conversation_messages WHERE session_id=?", (topic_id,))
        for index, message in enumerate(messages, start=previous["last_index"] + 1):
            identifier = message["id"]
            await self._execute(db, """INSERT INTO conversation_messages
                (session_id,buyer_id,turn_index,`role`,content,model,latency_ms,message_id,message_key)
                VALUES (?,?,?,?,?,'',0,?,?) AS incoming ON DUPLICATE KEY UPDATE content=incoming.content
            """, (topic_id, buyer_id, index, "buyer" if message["role"] == "user" else "agent",
                  message["content"], identifier, hashlib.sha256(identifier.encode()).hexdigest()))

    @staticmethod
    def _owned(row, buyer_id, session_id=None):
        if row is None:
            raise JournalNotFound("运行或会话不存在")
        if row["buyer_id"] != buyer_id or (session_id is not None and row["session_id"] != session_id):
            raise JournalForbidden("无权访问该买家的会话或运行")
        return row

    @staticmethod
    def _run(row, *, internal=False):
        projection = json.loads(row["projection_json"])
        request = json.loads(row["input_json"])
        dispatch = request.pop("dispatch", {})
        result = {"runId": row["run_id"], "threadId": row["session_id"], "status": row["status"],
                "cursor": row["last_seq"], "stopRequested": bool(row["stop_requested"]),
                "input": request, "messages": projection["messages"],
                "state": projection["state"], "updatedAt": int(row["updated_at"] * 1000)}
        if "topic_id" in row.keys():
            result["topicId"] = row["topic_id"]
        if projection.get("error"):
            result["error"] = projection["error"]
        if internal:
            result["dispatch"] = dispatch
        return result

    async def _projection(self, db, session_id, topic_id=None, *, history_only=False):
        if self._mysql_engine is None:
            if topic_id is not None and topic_id != session_id:
                raise JournalNotFound("当前存储未启用多主题")
            return await self._one(db, "SELECT * FROM agui_sessions WHERE session_id=?", (session_id,))
        details = "" if history_only else ",t.title,t.messages_json,t.state_json,t.updated_at"
        return await self._one(db, f"""
            SELECT s.session_id,s.buyer_id,t.topic_id,t.last_run_id{details}
            FROM conversation_topics t JOIN conversation_sessions s ON t.session_id=s.session_id
            WHERE s.session_id=? AND t.topic_id=?
        """, (session_id, topic_id or session_id))

    async def topics(self, session_id, buyer_id):
        if self._mysql_engine is None:
            raise JournalNotFound("当前存储未启用多主题")
        async with self._db() as db:
            self._owned(await self._projection(db, session_id), buyer_id)
            rows = await self._all(db, """
                SELECT topic_id,title,last_run_id,updated_at FROM conversation_topics
                WHERE session_id=? ORDER BY updated_at DESC,topic_id
            """, (session_id,))
            return [{"id": row["topic_id"], "title": row["title"] or "默认主题",
                     "runId": row["last_run_id"], "updatedAt": int(row["updated_at"] * 1000)} for row in rows]

    async def create_topic(self, session_id, buyer_id, title):
        if self._mysql_engine is None:
            raise JournalNotFound("当前存储未启用多主题")
        topic_id, now = uuid4().hex, time.time()
        async with self._db(True) as db:
            self._owned(await self._projection(db, session_id), buyer_id)
            await self._execute(db, """
                INSERT INTO conversation_topics(topic_id,session_id,title,messages_json,state_json,updated_at,revision,fence)
                VALUES(?,?,?,'[]','{}',?,0,0)
            """, (topic_id, session_id, title, now))
        return {"id": topic_id, "title": title, "runId": None, "updatedAt": int(now * 1000)}

    async def latest_destination(self,session_id,buyer_id,topic_id=None):
        """仅从本会话已保存的商品报价恢复目的地，不迁移旧 Agent/Skill 正文。"""
        async with self._db() as db:
            session=await self._projection(db,session_id,topic_id)
            self._owned(session,buyer_id)
            topic_filter = " AND topic_id=?" if self._mysql_engine is not None else ""
            params = (session_id, buyer_id, topic_id or session_id) if topic_filter else (session_id, buyer_id)
            rows = await self._all(db, f"SELECT projection_json FROM agui_runs WHERE session_id=? AND buyer_id=?{topic_filter} ORDER BY created_at DESC LIMIT 30", params)
            for row in rows:
                products=json.loads(row["projection_json"]).get("state",{}).get("products",[])
                destinations={(p.get("landed_price") or {}).get("ship_to") for p in products}
                destinations.discard(None)
                if len(destinations)==1:
                    country=destinations.pop()
                    if isinstance(country,str) and len(country)==2 and country.isascii() and country.isalpha():return country.upper()
        return None

    async def reserve(self, body: dict, buyer_id: str, owner: str, lease_seconds=30, *,
                      queued=False, origin="web", trace_context=None, allow_new=True) -> tuple[dict, bool]:
        now, run_id, session_id = time.time(), body["runId"], body["threadId"]
        user = body["messages"][-1]
        props = body.get("forwardedProps") or {}
        topic_id = props.get("topicId", session_id)
        if not isinstance(topic_id, str) or not topic_id or topic_id.strip() != topic_id or len(topic_id) > 256:
            raise JournalConflict("topicId 格式无效")
        identity = {"threadId": session_id, "buyerId": buyer_id, "message": user,
                    "locale": props.get("locale", "zh-CN"), "currency": props.get("currency", "CNY")}
        # 未选择时保持旧运行指纹；有明确选择时版本/hash均属于本次请求身份。
        if "selectedSkill" in props:
            identity["selectedSkill"] = props["selectedSkill"]
        if topic_id != session_id:
            identity["topicId"] = topic_id
        if body.get("resume"):
            identity["resume"] = body["resume"]
        if origin != "web":
            identity["origin"] = origin
        fingerprint = hashlib.sha256(json.dumps(identity, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
        async with self._db(allow_new) as db:
            previous = await self._one(db, "SELECT * FROM agui_runs WHERE run_id=?", (run_id,))
            if previous:
                self._owned(previous, buyer_id, session_id)
                if previous["fingerprint"] != fingerprint:
                    raise JournalConflict("相同 runId 已用于不同请求")
                return self._run(previous), False
            if not allow_new:
                raise JournalWorkerUnavailable("执行 Worker 暂不可用，请稍后重试")
            session = await self._projection(db, session_id, topic_id)
            if session or self._mysql_engine is not None:
                self._owned(session, buyer_id)
            if self._mysql_engine is not None:
                running = await self._one(db, "SELECT run_id FROM agui_runs WHERE session_id=? AND topic_id=? AND status IN ('queued','claimed','running')", (session_id, topic_id))
            else:
                running = await self._one(db, "SELECT run_id FROM agui_runs WHERE session_id=? AND status IN ('queued','claimed','running')", (session_id,))
            if running:
                raise JournalConflict("该会话仍有执行中的运行，请先恢复或明确停止它")
            previous_state=json.loads(session["state_json"]) if session else {}
            if body.get("resume"):
                pending={p['id'] for p in previous_state.get('toolApprovals',[])}
                requested=[p['interruptId'] for p in body['resume']]
                if not requested or len(set(requested))!=len(requested) or not set(requested)<=pending:
                    raise JournalConflict("确认已处理或与当前待执行操作不一致，请刷新会话")
            trusted_state={k:previous_state[k] for k in ('products','searchCompleted','skillUsages') if k in previous_state} if body.get('resume') else {}
            if self._mysql_engine is not None:
                identifier = user["id"]
                if not isinstance(identifier, str) or not identifier.strip() or len(identifier) > 1024 or any(
                        part in identifier for part in (":final:", ":text:")):
                    raise JournalConflict("用户消息 ID 无效或使用了服务端保留格式")
                if await self._one(db, "SELECT 1 FROM conversation_messages WHERE session_id=? AND message_key=?",
                                   (topic_id, hashlib.sha256(identifier.encode()).hexdigest())):
                    raise JournalConflict("相同消息 ID 已用于该主题的其他运行")
                messages = await self._messages(db, topic_id, buyer_id, 99)
            else:
                messages = json.loads(session["messages_json"]) if session else []
            # 客户端历史/state 不是事实来源；只接受本轮 user，旧历史由日志恢复。
            messages = [*messages[-99:], {"id": user["id"], "role": "user", "content": user["content"]}]
            body = {**body, "messages": messages, "state": trusted_state,
                    "dispatch": {"origin": origin, "trace": trace_context or {}}}
            projection = {"messages": messages, "state": {}, "openMessages": [], "openTools": []}
            params = (run_id, session_id, buyer_id, fingerprint, _json(body), _json(projection),
                      "queued" if queued else "running", "" if queued else owner,
                      0 if queued else now + lease_seconds, now, now)
            if self._mysql_engine is not None:
                await self._execute(db, "INSERT INTO agui_runs(run_id,session_id,buyer_id,fingerprint,input_json,projection_json,status,owner,lease_until,created_at,updated_at,topic_id) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                    (*params, topic_id))
                initial_title = str(user["content"])[:48]
                await self._write_messages(db, topic_id, buyer_id, [messages[-1]])
                await self._execute(db, "UPDATE conversation_topics SET title=COALESCE(NULLIF(title,''),?),state_json='{}',last_run_id=?,updated_at=? WHERE topic_id=?",
                    (initial_title, run_id, now, topic_id))
                await self._execute(db, "UPDATE conversation_sessions SET title=COALESCE(NULLIF(title,''),?),active_topic_id=?,last_active_at=UTC_TIMESTAMP() WHERE session_id=?",
                    (initial_title, topic_id, session_id))
            else:
                await self._execute(db, "INSERT INTO agui_runs(run_id,session_id,buyer_id,fingerprint,input_json,projection_json,status,owner,lease_until,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                    params)
            if self._mysql_engine is None and session:
                await self._execute(db, "UPDATE agui_sessions SET messages_json=?,state_json=?,last_run_id=?,updated_at=? WHERE session_id=?",
                    (_json(messages), "{}", run_id, now, session_id))
            elif self._mysql_engine is None:
                await self._execute(db, "INSERT INTO agui_sessions VALUES(?,?,?,?,?,?,?)",
                    (session_id, buyer_id, str(user["content"])[:48], _json(messages), "{}", run_id, now))
            return self._run(await self._one(db, "SELECT * FROM agui_runs WHERE run_id=?", (run_id,))), True

    async def claim_next(self, owner, lease_seconds):
        async with self._db() as db:
            pending = await self._one(db, "SELECT 1 FROM agui_runs WHERE status='queued' AND lease_until=0 LIMIT 1")
            if not pending:
                return None
        async with self._db(True) as db:
            now = time.time()
            order = "journal_sequence" if self._mysql_engine is not None else "created_at,rowid"
            row = await self._one(db, f"SELECT * FROM agui_runs WHERE status='queued' AND lease_until=0 ORDER BY {order} LIMIT 1")
            if row is None:
                return None
            await self._execute(db, "UPDATE agui_runs SET status='claimed',owner=?,lease_until=?,updated_at=? WHERE run_id=?",
                                (owner, now + lease_seconds, now, row["run_id"]))
            return self._run(row, internal=True)

    async def activate(self, run_id, owner, lease_seconds):
        async with self._db(True) as db:
            now = time.time()
            cursor = await self._execute(db, """UPDATE agui_runs SET status='running',lease_until=?,updated_at=?
                WHERE run_id=? AND owner=? AND status='claimed' AND lease_until>? AND stop_requested=0""",
                (now + lease_seconds, now, run_id, owner, now))
            return cursor.rowcount == 1

    async def release_claim(self, run_id, owner):
        async with self._db(True) as db:
            cursor = await self._execute(db, """UPDATE agui_runs SET status='queued',owner='',lease_until=0,updated_at=?
                WHERE run_id=? AND owner=? AND status='claimed' AND stop_requested=0""", (time.time(), run_id, owner))
            return cursor.rowcount == 1

    async def queue_summary(self):
        async with self._db() as db:
            rows = await self._all(db, """SELECT status,COUNT(*) AS total,MIN(created_at) AS oldest
                FROM agui_runs WHERE status IN ('queued','claimed','running') GROUP BY status""")
        counts = dict.fromkeys(sorted(PENDING_RUN_STATES), 0)
        oldest = None
        for row in rows:
            counts[row["status"]] = row["total"]
            if row["status"] == "queued":
                oldest = max(0, time.time() - row["oldest"])
        return {**counts, "oldest_queued_seconds": oldest}

    @staticmethod
    def _project(projection, event):
        kind = event["type"]
        if kind == "MESSAGES_SNAPSHOT":
            projection["messages"] = [m for m in event["messages"] if m.get("role") in {"user", "assistant"}]
        elif kind == "STATE_SNAPSHOT":
            projection["state"] = event["snapshot"]
        elif kind == "TEXT_MESSAGE_START":
            message_id = event["messageId"]
            if not any(m["id"] == message_id for m in projection["messages"]):
                projection["messages"].append({"id": message_id, "role": "assistant", "content": ""})
            if message_id not in projection["openMessages"]:
                projection["openMessages"].append(message_id)
        elif kind == "TEXT_MESSAGE_CONTENT":
            message = next((m for m in projection["messages"] if m["id"] == event["messageId"]), None)
            if message is None:
                raise JournalConflict("消息增量必须在对应 START 之后")
            message["content"] += event["delta"]
        elif kind == "TEXT_MESSAGE_END":
            projection["openMessages"] = [i for i in projection["openMessages"] if i != event["messageId"]]
        elif kind == "TOOL_CALL_START":
            projection["openTools"].append(event["toolCallId"])
        elif kind == "TOOL_CALL_END":
            projection["openTools"] = [i for i in projection["openTools"] if i != event["toolCallId"]]

    async def _append(self, db, row, events):
        projection, seq, status = json.loads(row["projection_json"]), row["last_seq"], row["status"]
        for event in events:
            self._project(projection, event)
            seq += 1
            await self._execute(db, "INSERT INTO agui_events VALUES(?,?,?)", (row["run_id"], seq, _json(event)))
            if event["type"] == "RUN_FINISHED":
                status = "completed"
            elif event["type"] == "RUN_ERROR":
                status = "stopped" if event.get("code") == "CANCELLED" else "interrupted" if event.get("code") == "SERVER_RESTART" else "error"
                projection["error"] = event.get("message", "本轮未完成")
        now = time.time()
        await self._execute(db, "UPDATE agui_runs SET projection_json=?,last_seq=?,status=?,updated_at=? WHERE run_id=?",
                         (_json(projection), seq, status, now, row["run_id"]))
        if self._mysql_engine is not None:
            if status != "running":
                input_ids = {message["id"] for message in json.loads(row["input_json"])["messages"]}
                await self._write_messages(db, row["topic_id"], row["buyer_id"], [message for message in projection["messages"]
                    if message["role"] == "assistant" and message["id"] not in input_ids])
            await self._execute(db, "UPDATE conversation_topics SET state_json=?,updated_at=? WHERE topic_id=? AND last_run_id=?",
                                (_json(projection["state"]), now, row["topic_id"], row["run_id"]))
        else:
            await self._execute(db, "UPDATE agui_sessions SET messages_json=?,state_json=?,updated_at=? WHERE session_id=? AND last_run_id=?",
                                (_json(projection["messages"][-100:]), _json(projection["state"]), now, row["session_id"], row["run_id"]))

    async def append(self, run_id, owner, events):
        async with self._db(True) as db:
            row = await self._one(db, "SELECT * FROM agui_runs WHERE run_id=?", (run_id,))
            if not row or row["owner"] != owner or row["status"] != "running" or row["lease_until"] <= time.time():
                raise JournalLeaseLost("运行日志执行租约已失效")
            if row["stop_requested"]:
                await self._terminate(db, row, stopped=True)
                return False
            await self._append(db, row, events)
            return True

    async def renew(self, run_id, owner, lease_seconds):
        async with self._db(True) as db:
            cursor = await self._execute(db, "UPDATE agui_runs SET lease_until=? WHERE run_id=? AND owner=? AND status='running' AND stop_requested=0 AND lease_until>?",
                (time.time() + lease_seconds, run_id, owner, time.time()))
            return cursor.rowcount == 1

    async def _recover(self, db, now):
        # 已领取但尚未开始的运行可安全重投。进入 running 后只收口，避免重放业务动作。
        await self._execute(db, """UPDATE agui_runs SET status='queued',owner='',lease_until=0,updated_at=?
            WHERE status='claimed' AND lease_until<=? AND stop_requested=0""", (now, now))
        expired = await self._all(db, "SELECT * FROM agui_runs WHERE status='running' AND lease_until<=?", (now,))
        for row in expired:
            await self._terminate(db, row, stopped=bool(row["stop_requested"]))

    async def _terminate(self, db, row, *, stopped=False):
        projection = json.loads(row["projection_json"])
        events = [{"type": "TEXT_MESSAGE_END", "messageId": i} for i in projection["openMessages"]]
        if row["last_seq"] == 0:
            events.insert(0, {"type": "RUN_STARTED", "threadId": row["session_id"], "runId": row["run_id"]})
        events += [{"type": "TOOL_CALL_END", "toolCallId": i} for i in projection["openTools"]]
        events += [{"type": "STATE_SNAPSHOT", "snapshot": {**projection["state"], "status": "cancelled" if stopped else "error"}},
                   {"type": "RUN_ERROR", "message": "本轮已明确停止" if stopped else "执行已中断，已保存的内容仍可查看。", "code": "CANCELLED" if stopped else "SERVER_RESTART"}]
        await self._append(db, row, events)

    async def recover_expired(self):
        async with self._db() as db:
            expired = await self._one(db, """SELECT 1 FROM agui_runs
                WHERE status IN ('claimed','running') AND lease_until<=? LIMIT 1""", (time.time(),))
        if not expired:
            return
        async with self._db(True) as db:
            await self._recover(db, time.time())

    async def run(self, run_id, buyer_id, session_id=None):
        async with self._db() as db:
            return self._run(self._owned(await self._one(db, "SELECT * FROM agui_runs WHERE run_id=?", (run_id,)), buyer_id, session_id))

    async def _event_position(self, db, run_id, buyer_id, after):
        row = self._owned(await self._one(db, """SELECT session_id,buyer_id,status,last_seq
            FROM agui_runs WHERE run_id=?""", (run_id,)), buyer_id)
        if after < 0 or after > row["last_seq"]:
            raise JournalConflict("事件游标超出该运行范围")
        return row

    async def event_session(self, run_id, buyer_id, after):
        async with self._db() as db:
            row = await self._event_position(db, run_id, buyer_id, after)
            return row["session_id"]

    async def events(self, run_id, buyer_id, after=0, limit=200):
        async with self._db() as db:
            row = await self._event_position(db, run_id, buyer_id, after)
            rows = await self._all(db, """SELECT seq,event_json FROM agui_events
                WHERE run_id=? AND seq>? AND seq<=? ORDER BY seq LIMIT ?""",
                (run_id, after, row["last_seq"], limit)) if after < row["last_seq"] else []
            events = [{"seq": item["seq"], "event": json.loads(item["event_json"])} for item in rows]
            return events, row["status"], row["last_seq"]

    async def request_stop(self, run_id, buyer_id):
        async with self._db(True) as db:
            row = self._owned(await self._one(db, "SELECT * FROM agui_runs WHERE run_id=?", (run_id,)), buyer_id)
            if row["status"] in PENDING_RUN_STATES:
                await self._execute(db, "UPDATE agui_runs SET stop_requested=1 WHERE run_id=?", (run_id,))
                if row["status"] != "running":
                    await self._terminate(db, row, stopped=True)
        return await self.run(run_id, buyer_id)

    async def end_owned(self, run_id, owner, *, stopped=False):
        """生产协程在首次调度前就被取消时也要收口；终态不覆盖，其他 owner 不可写。"""
        async with self._db(True) as db:
            row = await self._one(db, "SELECT * FROM agui_runs WHERE run_id=?", (run_id,))
            if not row or row["owner"] != owner or row["status"] not in {"claimed", "running"}:
                return
            await self._terminate(db, row, stopped=stopped or bool(row["stop_requested"]))

    async def sessions(self, buyer_id):
        async with self._db() as db:
            # 这里只返回轻量目录，不能静默隐藏第 101 个及更早的会话。
            if self._mysql_engine is not None:
                query = """
                    SELECT s.session_id,s.title,t.updated_at,t.last_run_id,t.topic_id FROM conversation_sessions s
                    JOIN conversation_topics t ON t.session_id=s.session_id
                        AND t.topic_id=COALESCE(s.active_topic_id,s.session_id)
                    WHERE s.buyer_id=? AND t.last_run_id IS NOT NULL ORDER BY t.updated_at DESC
                """
            else:
                query = "SELECT session_id,title,updated_at,last_run_id FROM agui_sessions WHERE buyer_id=? ORDER BY updated_at DESC"
            rows = await self._all(db, query, (buyer_id,))
            return [{"id": row["session_id"], "title": row["title"], "updatedAt": int(row["updated_at"] * 1000),
                     "runId": row["last_run_id"], "source": "server",
                     **({"topicId": row["topic_id"]} if "topic_id" in row.keys() else {})} for row in rows]

    async def _history_page(self, db, topic, kind, before, limit):
        params = (topic["topic_id"], topic["buyer_id"])
        if kind == "messages":
            column = "id"
            query = """SELECT id,message_id,role,content FROM conversation_messages
                WHERE session_id=? AND buyer_id=? AND message_key IS NOT NULL"""
        else:
            column = "journal_sequence"
            query = """SELECT journal_sequence,run_id,updated_at,JSON_EXTRACT(projection_json,'$.state.products') AS products
                FROM agui_runs WHERE topic_id=? AND buyer_id=? AND run_id<>?
                AND JSON_TYPE(JSON_EXTRACT(projection_json,'$.state.products'))='ARRAY'
                AND JSON_LENGTH(JSON_EXTRACT(projection_json,'$.state.products'))>0"""
            params += (topic["last_run_id"] or "",)
        if before is not None:
            query += f" AND {column}<?"
            params += (before,)
        rows = await self._all(db, f"{query} ORDER BY {column} DESC LIMIT ?", (*params, limit + 1))
        next_cursor = str(rows[limit - 1][column]) if len(rows) > limit else None
        newest_first = rows[:limit]
        if kind == "messages":
            items = [{"id": row["message_id"], "role": "user" if row["role"] == "buyer" else "assistant",
                      "content": row["content"]} for row in reversed(newest_first)]
        else:
            items = [{"runId": row["run_id"], "products": json.loads(row["products"]),
                      "updatedAt": int(row["updated_at"] * 1000)} for row in reversed(newest_first)]
        return {"items": items, "nextCursor": next_cursor}

    async def history_page(self, session_id, buyer_id, topic_id, kind, before, limit):
        if self._mysql_engine is None:
            raise JournalNotFound("当前存储未启用历史分页")
        async with self._db() as db:
            topic = self._owned(await self._projection(db, session_id, topic_id, history_only=True), buyer_id)
            return await self._history_page(db, topic, kind, before, limit)

    async def session(self, session_id, buyer_id, topic_id=None):
        async with self._db() as db:
            row = self._owned(await self._projection(db, session_id, topic_id), buyer_id)
            run_row = await self._one(db, "SELECT * FROM agui_runs WHERE run_id=?", (row["last_run_id"],))
            run = self._run(run_row) if run_row else None
            messages, product_history, cursors = {}, [], {}
            if self._mysql_engine is not None:
                message_page = await self._history_page(db, row, "messages", None, 40)
                product_page = await self._history_page(db, row, "products", None, 8)
                messages = {m["id"]: m for m in message_page["items"]}
                product_history = product_page["items"]
                cursors = {"messageCursor": message_page["nextCursor"], "productCursor": product_page["nextCursor"]}
                if run and run["status"] == "running":
                    input_ids = {message["id"] for message in run["input"]["messages"]}
                    messages.update((m["id"], m) for m in run["messages"] if m["id"] not in input_ids)
            else:
                # SQLite 的旧版投影保留兼容行为，正式 MySQL 不扫描历史投影来恢复正文。
                saved_runs = await self._all(db, """SELECT run_id,projection_json,updated_at FROM agui_runs
                    WHERE session_id=? AND buyer_id=? ORDER BY created_at,rowid""", (session_id, buyer_id))
                for saved in saved_runs:
                    projection = json.loads(saved["projection_json"])
                    for message in projection["messages"]:
                        messages[message["id"]] = message
                    products = projection["state"].get("products", [])
                    if products and saved["run_id"] != row["last_run_id"]:
                        product_history.append({"runId": saved["run_id"], "products": products,
                                                "updatedAt": int(saved["updated_at"] * 1000)})
            # 只回传最近 80 条事件的安全元数据，不暴露工具参数、结果或推理原文。
            event_type = "json_extract(e.event_json,'$.type')"
            timestamp = "json_extract(e.event_json,'$.timestamp')"
            runs = """SELECT run_id,rowid AS position FROM agui_runs WHERE session_id=? AND buyer_id=?
                ORDER BY created_at DESC,rowid DESC LIMIT 80"""
            params = (session_id, buyer_id)
            if self._mysql_engine is not None:
                event_type = f"json_unquote({event_type})"
                runs = """SELECT run_id,journal_sequence AS position FROM agui_runs WHERE topic_id=? AND buyer_id=?
                    ORDER BY journal_sequence DESC LIMIT 80"""
                params = (row["topic_id"], buyer_id)
            event_rows = await self._all(db,
                f"SELECT r.run_id,e.seq,{event_type} AS type,{timestamp} AS timestamp "
                f"FROM ({runs}) r JOIN agui_events e ON r.run_id=e.run_id "
                f"AND {event_type} NOT IN ('TEXT_MESSAGE_CONTENT','TOOL_CALL_ARGS') "
                "ORDER BY r.position DESC,e.seq DESC LIMIT 80",
                params,
            )
            events = [{"id": f"{item['run_id']}:{item['seq']}", "type": item["type"],
                       "timestamp": (json.loads(item["timestamp"]) if isinstance(item["timestamp"], str) else item["timestamp"])}
                      for item in event_rows]
            return {"id": session_id, "title": row["title"], "messages": list(messages.values()),
                    "productHistory": product_history, "events": events[::-1],
                    "state": json.loads(row["state_json"]), "run": run, "updatedAt": int(row["updated_at"] * 1000),
                    **({"topicId": row["topic_id"]} if "topic_id" in row.keys() else {}), **cursors}
