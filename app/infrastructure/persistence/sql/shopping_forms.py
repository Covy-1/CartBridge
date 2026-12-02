"""MySQL 表单适配器，单表单行锁保护版本与幂等提交。"""
from __future__ import annotations

import asyncio
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import time

from sqlalchemy.ext.asyncio import AsyncEngine

from app.infrastructure.shopping_forms import ShoppingFormOperations


_FORM = """SELECT buyer_id,scope_id,body,revision,submission,request_id,request_hash,created_at AS created
           FROM shopping_forms"""
_ORDER = " ORDER BY created_at DESC,sequence_id DESC LIMIT 1"
_INSERT = """INSERT INTO shopping_forms
    (form_id,buyer_id,scope_id,body,revision,submission,request_id,request_hash,created_at)
    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)"""


class MySQLShoppingFormStore(ShoppingFormOperations):
    def __init__(self, engine: AsyncEngine):
        self.engine = engine

    async def _insert(self, buyer, session, form):
        async with self.engine.begin() as db:
            await db.exec_driver_sql(_INSERT, (
                form["form_id"], buyer, session, json.dumps(form, ensure_ascii=False),
                1, None, None, None, int(time.time()),
            ))
        return await self.get(buyer, session, form["form_id"])

    async def _read(self, predicate, params, *, latest=False):
        sql = _FORM + " WHERE " + predicate + (_ORDER if latest else "")
        async with self.engine.connect() as db:
            row = (await db.exec_driver_sql(sql, params)).mappings().one_or_none()
        return None if latest and row is None else self._public(row)

    async def get(self, buyer, session, form_id):
        return await self._read("form_id=%s AND buyer_id=%s AND scope_id=%s", (form_id, buyer, session))

    async def latest(self, buyer, session):
        return await self._read("buyer_id=%s AND scope_id=%s", (buyer, session), latest=True)

    async def latest_for_buyer(self, buyer):
        return await self._read("buyer_id=%s", (buyer,), latest=True)

    async def submit(self, buyer, session, form_id, revision, request_id, values):
        self._validate_submission(revision, request_id)
        async with self.engine.begin() as db:
            row = (await db.exec_driver_sql(
                _FORM + " WHERE form_id=%s AND buyer_id=%s AND scope_id=%s FOR UPDATE",
                (form_id, buyer, session),
            )).mappings().one_or_none()
            result, digest = self._prepare_submission(row, form_id, revision, request_id, values)
            if digest is not None:
                await db.exec_driver_sql("""UPDATE shopping_forms
                    SET revision=%s,submission=%s,request_id=%s,request_hash=%s WHERE form_id=%s""",
                    (result["revision"], json.dumps(result, ensure_ascii=False), request_id, digest, form_id))
            return result

    async def import_legacy(self, source: Path, *, check=False):
        rows = await asyncio.to_thread(_read_legacy, source)
        counts = {"source_rows": len(rows), "inserted": 0, "verified": 0}
        if not rows:
            return counts
        async with self.engine.begin() as db:
            for row in rows:
                current = (await db.exec_driver_sql(
                    _FORM + " WHERE form_id=%s" + ("" if check else " FOR UPDATE"), (row["id"],)
                )).mappings().one_or_none()
                if current is not None:
                    if not _matches_legacy(current, row):
                        raise ValueError("MySQL 已有冲突的 SQLite 表单记录，导入未覆盖任何记录")
                    counts["verified"] += 1
                    continue
                if check:
                    raise ValueError("发现尚未导入的 SQLite 表单，请先运行 scripts.migrate_shopping_forms")
                owner = (await db.exec_driver_sql("""SELECT s.buyer_id FROM conversation_topics t
                    JOIN conversation_sessions s ON s.session_id=t.session_id WHERE t.topic_id=%s""",
                    (row["session"],))).scalar_one_or_none()
                if owner != row["buyer"]:
                    raise ValueError("旧表单缺少一致的 MySQL 主题归属，导入事务已撤回")
                await db.exec_driver_sql(_INSERT, tuple(row[key] for key in (
                    "id", "buyer", "session", "body", "revision", "submission", "request_id", "request_hash", "created"
                )))
                counts["inserted"] += 1
        return counts


def _read_legacy(source: Path):
    if not source.exists():
        return []
    with closing(sqlite3.connect(source.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        return db.execute("SELECT * FROM shopping_forms ORDER BY created,rowid").fetchall()


def _matches_legacy(current, previous):
    if (current["buyer_id"], current["scope_id"], current["body"], current["created"]) != (
        previous["buyer"], previous["session"], previous["body"], previous["created"]
    ):
        return False
    # 已导入的未提交旧表单可能已在 MySQL 正常提交，保留该新状态。
    if previous["submission"] is None and current["revision"] > previous["revision"]:
        return current["submission"] is not None
    return all(current[key] == previous[key] for key in ("revision", "submission", "request_id", "request_hash"))
