"""离线导入旧买家数据，按买家提交数据和迁移指纹。"""
from collections import defaultdict
from contextlib import closing
from datetime import datetime, timezone
import asyncio
import hashlib
import json
from pathlib import Path
import sqlite3

from sqlalchemy.engine import make_url

from app.domain.buyer.preference import BuyerPreference


TABLE_COLUMNS = {
    "buyer_favorites": ("buyer_id", "product_id", "snapshot", "created_at"),
    "buyer_skill_versions": ("buyer_id", "id", "version", "payload", "content_hash", "created_at"),
    "buyer_skill_heads": ("buyer_id", "id", "version", "active"),
    "memory_facts": ("id", "buyer_id", "kind", "statement", "vector", "model_id", "source_hash",
                     "created_at", "version", "source_kind", "source_ref"),
    "memory_audit": ("event_id", "buyer_id", "memory_id", "action", "version", "source_kind",
                     "source_ref", "source_hash", "occurred_at"),
}
_OLD_MEMORY_DEFAULTS = {"version": 1, "source_kind": "legacy", "source_ref": ""}


def _canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _read_sqlite(path, tables):
    if not path.is_file():
        return {}
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        existing = {row["name"] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        return {table: [dict(row) for row in db.execute(f"SELECT * FROM {table}")]
                for table in tables if table in existing}


def _file_preferences(data_dir):
    legacy = {}
    folder = data_dir / "preferences"
    for path in sorted(folder.glob("*.json")) + sorted((folder / "v2").glob("*.json")):
        try:
            rows = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(rows, list):
                raise ValueError
            buyers = {row["buyer_id"] for row in rows}
            if not buyers:
                # v2 的空文件代表旧偏好已删除，仍以它为准。
                if path.parent.name == "v2":
                    legacy = {key: values for key, values in legacy.items()
                              if hashlib.sha256(key.encode()).hexdigest() != path.stem}
                continue
            if len(buyers) != 1:
                raise ValueError
            buyer = buyers.pop()
            expected = hashlib.sha256(buyer.encode()).hexdigest() if path.parent.name == "v2" else buyer
            if path.stem != expected:
                raise ValueError
            legacy[buyer] = rows
        except (ValueError, KeyError, AttributeError, TypeError) as error:
            raise ValueError("旧偏好文件内容或归属无法校验") from error
    return [row for values in legacy.values() for row in values]


def _snapshot(data_dir: Path, legacy_url: str):
    rows = {}
    for filename, tables in (
        ("buyer_favorites.db", ("buyer_favorites",)),
        ("buyer_skills.db", ("buyer_skill_versions", "buyer_skill_heads")),
        ("buyer_memory.db", ("memory_facts", "memory_audit", "memory_migrations")),
    ):
        rows.update(_read_sqlite(data_dir / filename, tables))
    if legacy_url == "file":
        raw = _file_preferences(data_dir)
    else:
        legacy_db = make_url(legacy_url)
        if legacy_db.get_backend_name() != "sqlite":
            raise ValueError("旧偏好库需要先导出为本地 SQLite，再指定 DATABASE_URL 进行迁移")
        sqlite = Path(legacy_db.database) if legacy_db.database else data_dir / "cartbridge.db"
        raw = _read_sqlite(sqlite, ("buyer_preferences",)).get("buyer_preferences", [])
    buyers = defaultdict(lambda: defaultdict(list))
    for table, columns in TABLE_COLUMNS.items():
        for row in rows.get(table, []):
            source = {**_OLD_MEMORY_DEFAULTS, **row} if table == "memory_facts" else row
            buyers[row["buyer_id"]][table].append({column: source[column] for column in columns})
    completed = {row["buyer_id"]: row["completed_at"] for row in rows.get("memory_migrations", [])}
    for buyer, occurred in completed.items():
        buyers[buyer]["memory_migrated_at"] = occurred
    for row in raw:
        buyer = row["buyer_id"]
        if buyer not in completed:
            buyers[buyer]["legacy_preferences"].append({key: row[key] for key in
                ("buyer_id", "kind", "statement", "created_at")})
    for source in buyers.values():
        for key, values in source.items():
            if isinstance(values, list):
                source[key] = sorted(values, key=_canonical)
    return buyers


async def migrate_buyer_workspace(database, data_dir: Path, legacy_url: str, *, check=False, memory_factory=None):
    sources = await asyncio.to_thread(_snapshot, data_dir, legacy_url)
    counts = {"buyers": len(sources), "imported": 0, "verified": 0}
    memory = None
    for buyer, source in sorted(sources.items()):
        fingerprint = hashlib.sha256(_canonical(source).encode()).hexdigest()

        def verify():
            with database.transaction() as db:
                row = db.execute("SELECT legacy_fingerprint FROM buyer_workspace_state WHERE buyer_id=?",
                                 (buyer,)).fetchone()
            if row is None or row["legacy_fingerprint"] is None:
                return False
            if row["legacy_fingerprint"] != fingerprint:
                raise ValueError("旧买家数据快照与已导入版本不同，请人工核对")
            return True

        if await asyncio.to_thread(verify):
            counts["verified"] += 1
            continue
        if check:
            raise ValueError("存在未导入的买家业务数据，请先运行 scripts.migrate_buyer_workspace")
        raw = source.get("legacy_preferences", [])
        if raw and memory is None:
            if memory_factory is None:
                raise ValueError("存在未提炼的旧偏好，请配置模型并运行迁移工具")
            memory = memory_factory()
        prepared = await memory.prepare_legacy([BuyerPreference(**row) for row in raw]) if raw else []

        def commit():
            with database.transaction(buyer, write=True) as db:
                row = db.execute("SELECT legacy_fingerprint FROM buyer_workspace_state WHERE buyer_id=?",
                                 (buyer,)).fetchone()
                if row["legacy_fingerprint"] is not None:
                    if row["legacy_fingerprint"] != fingerprint:
                        raise ValueError("已存在另一份旧买家数据快照")
                    return False
                for table in TABLE_COLUMNS:
                    if db.execute(f"SELECT 1 FROM {table} WHERE buyer_id=? LIMIT 1", (buyer,)).fetchone():
                        raise ValueError("MySQL 已有该买家的业务记录，请先核对旧数据")
                for table, columns in TABLE_COLUMNS.items():
                    keys = ",".join(columns)
                    placeholders = ",".join("?" for _ in columns)
                    for record in source.get(table, []):
                        db.execute(f"INSERT INTO {table} ({keys}) VALUES ({placeholders})",
                                   tuple(record[name] for name in columns))
                for statement, facts in prepared:
                    memory._insert(db, buyer, facts, statement)
                completed = source.get("memory_migrated_at")
                if raw:
                    completed = datetime.now(timezone.utc).isoformat()
                db.execute("""UPDATE buyer_workspace_state SET legacy_fingerprint=?, memory_migrated_at=?
                              WHERE buyer_id=?""", (fingerprint, completed, buyer))
                return True

        imported = await asyncio.to_thread(commit)
        counts["imported" if imported else "verified"] += 1
    return counts
