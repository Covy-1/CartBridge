"""买家收藏持久化；商品快照仅用于展示，交易仍重新核验目录与价格。"""
import asyncio
import json
import sqlite3
from contextlib import contextmanager, closing
from pathlib import Path
from datetime import datetime, timezone

class BuyerFavoriteStore:
    def __init__(self,path:Path | None = None, *, database=None):
        self.database = database
        if database is not None:
            return
        self.path=path;path.parent.mkdir(parents=True,exist_ok=True)
        with self._db() as db:
            db.execute('CREATE TABLE IF NOT EXISTS buyer_favorites (buyer_id TEXT NOT NULL, product_id TEXT NOT NULL, snapshot TEXT NOT NULL, created_at TEXT NOT NULL, PRIMARY KEY(buyer_id,product_id))')

    @contextmanager
    def _db(self, buyer=None, *, write=False):
        if self.database is not None:
            with self.database.transaction(buyer, write=write) as db:
                yield db
            return
        with closing(sqlite3.connect(self.path, timeout=15)) as db, db:
            db.row_factory = sqlite3.Row
            if write:
                db.execute("BEGIN IMMEDIATE")
            yield db

    async def list(self,buyer):
        def read():
            with self._db() as db:
                return [json.loads(r["snapshot"]) for r in db.execute('SELECT snapshot FROM buyer_favorites WHERE buyer_id=? ORDER BY created_at DESC,product_id',(buyer,))]
        return await asyncio.to_thread(read)

    async def save(self,buyer,product):
        def write():
            with self._db(buyer, write=True) as db:
                product_id = product["product_id"]
                snapshot = json.dumps(product, ensure_ascii=False)
                exists=db.execute('SELECT 1 FROM buyer_favorites WHERE buyer_id=? AND product_id=?',(buyer,product_id)).fetchone()
                if exists:
                    db.execute('UPDATE buyer_favorites SET snapshot=? WHERE buyer_id=? AND product_id=?',
                               (snapshot,buyer,product_id))
                    return
                if db.execute('SELECT count(*) AS total FROM buyer_favorites WHERE buyer_id=?',(buyer,)).fetchone()["total"]>=100:
                    raise ValueError('最多收藏100件商品，请先整理收藏')
                db.execute('INSERT INTO buyer_favorites (buyer_id,product_id,snapshot,created_at) VALUES (?,?,?,?)',
                    (buyer,product_id,snapshot,datetime.now(timezone.utc).isoformat()))
        await asyncio.to_thread(write)

    async def delete(self,buyer,product_id):
        def remove():
            with self._db(buyer, write=True) as db:
                db.execute('DELETE FROM buyer_favorites WHERE buyer_id=? AND product_id=?',(buyer,product_id))
        await asyncio.to_thread(remove)
