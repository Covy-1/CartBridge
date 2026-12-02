"""按买家和会话存取 MySQL 中的压缩原文、搜索结果和工具证据。"""
from sqlalchemy import func, insert, select, text

from app.infrastructure.persistence.context_evidence import ContextEvidenceStore
from app.infrastructure.persistence.sql.cartbridge_schema import ContextEvidenceRow


_evidence = ContextEvidenceRow.__table__


class MySQLContextEvidenceStore(ContextEvidenceStore):
    def __init__(self, engine):
        self._engine = engine

    async def save(self, buyer: str, session: str, kind: str, payload: dict) -> str:
        record = self._record(buyer, session, kind, payload)
        async with self._engine.begin() as db:
            await db.execute(insert(_evidence).values(record))
        return record["ref"]

    @staticmethod
    def _scope(buyer: str, session: str):
        return select(_evidence).where(_evidence.c.buyer == buyer, _evidence.c.session == session)

    async def _read(self, statement, params=None) -> list[dict]:
        async with self._engine.connect() as db:
            result = await db.execute(statement, params)
            return [self._decode(row) for row in result.mappings()]

    async def get(self, buyer: str, session: str, ref: str) -> dict | None:
        rows = await self._read(self._scope(buyer, session).where(_evidence.c.ref == ref))
        return rows[0] if rows else None

    async def search(self, buyer: str, session: str, *, kind: str = "", query: str = "", limit: int = 5) -> list[dict]:
        statement = self._scope(buyer, session).where(
            _evidence.c.kind != "rejected_summary", func.instr(_evidence.c.payload, query) > 0,
        )
        if kind:
            statement = statement.where(_evidence.c.kind == kind)
        return await self._read(
            statement.order_by(_evidence.c.fence.desc(), _evidence.c.created.desc(), _evidence.c.ref.desc())
            .limit(min(10, max(1, limit))),
        )

    async def batch(self, buyer: str, session: str, number: int) -> dict | None:
        if number < 1:
            raise ValueError("批次序号从1开始")
        rows = await self._read(
            self._scope(buyer, session).where(_evidence.c.kind == "display_batch")
            .order_by(_evidence.c.fence, _evidence.c.created, _evidence.c.ref)
            .limit(1).offset(number - 1),
        )
        return rows[0] if rows else None

    async def find_product(self, buyer: str, session: str, *, product_id: str = "", sku_id: str = "") -> dict | None:
        if not product_id and not sku_id:
            return None
        # NESTED PATH 在没有 SKU 数组时仍保留候选本身，供 product_id 或默认 SKU 匹配。
        condition = text("""
            EXISTS (
                SELECT 1 FROM JSON_TABLE(context_evidence.payload, '$.hits[*]' COLUMNS (
                    product_id VARCHAR(128) COLLATE utf8mb4_0900_bin PATH '$.product_id',
                    sku_id VARCHAR(128) COLLATE utf8mb4_0900_bin PATH '$.sku_id',
                    default_sku_id VARCHAR(128) COLLATE utf8mb4_0900_bin PATH '$.default_sku_id',
                    NESTED PATH '$.skus[*]' COLUMNS (
                        nested_sku_id VARCHAR(128) COLLATE utf8mb4_0900_bin PATH '$.sku_id'
                    )
                )) AS h
                WHERE (:product_id = '' OR h.product_id = :product_id)
                  AND (:sku_id = '' OR :sku_id IN (h.sku_id, h.default_sku_id, h.nested_sku_id))
            )
        """)
        rows = await self._read(
            self._scope(buyer, session).where(_evidence.c.kind.in_(["products", "display_batch"]), condition)
            .order_by(_evidence.c.fence.desc(), _evidence.c.created.desc(), _evidence.c.ref.desc()).limit(1),
            {"product_id": product_id, "sku_id": sku_id},
        )
        return rows[0] if rows else None
