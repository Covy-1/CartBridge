"""MySQL 交易台账。实时库存单独写入，当前报价统一读取商品 SKU。"""
from __future__ import annotations

import asyncio
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
import sqlite3

from sqlalchemy import select, update
from sqlalchemy.dialects.mysql import insert
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from app.domain.order.ports.trade_store import TradeStoreError
from app.infrastructure.persistence.sql.cartbridge_schema import CatalogProductRow, CatalogSkuRow, TradeSkuStockRow
from app.infrastructure.persistence.sql.tables import OrderLineRow
from app.infrastructure.persistence.sql.trade_store import SqlTradeStore, _MAX_DB_INT


def assert_no_legacy_trade(path: Path) -> None:
    """保护已有 SQLite 交易，禁止切换后静默丢失历史。"""
    if not path.is_file():
        return
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        present = {name for (name,) in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        for table in ("orders", "trade_confirmations", "trade_operations"):
            if table in present and db.execute(f"SELECT 1 FROM {table} LIMIT 1").fetchone():
                raise RuntimeError("检测到新工程的 SQLite 历史交易，请先核对和迁移账本再启用 MySQL 交易")


async def seed_missing_stock(db: AsyncSession) -> None:
    """目录导入和交易初始化只补缺失的库存，保留已扣减的余额。"""
    existing = aliased(TradeSkuStockRow, name="existing_stock")
    query = (
        select(CatalogSkuRow.sku_id, CatalogSkuRow.initial_stock)
        .outerjoin(existing, existing.sku_id == CatalogSkuRow.sku_id)
        .where(existing.sku_id.is_(None))
        .order_by(CatalogSkuRow.sku_id)
    )
    statement = insert(TradeSkuStockRow).from_select(["sku_id", "stock"], query)
    await db.execute(statement.on_duplicate_key_update(stock=TradeSkuStockRow.stock))


class MySQLTradeStore(SqlTradeStore):
    _dialect = "mysql"

    async def initialize_inventory(self, products=None) -> None:
        async with self._transaction() as db:
            await seed_missing_stock(db)

    async def prepare_confirmation(self, **kwargs) -> dict:
        parent = super()
        return await self._retry(lambda: parent.prepare_confirmation(**kwargs), duplicate_prepare=True)

    async def resolve_confirmation(self, confirmation_id, **kwargs) -> dict:
        parent = super()
        return await self._retry(lambda: parent.resolve_confirmation(confirmation_id, **kwargs))

    @staticmethod
    async def _retry(operation, *, duplicate_prepare=False):
        for attempt in range(3):
            try:
                return await operation()
            except (IntegrityError, OperationalError) as error:
                code = error.orig.args[0] if error.orig.args else None
                retry = code in (1205, 1213) or (duplicate_prepare and code == 1062)
                if not retry or attempt == 2:
                    raise
                # 上一次已完整回滚，同一个 operation_id 才能安全重试。
                await asyncio.sleep(0.02 * (attempt + 1))

    async def get_inventory(self, sku_ids: list[str] | None = None) -> dict[str, int]:
        async with self._sessions() as db:
            query = select(TradeSkuStockRow.sku_id, TradeSkuStockRow.stock)
            if sku_ids is not None:
                query = query.where(TradeSkuStockRow.sku_id.in_(sku_ids))
            return dict((await db.execute(query)).all())

    @staticmethod
    async def _quoted_inventory(db: AsyncSession, item: dict):
        query = (
            select(TradeSkuStockRow.stock, CatalogSkuRow.product_id, CatalogSkuRow.price_minor, CatalogSkuRow.currency)
            .join(CatalogSkuRow, CatalogSkuRow.sku_id == TradeSkuStockRow.sku_id)
            .where(TradeSkuStockRow.sku_id == item["sku_id"])
            .with_for_update()
        )
        row = (await db.execute(query)).one_or_none()
        if row is None or row.product_id != item["product_id"]:
            raise TradeStoreError("NOT_FOUND", "商品 SKU 不存在或尚未初始化持久库存")
        if row.price_minor != item["unit_price_minor"] or row.currency != item["currency"]:
            raise TradeStoreError("PRICE_CHANGED", "商品价格或币种已变化，请重新生成确认")
        title, spec = (await db.execute(
            select(CatalogProductRow.title, CatalogSkuRow.spec)
            .join(CatalogSkuRow, CatalogSkuRow.product_id == CatalogProductRow.product_id)
            .where(CatalogSkuRow.sku_id == item["sku_id"]),
        )).one()
        return _InventoryQuote(row.stock, f"{title}（{spec}）"[:255])

    @staticmethod
    async def _debit_stock(db: AsyncSession, item: dict) -> bool:
        # 调用方已锁定此 SKU 的当前报价和库存。
        outcome = await db.execute(update(TradeSkuStockRow).where(
            TradeSkuStockRow.sku_id == item["sku_id"], TradeSkuStockRow.stock >= item["quantity"],
        ).values(stock=TradeSkuStockRow.stock - item["quantity"]))
        return outcome.rowcount == 1

    @staticmethod
    async def _credit_stock(db: AsyncSession, line: OrderLineRow) -> bool:
        original_product = select(CatalogSkuRow.sku_id).where(
            CatalogSkuRow.sku_id == line.sku_id, CatalogSkuRow.product_id == line.product_id,
        ).exists()
        outcome = await db.execute(update(TradeSkuStockRow).where(
            TradeSkuStockRow.sku_id == line.sku_id,
            TradeSkuStockRow.stock <= _MAX_DB_INT - line.quantity,
            original_product,
        ).values(stock=TradeSkuStockRow.stock + line.quantity))
        return outcome.rowcount == 1


@dataclass(frozen=True)
class _InventoryQuote:
    stock: int
    title: str
