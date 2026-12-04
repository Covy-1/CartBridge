"""从 MySQL 批量读取商品和 SKU，并沿用交易账本库存。"""
from dataclasses import asdict

from sqlalchemy import select
from sqlalchemy.dialects.mysql import insert
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.domain.catalog.money import Money
from app.domain.catalog.ports.product_repository import ProductRepository
from app.domain.catalog.product import Product, ProductHighlight, product_search_text
from app.domain.catalog.sku import Sku
from app.infrastructure.persistence.sql.cartbridge_schema import CatalogProductRow, CatalogSkuRow
from app.infrastructure.persistence.sql.mysql_trade_store import seed_missing_stock
from app.infrastructure.persistence.sql.mysql_transactions import lock_writes


class MySQLProductRepository(ProductRepository):
    def __init__(self, engine):
        self._sessions = async_sessionmaker(engine)
        self._inventory_reader = None

    def bind_inventory(self, reader):
        self._inventory_reader = reader

    async def find_by_id(self, product_id: str) -> Product | None:
        products = await self.find_by_ids([product_id])
        return products[0] if products else None

    async def find_by_ids(self, product_ids: list[str]) -> list[Product]:
        if not product_ids:
            return []
        products = await self._read(product_ids)
        return [products[identifier] for identifier in product_ids if identifier in products]

    async def list_all(self) -> list[Product]:
        return list((await self._read(None)).values())

    async def list_search_documents(self) -> dict[str, str]:
        row = CatalogProductRow
        statement = select(row.product_id, row.title, row.brand, row.category, row.attributes)
        async with self._sessions() as db:
            rows = (await db.execute(statement)).all()
        documents = {}
        for product_id, title, brand, category, attributes in rows:
            documents[product_id] = product_search_text(
                title, brand, category, origin_country=attributes["origin_country"],
                description=attributes["description"],
                highlights=(ProductHighlight(**item) for item in attributes.get("highlights", [])),
                localized_category=attributes.get("localized_category", ""),
                localized_material=attributes.get("localized_material", ""),
                material_tags=attributes.get("material_tags", []),
                tax_category=attributes.get("tax_category", ""),
            )
        return documents

    async def _read(self, product_ids: list[str] | None) -> dict[str, Product]:
        query = (
            select(CatalogProductRow, CatalogSkuRow)
            .join(CatalogSkuRow)
            .order_by(CatalogProductRow.position, CatalogProductRow.product_id, CatalogSkuRow.position, CatalogSkuRow.sku_id)
        )
        if product_ids is not None:
            query = query.where(CatalogProductRow.product_id.in_(set(product_ids)))
        async with self._sessions() as db:
            grouped = {}
            for product, sku in await db.execute(query):
                if product.product_id not in grouped:
                    grouped[product.product_id] = (product, [])
                grouped[product.product_id][1].append(sku)
            stocks = None
            if self._inventory_reader and grouped:
                stocks = await self._inventory_reader([row.sku_id for _, rows in grouped.values() for row in rows])
            products = {}
            for row, sku_rows in grouped.values():
                attributes = {**row.attributes, "highlights": [ProductHighlight(**item) for item in row.attributes["highlights"]]}
                skus = [
                    Sku(sku.sku_id, sku.spec, Money.of(sku.price_minor, sku.currency),
                        sku.initial_stock if stocks is None else stocks.get(sku.sku_id, 0))
                    for sku in sku_rows
                ]
                products[row.product_id] = Product(row.product_id, row.title, row.brand, row.category, skus=skus, **attributes)
            return products

    async def import_products(self, products: list[Product]) -> tuple[int, int]:
        """重复导入同一版本会得到相同的商品、SKU 和顺序。"""
        product_rows = []
        sku_rows = []
        for position, product in enumerate(products):
            attributes = asdict(product)
            del attributes["skus"]
            product_rows.append({
                "product_id": attributes.pop("product_id"), "title": attributes.pop("title"),
                "brand": attributes.pop("brand"), "category": attributes.pop("category"),
                "position": position, "attributes": attributes,
            })
            for sku_position, sku in enumerate(product.skus):
                sku_rows.append({
                    "sku_id": sku.sku_id, "product_id": product.product_id, "position": sku_position,
                    "spec": sku.spec, "price_minor": sku.price.amount_in_minor_units, "currency": sku.price.currency,
                    "initial_stock": sku.stock,
                })
        if not product_rows or len({row["product_id"] for row in product_rows}) != len(product_rows):
            raise ValueError("商品目录为空或存在重复商品 ID")
        if len({row["sku_id"] for row in sku_rows}) != len(sku_rows):
            raise ValueError("商品目录存在重复 SKU ID")
        async with self._sessions.begin() as db:
            await lock_writes(db, "catalog")
            for model, rows in ((CatalogProductRow, product_rows), (CatalogSkuRow, sku_rows)):
                for start in range(0, len(rows), 250):
                    batch = rows[start:start + 250]
                    if model is CatalogSkuRow:
                        incoming_products = {sku["sku_id"]: sku["product_id"] for sku in batch}
                        previous = await db.execute(
                            select(CatalogSkuRow.sku_id, CatalogSkuRow.product_id)
                            .where(CatalogSkuRow.sku_id.in_(incoming_products))
                        )
                        if any(product_id != incoming_products[sku_id] for sku_id, product_id in previous):
                            raise ValueError("已有 SKU 不可迁移到另一个商品")
                    statement = insert(model).values(batch)
                    values = {key: statement.inserted[key] for key in batch[0] if key not in {"product_id", "sku_id"}}
                    await db.execute(statement.on_duplicate_key_update(**values))
            await seed_missing_stock(db)
        return len(product_rows), len(sku_rows)
