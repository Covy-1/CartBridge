"""解析 JSONL 商品目录，为内存开发模式提供种子。"""
from __future__ import annotations

import json
from pathlib import Path

from app.domain.catalog.money import Money
from app.domain.catalog.product import Product, ProductHighlight
from app.domain.catalog.sku import Sku


_PROJECT_ROOT = Path(__file__).resolve().parents[3]
_LOCAL_CATALOG = _PROJECT_ROOT / "data" / "catalog-v3.jsonl"
_SAMPLE_CATALOG = _PROJECT_ROOT / "examples" / "catalog.sample.jsonl"


def _sku(sku_id: str, spec: str, major: float, currency: str, stock: int) -> Sku:
    return Sku(sku_id=sku_id, spec=spec, price=Money.from_major_units(major, currency), stock=stock)


def _product_from_record(record: dict) -> Product:
    """把版本化 JSONL 记录还原为领域对象。"""
    return Product(
        product_id=record["product_id"],
        title=record["title"],
        brand=record["brand"],
        category=record["category"],
        origin_country=record["origin_country"],
        description=record["description"],
        highlights=[ProductHighlight(item["label"], item.get("detail", "")) for item in record.get("highlights", [])],
        ships_to=list(record.get("ships_to", [])),
        skus=[
            _sku(item["sku_id"], item["spec"], item["price_major"], item["currency"], item["stock"])
            for item in record["skus"]
        ],
        source_platform=record.get("source_platform", ""),
        external_product_id=record.get("external_product_id", ""),
        canonical_product_id=record.get("canonical_product_id", ""),
        material_tags=list(record.get("material_tags", [])),
        weight_kg=float(record.get("weight_kg", 0.0)),
        dimensions_cm=dict(record.get("dimensions_cm", {})),
        tax_category=record.get("tax_category", ""),
        rating_summary=record.get("rating_summary"),
        updated_at=record.get("updated_at", ""),
        source_language=record.get("source_language", ""),
        source_locale=record.get("source_locale", ""),
        localized_category=record.get("localized_category", ""),
        localized_material=record.get("localized_material", ""),
        data_provenance=record.get("data_provenance", ""),
    )


def load_catalog_products(path: Path) -> list[Product]:
    with path.open(encoding="utf-8") as source:
        return [_product_from_record(json.loads(line)) for line in source if line.strip()]


def build_seed_products() -> list[Product]:
    path = _LOCAL_CATALOG if _LOCAL_CATALOG.is_file() else _SAMPLE_CATALOG
    return load_catalog_products(path)
