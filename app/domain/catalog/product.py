# -*- coding: utf-8 -*-
"""Product 聚合根

跨境商品由 Product（SPU）和多个 Sku 建模，携带品牌、产地、亮点等结构化属性。
SearchAgent 召回的"候选集"传递的就是 Product 卡片，TradeAgent 创建订单时再以 Sku 粒度结算。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Iterable, Optional

from app.domain.catalog.sku import Sku


@dataclass(frozen=True)
class ProductHighlight:
    label: str
    detail: str = ""


def product_search_text(
    title: str, brand: str, category: str, *, origin_country: str = "",
    description: str = "", highlights: Iterable[ProductHighlight] = (),
    localized_category: str = "", localized_material: str = "",
    material_tags: Iterable[str] = (), tax_category: str = "",
) -> str:
    """全文检索与向量索引共享同一份稳定商品文本。"""
    highlight_text = " ".join(f"{h.label} {h.detail}" for h in highlights)
    return " ".join([
        title, brand, localized_category or category, origin_country, description,
        highlight_text, localized_material or " ".join(material_tags),
        localized_category or tax_category,
    ])


@dataclass
class Product:
    product_id: str
    title: str
    brand: str
    category: str
    origin_country: str
    description: str
    highlights: list[ProductHighlight] = field(default_factory=list)
    ships_to: list[str] = field(default_factory=list)
    skus: list[Sku] = field(default_factory=list)
    # 以下字段来自版本化商品数据集；用于跨平台去重、材质/配送约束与数据新鲜度。
    source_platform: str = ""
    external_product_id: str = ""
    canonical_product_id: str = ""
    material_tags: list[str] = field(default_factory=list)
    weight_kg: float = 0.0
    dimensions_cm: dict[str, float] = field(default_factory=dict)
    tax_category: str = ""
    rating_summary: dict[str, float | int] | None = None
    updated_at: str = ""
    source_language: str = ""
    source_locale: str = ""
    localized_category: str = ""
    localized_material: str = ""
    data_provenance: str = ""

    def __post_init__(self) -> None:
        if not self.product_id:
            raise ValueError("Product.product_id required")
        if not self.skus:
            raise ValueError(f"Product 至少要有一个 Sku：{self.product_id}")
        if self.weight_kg < 0:
            raise ValueError(f"Product.weight_kg 必须非负：{self.product_id}")

    def primary_sku(self) -> Sku:
        return self.skus[0]

    def primary_available_sku(self) -> Sku:
        """优先返回可售 SKU，避免部分缺货商品仍展示缺货的默认规格。"""
        return next((sku for sku in self.skus if sku.stock > 0), self.primary_sku())

    def has_available_sku(self) -> bool:
        return any(sku.stock > 0 for sku in self.skus)

    def find_sku(self, sku_id: str) -> Optional[Sku]:
        return next((s for s in self.skus if s.sku_id == sku_id), None)

    def searchable_text(self) -> str:
        """召回用的可检索文本：标题 + 品牌 + 品类 + 描述 + 亮点。"""
        return product_search_text(
            self.title, self.brand, self.category, origin_country=self.origin_country,
            description=self.description, highlights=self.highlights,
            localized_category=self.localized_category, localized_material=self.localized_material,
            material_tags=self.material_tags, tax_category=self.tax_category,
        )
