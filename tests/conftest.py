"""默认回归使用本地模型占位配置。"""
import os
from dataclasses import replace

import pytest


if os.getenv("CARTBRIDGE_VERIFY_STORAGE") != "1":
    os.environ.setdefault("LLM_API_KEY", "test-placeholder")
    os.environ.setdefault("LLM_BASE_URL", "http://127.0.0.1:9/v1")


@pytest.fixture()
def travel_material_catalog():
    from app.infrastructure.persistence.in_memory_repositories import InMemoryProductRepository
    from app.infrastructure.persistence.seed_products import build_seed_products

    base = build_seed_products()[0]
    synthetic = replace(base, material_tags=["合成聚合物"])
    natural = replace(base, product_id="P2120", canonical_product_id="P2120",
                      title="棉麻旅行三件套", description="抗造 轻便 旅行三件套 棉麻材质",
                      material_tags=["棉", "麻"], skus=[replace(base.skus[0], sku_id="P2120-S1")])
    return InMemoryProductRepository([synthetic, natural])
