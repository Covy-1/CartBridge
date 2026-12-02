# -*- coding: utf-8 -*-
"""index_bootstrap

显式构建商品索引。评测沿用全量夹具构建入口，应用索引按文本指纹增量构建。
"""
from __future__ import annotations

import logging
from dataclasses import dataclass

from app.domain.catalog.ports.product_repository import ProductRepository
from app.domain.catalog.ports.retrieval_ports import EmbeddingClient, ProductVectorIndex
from app.infrastructure.vector.qdrant_product_index import QdrantProductIndex, _point_id, _text_fingerprint

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ProductIndexSync:
    total: int
    embedded: int
    reused: int
    removed: int


async def sync_product_index(
    product_repo: ProductRepository,
    embedder: EmbeddingClient,
    vector_index: QdrantProductIndex,
    *,
    vector_dim: int,
) -> ProductIndexSync:
    products = await product_repo.list_all()
    if not products:
        raise ValueError("商品目录为空，无法构建商品索引")
    current = {_point_id(product.product_id): product for product in products}
    if len(current) != len(products):
        raise ValueError("商品目录包含重复 ID")
    await vector_index.ensure_ready(vector_dim)
    indexed = await vector_index.indexed_products()
    pending = [
        product for point_id, product in current.items()
        if indexed.get(point_id) != (product.product_id, _text_fingerprint(product))
    ]
    obsolete = sorted(indexed.keys() - current.keys())
    if pending or obsolete:
        await vector_index.set_sync_ready(False)
    for start in range(0, len(pending), 64):
        batch = pending[start:start + 64]
        embeddings = await embedder.embed_batch([product.searchable_text() for product in batch])
        if len(embeddings) != len(batch) or any(len(vector) != vector_dim for vector in embeddings):
            raise ValueError("Embedding 返回数量或维度不一致，请核对 EMBEDDING_MODEL 和 EMBEDDING_DIM")
        await vector_index.upsert_products(batch, embeddings)
    for start in range(0, len(obsolete), 256):
        await vector_index.delete_points(obsolete[start:start + 256])
    await vector_index.set_sync_ready(True)
    return ProductIndexSync(len(products), len(pending), len(products) - len(pending), len(obsolete))


async def bootstrap_product_index(
    product_repo: ProductRepository,
    embedder: EmbeddingClient,
    vector_index: ProductVectorIndex,
) -> bool:
    """建库成功返回 True；失败告警返回 False（检索走关键词降级）。"""
    try:
        products = await product_repo.list_all()
        embeddings = await embedder.embed_batch([p.searchable_text() for p in products])
        if not embeddings:
            logger.warning("商品库为空，跳过向量建库")
            return False
        await vector_index.ensure_ready(vector_dim=len(embeddings[0]))
        await vector_index.upsert_products(products, embeddings)
        logger.info("向量索引就绪：%d 个商品（dim=%d）", len(products), len(embeddings[0]))
        return True
    except Exception as err:  # noqa: BLE001 —— 建库失败不阻塞启动
        logger.warning("向量建库失败，检索将降级关键词召回：%s", err)
        return False
