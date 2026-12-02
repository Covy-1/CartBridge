# -*- coding: utf-8 -*-
"""QdrantProductIndex

商品向量索引的 Qdrant 实现（COSINE）。两种形态同一套代码：
    - QDRANT_URL 已配置 → 连 Qdrant 服务端（Docker / 远程）
    - 未配置          → qdrant-client 本地嵌入模式（落盘 DATA_DIR/qdrant，零外部依赖）

point id 用 product_id 的确定性 UUID5，payload 存 product_id，upsert 幂等。
"""
from __future__ import annotations

import hashlib
import json
import uuid

from qdrant_client import AsyncQdrantClient
from qdrant_client.models import Distance, PointIdsList, PointStruct, VectorParams, Filter, HasIdCondition

from app.domain.catalog.ports.retrieval_ports import ProductVectorIndex, VectorHit
from app.domain.catalog.product import Product
from app.infrastructure.settings import Settings


def _point_id(product_id: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"cartbridge/product/{product_id}"))


def _text_fingerprint(product: Product) -> str:
    return hashlib.sha256(product.searchable_text().encode("utf-8")).hexdigest()


def embedding_fingerprint(settings: Settings) -> str:
    identity = json.dumps([
        settings.embedding_base_url.rstrip("/"), settings.embedding_model, settings.embedding_dim,
    ])
    return hashlib.sha256(identity.encode()).hexdigest()[:16]


class QdrantProductIndex(ProductVectorIndex):
    def __init__(self, settings: Settings, *, versioned: bool = False) -> None:
        if settings.qdrant_url:
            self._client = AsyncQdrantClient(url=settings.qdrant_url)
        else:
            local_path = settings.data_dir / "qdrant"
            local_path.parent.mkdir(parents=True, exist_ok=True)
            self._client = AsyncQdrantClient(path=str(local_path))
        self._collection = settings.qdrant_collection
        self._versioned = versioned
        if versioned:
            self._collection += "_" + embedding_fingerprint(settings)

    @property
    def collection_name(self) -> str:
        return self._collection

    async def status(self) -> str:
        if not await self._client.collection_exists(self._collection):
            return "missing"
        return "ok" if await self._can_query() else "incomplete"

    async def ensure_ready(self, vector_dim: int) -> None:
        if not await self._client.collection_exists(self._collection):
            await self._client.create_collection(
                collection_name=self._collection,
                vectors_config=VectorParams(size=vector_dim, distance=Distance.COSINE),
            )
        elif self._versioned:
            current = (await self._client.get_collection(self._collection)).config.params.vectors
            if not isinstance(current, VectorParams) or current.size != vector_dim:
                raise ValueError("已存在的商品 collection 维度和 EMBEDDING_DIM 不一致")

    async def set_sync_ready(self, ready: bool) -> None:
        updated = await self._client.update_collection(
            collection_name=self._collection, metadata={"cartbridge_sync_ready": ready},
        )
        if not updated:
            raise RuntimeError("Qdrant 未确认更新商品索引的构建状态")

    async def _can_query(self) -> bool:
        if not self._versioned:
            return True
        info = await self._client.get_collection(self._collection)
        return (info.config.metadata or {}).get("cartbridge_sync_ready") is True

    async def indexed_products(self) -> dict[str, tuple[str | None, str | None]]:
        """逐页读取指纹，不加载向量本身。"""
        products, offset = {}, None
        while True:
            points, offset = await self._client.scroll(
                collection_name=self._collection, offset=offset, limit=256,
                with_payload=["product_id", "text_sha256"], with_vectors=False,
            )
            for point in points:
                payload = point.payload or {}
                products[str(point.id)] = (payload.get("product_id"), payload.get("text_sha256"))
            if offset is None:
                return products

    async def delete_points(self, point_ids: list[str]) -> None:
        if point_ids:
            await self._client.delete(
                collection_name=self._collection, points_selector=PointIdsList(points=point_ids), wait=True,
            )

    async def upsert_products(self, products: list[Product], embeddings: list[list[float]]) -> None:
        if len(products) != len(embeddings):
            raise ValueError("products 与 embeddings 数量不一致")
        if not products:
            return
        points = [
            PointStruct(
                id=_point_id(product.product_id),
                vector=embedding,
                payload={"product_id": product.product_id, "text_sha256": _text_fingerprint(product)},
            )
            for product, embedding in zip(products, embeddings)
        ]
        await self._client.upsert(collection_name=self._collection, points=points, wait=True)

    async def search(self, embedding: list[float], top_n: int) -> list[VectorHit]:
        if not await self._can_query():
            return []
        result = await self._client.query_points(
            collection_name=self._collection,
            query=embedding,
            limit=top_n,
            with_payload=True,
        )
        return [
            VectorHit(product_id=point.payload["product_id"], score=point.score)
            for point in result.points
            if point.payload and "product_id" in point.payload
        ]

    async def close(self) -> None:
        await self._client.close()

    async def search_filtered(self, embedding: list[float], top_n: int, *, product_ids: list[str]) -> list[VectorHit]:
        """小目录从权威数据计算资格，用已有 point ID 过滤，无需新增稀疏索引。"""
        if not product_ids or not await self._can_query():
            return []
        result = await self._client.query_points(
            collection_name=self._collection, query=embedding, limit=top_n,
            query_filter=Filter(must=[HasIdCondition(has_id=[_point_id(pid) for pid in product_ids])]),
            with_payload=True,
        )
        return [VectorHit(product_id=p.payload["product_id"], score=p.score)
                for p in result.points if p.payload and "product_id" in p.payload]
