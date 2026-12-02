"""本地 Qdrant 落盘验证，确定性向量替身统计实际请求条数。"""
from dataclasses import replace

import pytest

from app.infrastructure.persistence.in_memory_repositories import InMemoryProductRepository
from app.infrastructure.settings import load_settings
from app.infrastructure.vector.index_bootstrap import sync_product_index
from app.infrastructure.vector.qdrant_product_index import QdrantProductIndex
from tests.test_trade_store import product


class EmbeddingStub:
    def __init__(self):
        self.texts = []

    async def embed_batch(self, texts):
        self.texts.extend(texts)
        return [[1, 0] for _ in texts]


async def test_persistent_index_reuses_vectors_refreshes_delta_and_isolates_model(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("QDRANT_URL", "")
    monkeypatch.setenv("EMBEDDING_DIM", "2")
    settings = load_settings(require_chat_key=False)
    original = product(sku_id="sku-1", product_id="P1001")
    removed = product(sku_id="sku-2", product_id="P1002")
    repo = InMemoryProductRepository([original, removed])
    embedder = EmbeddingStub()
    index = QdrantProductIndex(settings, versioned=True)
    collection = index.collection_name
    try:
        first = await sync_product_index(repo, embedder, index, vector_dim=2)
        assert (first.embedded, first.reused, first.removed) == (2, 0, 0)
    finally:
        await index.close()

    index = QdrantProductIndex(settings, versioned=True)
    try:
        second = await sync_product_index(repo, embedder, index, vector_dim=2)
        assert (second.embedded, second.reused, second.removed) == (0, 2, 0)
        assert len(embedder.texts) == 2
        changed = replace(original, title="新标题")
        delta = await sync_product_index(InMemoryProductRepository([changed]), embedder, index, vector_dim=2)
        assert (delta.embedded, delta.reused, delta.removed) == (1, 0, 1)
        assert [hit.product_id for hit in await index.search([1, 0], 5)] == [original.product_id]

        class InvalidEmbeddings:
            async def embed_batch(self, texts):
                return [[1, 0, 0] for _ in texts]

        updated = InMemoryProductRepository([replace(changed, title="再次改名")])
        with pytest.raises(ValueError, match="维度不一致"):
            await sync_product_index(updated, InvalidEmbeddings(), index, vector_dim=2)
        assert await index.search([1, 0], 5) == []
        assert (await sync_product_index(updated, embedder, index, vector_dim=2)).embedded == 1
        assert len(await index.search([1, 0], 5)) == 1
    finally:
        await index.close()

    switched = QdrantProductIndex(replace(settings, embedding_model="new-model"), versioned=True)
    try:
        assert switched.collection_name != collection
        assert (await sync_product_index(repo, embedder, switched, vector_dim=2)).embedded == 2
    finally:
        await switched.close()
