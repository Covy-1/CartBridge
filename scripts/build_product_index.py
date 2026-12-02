"""构建或增量刷新 CartBridge 的可持久化商品向量索引。"""
import asyncio

from app.infrastructure.embedding.openai_embedding_client import OpenAIEmbeddingClient
from app.infrastructure.persistence.in_memory_repositories import InMemoryProductRepository
from app.infrastructure.persistence.sql.catalog_repository import MySQLProductRepository
from app.infrastructure.persistence.sql.repositories import create_engine
from app.infrastructure.settings import load_settings
from app.infrastructure.vector.index_bootstrap import sync_product_index
from app.infrastructure.vector.qdrant_product_index import QdrantProductIndex


async def main() -> None:
    settings = load_settings(require_chat_key=False)
    if not settings.embedding_api_key:
        raise SystemExit("请配置 EMBEDDING_API_KEY（或 LLM_API_KEY）及对应的 Embedding 模型参数")
    engine = create_engine(settings.cartbridge_mysql_url) if settings.cartbridge_mysql_url else None
    index = None
    try:
        if engine is not None and engine.dialect.name != "mysql":
            raise ValueError("CARTBRIDGE_MYSQL_URL 必须使用 MySQL 异步驱动")
        product_repo = MySQLProductRepository(engine) if engine is not None else InMemoryProductRepository()
        index = QdrantProductIndex(settings, versioned=True)
        result = await sync_product_index(
            product_repo, OpenAIEmbeddingClient(settings), index, vector_dim=settings.embedding_dim,
        )
        print(f"索引 {index.collection_name}：商品 {result.total}，"
              f"生成向量 {result.embedded}，复用 {result.reused}，删除旧点 {result.removed}")
    finally:
        if index is not None:
            await index.close()
        if engine is not None:
            await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
