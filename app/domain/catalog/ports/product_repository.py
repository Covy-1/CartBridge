# -*- coding: utf-8 -*-
"""ProductRepository 端口

Domain 不关心实现，Infrastructure 提供基于内存（后续可换 PG / 向量库）的具体仓储。
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Optional

from app.domain.catalog.product import Product


class ProductRepository(ABC):
    @abstractmethod
    async def find_by_id(self, product_id: str) -> Optional[Product]:
        ...

    @abstractmethod
    async def find_by_ids(self, product_ids: list[str]) -> list[Product]:
        ...

    @abstractmethod
    async def list_all(self) -> list[Product]:
        ...

    async def list_search_documents(self) -> dict[str, str]:
        """只提供词法索引所需的商品 ID 和检索正文。"""
        return {product.product_id: product.searchable_text() for product in await self.list_all()}
