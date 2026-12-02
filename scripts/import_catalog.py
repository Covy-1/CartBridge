"""从指定 JSONL 文件导入商品和 SKU。请先初始化 MySQL。"""
import argparse
import asyncio
import os
from pathlib import Path

from sqlalchemy.engine import make_url

from app.infrastructure.environment import load_environment
from app.infrastructure.persistence.seed_products import load_catalog_products
from app.infrastructure.persistence.sql.catalog_repository import MySQLProductRepository
from app.infrastructure.persistence.sql.repositories import create_engine


async def import_catalog(database_url: str, path: Path) -> tuple[int, int]:
    products = load_catalog_products(path)
    engine = create_engine(database_url)
    try:
        return await MySQLProductRepository(engine).import_products(products)
    finally:
        await engine.dispose()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("catalog", type=Path, help="要导入的 JSONL 文件路径")
    args = parser.parse_args()

    load_environment()
    database_url = os.environ.get("CARTBRIDGE_MYSQL_URL", "")
    if not database_url or make_url(database_url).get_backend_name() != "mysql":
        raise SystemExit("请配置 MySQL 的 CARTBRIDGE_MYSQL_URL")
    products, skus = asyncio.run(import_catalog(database_url, args.catalog))
    print(f"商品导入完成，共 {products} 件商品和 {skus} 个 SKU")


if __name__ == "__main__":
    main()
