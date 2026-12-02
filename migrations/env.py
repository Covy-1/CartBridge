"""仅管理 CartBridge 的 MySQL 表。"""
import asyncio
import os
from alembic import context
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from app.infrastructure.environment import load_environment


load_environment()
connection_url = os.environ.get("CARTBRIDGE_MYSQL_URL", "")
if not connection_url or make_url(connection_url).get_backend_name() != "mysql":
    raise RuntimeError("请配置 MySQL 的 CARTBRIDGE_MYSQL_URL")


def migrate(connection):
    context.configure(connection=connection)
    with context.begin_transaction():
        context.run_migrations()


async def run_online():
    engine = create_async_engine(connection_url, poolclass=NullPool)
    try:
        async with engine.connect() as connection:
            await connection.run_sync(migrate)
    finally:
        await engine.dispose()


if context.is_offline_mode():
    context.configure(url=connection_url, literal_binds=True, dialect_opts={"paramstyle": "named"})
    with context.begin_transaction():
        context.run_migrations()
else:
    asyncio.run(run_online())
