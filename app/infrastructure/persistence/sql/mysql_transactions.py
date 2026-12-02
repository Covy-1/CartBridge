"""利用 InnoDB 锁行维持原 SQLite 临界区的原子性。"""
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError


async def require_schema(engine) -> None:
    """显示明确的配置错误，保留实际异常作为调试原因。"""
    try:
        async with engine.connect() as db:
            result = await db.execute(text("SELECT version_num FROM alembic_version"))
            if result.scalar_one_or_none() != "0007_cartbridge_buyer_workspace":
                raise RuntimeError("请先执行 Alembic 迁移到 CartBridge 买家工作区结构")
    except SQLAlchemyError as error:
        raise RuntimeError("CartBridge MySQL 不可用，请检查连接并执行数据库初始化") from error


async def lock_writes(db, name: str) -> None:
    result = await db.execute(
        text("SELECT name FROM storage_write_locks WHERE name=:name FOR UPDATE"),
        {"name": name},
    )
    if result.scalar_one_or_none() is None:
        raise RuntimeError("CartBridge 数据库缺少迁移所需的锁记录，请执行数据库迁移")
