"""初始化或升级 CartBridge MySQL 表结构。"""
import os
from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy.engine import make_url

from app.infrastructure.environment import load_environment


ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    load_environment()
    database_url = os.environ.get("CARTBRIDGE_MYSQL_URL", "")
    if not database_url or make_url(database_url).get_backend_name() != "mysql":
        raise SystemExit("请配置 MySQL 的 CARTBRIDGE_MYSQL_URL")
    command.upgrade(Config(str(ROOT / "alembic.ini")), "head")
    print("CartBridge MySQL 迁移完成")


if __name__ == "__main__":
    main()
