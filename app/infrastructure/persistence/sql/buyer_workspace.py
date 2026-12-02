"""买家工作区同步事务，供现有线程化持久化访问使用。"""
from contextlib import contextmanager

from sqlalchemy import create_engine
from sqlalchemy.engine import make_url


class WorkspaceConnection:
    """统一两个适配器的参数占位符和按列名取值。"""

    def __init__(self, connection):
        self._connection = connection

    def execute(self, statement, params=()):
        result = self._connection.exec_driver_sql(statement.replace("?", "%s"), params)
        return result.mappings() if result.returns_rows else result


class BuyerWorkspaceDatabase:
    def __init__(self, url):
        mysql = make_url(url)
        if mysql.get_backend_name() != "mysql":
            raise ValueError("买家工作区需要 MySQL")
        self.engine = create_engine(mysql.set(drivername="mysql+pymysql"),
            pool_pre_ping=True, pool_recycle=3600, pool_size=2, max_overflow=2)

    @contextmanager
    def transaction(self, buyer_id=None, *, write=False):
        if not write:
            with self.engine.connect() as connection:
                yield WorkspaceConnection(connection)
            return
        if not buyer_id:
            raise ValueError("写入买家数据需要买家标识")
        with self.engine.begin() as connection:
            db = WorkspaceConnection(connection)
            # 即使尚无业务行，也用同一买家行串行化写入及数量约束。
            db.execute("""INSERT INTO buyer_workspace_state (buyer_id) VALUES (?)
                          ON DUPLICATE KEY UPDATE buyer_id=buyer_id""", (buyer_id,))
            yield db

    def close(self):
        self.engine.dispose()
