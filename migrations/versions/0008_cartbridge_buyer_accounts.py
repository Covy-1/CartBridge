"""增加网站买家账号。"""
from alembic import op
from sqlalchemy import inspect

revision = "0008_cartbridge_buyer_accounts"
down_revision = "0007_cartbridge_buyer_workspace"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("""CREATE TABLE IF NOT EXISTS buyer_accounts (
        buyer_id CHAR(37) PRIMARY KEY,
        username VARCHAR(32) NOT NULL,
        password_hash VARCHAR(160) NOT NULL,
        created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        UNIQUE KEY uq_buyer_accounts_username (username)
    ) ENGINE=InnoDB DEFAULT CHARSET=ascii COLLATE=ascii_bin""")


def downgrade():
    db = op.get_bind()
    if inspect(db).has_table("buyer_accounts"):
        if db.exec_driver_sql("SELECT 1 FROM buyer_accounts LIMIT 1").first():
            raise RuntimeError("买家账号表已有记录，请保留账号表并通过配置关闭网页账号登录")
        op.drop_table("buyer_accounts")
