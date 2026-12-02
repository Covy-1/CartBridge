"""选购澄清表单使用共享 MySQL 持久化。"""
from alembic import op
from sqlalchemy import inspect

revision = "0006_cartbridge_shopping_forms"
down_revision = "0005_cartbridge_history_indexes"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("""CREATE TABLE IF NOT EXISTS shopping_forms (
        sequence_id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
        form_id VARCHAR(80) NOT NULL,
        buyer_id VARCHAR(256) NOT NULL,
        scope_id VARCHAR(256) NOT NULL,
        body LONGTEXT NOT NULL,
        revision INT UNSIGNED NOT NULL DEFAULT 1,
        submission LONGTEXT NULL,
        request_id VARCHAR(100) NULL,
        request_hash CHAR(64) NULL,
        created_at BIGINT UNSIGNED NOT NULL,
        UNIQUE KEY uq_shopping_form_id (form_id),
        KEY ix_shopping_form_buyer (buyer_id, created_at, sequence_id),
        KEY ix_shopping_form_scope (buyer_id, scope_id, created_at, sequence_id)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin""")


def downgrade():
    db = op.get_bind()
    if inspect(db).has_table("shopping_forms"):
        if db.exec_driver_sql("SELECT 1 FROM shopping_forms LIMIT 1").first():
            raise RuntimeError("shopping_forms 已有记录，回退前须先备份并处理 MySQL 表单数据")
        op.drop_table("shopping_forms")
