"""共享买家收藏、Skill 版本与语义记忆。"""
from alembic import op
from sqlalchemy import inspect

revision = "0007_cartbridge_buyer_workspace"
down_revision = "0006_cartbridge_shopping_forms"
branch_labels = None
depends_on = None

TABLES = {
    "buyer_workspace_state": """buyer_id VARCHAR(256) PRIMARY KEY,
        legacy_fingerprint CHAR(64), memory_migrated_at VARCHAR(40)""",
    "buyer_favorites": """buyer_id VARCHAR(256) NOT NULL, product_id VARCHAR(128) NOT NULL,
        snapshot LONGTEXT NOT NULL, created_at VARCHAR(40) NOT NULL,
        PRIMARY KEY (buyer_id,product_id), KEY ix_buyer_favorite_order (buyer_id,created_at,product_id)""",
    "buyer_skill_versions": """buyer_id VARCHAR(256) NOT NULL, id VARCHAR(128) NOT NULL, version INT NOT NULL,
        payload LONGTEXT NOT NULL, content_hash CHAR(64) NOT NULL, created_at VARCHAR(40) NOT NULL,
        PRIMARY KEY (buyer_id,id,version)""",
    "buyer_skill_heads": """buyer_id VARCHAR(256) NOT NULL, id VARCHAR(128) NOT NULL, version INT NOT NULL,
        active BOOLEAN NOT NULL, PRIMARY KEY (buyer_id,id), KEY ix_buyer_skill_active (buyer_id,active),
        FOREIGN KEY (buyer_id,id,version) REFERENCES buyer_skill_versions (buyer_id,id,version)""",
    "memory_facts": """id VARCHAR(128) PRIMARY KEY, buyer_id VARCHAR(256) NOT NULL,
        kind ENUM('like','dislike') NOT NULL, statement VARCHAR(500) NOT NULL,
        vector LONGTEXT NOT NULL, model_id VARCHAR(256) NOT NULL, source_hash CHAR(64) NOT NULL,
        created_at VARCHAR(40) NOT NULL, version INT NOT NULL,
        source_kind VARCHAR(64) NOT NULL, source_ref VARCHAR(256) NOT NULL,
        UNIQUE KEY uq_buyer_memory_fact (buyer_id,kind,statement),
        KEY ix_buyer_memory_source (buyer_id,source_hash)""",
    "memory_audit": """event_id VARCHAR(128) PRIMARY KEY, buyer_id VARCHAR(256) NOT NULL,
        memory_id VARCHAR(128) NOT NULL, action VARCHAR(16) NOT NULL, version INT NOT NULL,
        source_kind VARCHAR(64) NOT NULL, source_ref VARCHAR(256) NOT NULL,
        source_hash CHAR(64) NOT NULL, occurred_at VARCHAR(40) NOT NULL,
        KEY ix_buyer_memory_audit (buyer_id,memory_id,occurred_at,event_id)""",
}


def upgrade():
    for name, fields in TABLES.items():
        op.execute(f"CREATE TABLE IF NOT EXISTS {name} ({fields}) "
                   "ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin")


def downgrade():
    db = op.get_bind()
    tables = [name for name in TABLES if inspect(db).has_table(name)]
    if any(db.exec_driver_sql(f"SELECT 1 FROM {name} LIMIT 1").first() for name in tables):
        raise RuntimeError("买家工作区已有记录，回退前须先处理 MySQL 买家数据")
    for name in reversed(tables):
        op.drop_table(name)
