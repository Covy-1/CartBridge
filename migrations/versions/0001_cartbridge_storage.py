"""CartBridge 第一批库结构。

内联索引与表一同建立，MySQL DDL 隐式提交时也可重试未完成的迁移。
"""
from alembic import op

revision = "0001_cartbridge_storage"
down_revision = None
branch_labels = None
depends_on = None


DDL = (
    """CREATE TABLE IF NOT EXISTS agui_runs (
    journal_sequence BIGINT NOT NULL AUTO_INCREMENT,
    run_id VARCHAR(256) NOT NULL,
    session_id VARCHAR(256) NOT NULL,
    buyer_id VARCHAR(256) NOT NULL,
    fingerprint VARCHAR(64) NOT NULL,
    input_json LONGTEXT NOT NULL,
    projection_json LONGTEXT NOT NULL,
    status VARCHAR(16) NOT NULL,
    owner VARCHAR(128) NOT NULL,
    lease_until DOUBLE NOT NULL,
    last_seq BIGINT NOT NULL DEFAULT '0',
    stop_requested INTEGER NOT NULL DEFAULT '0',
    created_at DOUBLE NOT NULL,
    updated_at DOUBLE NOT NULL,
    PRIMARY KEY (journal_sequence),
    UNIQUE (run_id),
    KEY agui_run_lease (status, lease_until),
    KEY agui_run_session (session_id, status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin""",
    """CREATE TABLE IF NOT EXISTS agui_sessions (
    session_id VARCHAR(256) NOT NULL,
    buyer_id VARCHAR(256) NOT NULL,
    title TEXT NOT NULL,
    messages_json LONGTEXT NOT NULL,
    state_json LONGTEXT NOT NULL,
    last_run_id VARCHAR(256) NOT NULL,
    updated_at DOUBLE NOT NULL,
    PRIMARY KEY (session_id),
    KEY agui_buyer_sessions (buyer_id, updated_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin""",
    """CREATE TABLE IF NOT EXISTS catalog_products (
    product_id VARCHAR(128) NOT NULL,
    position INTEGER NOT NULL,
    title VARCHAR(512) NOT NULL,
    brand VARCHAR(255) NOT NULL,
    category VARCHAR(128) NOT NULL,
    attributes JSON NOT NULL,
    PRIMARY KEY (product_id),
    KEY ix_catalog_products_category (category)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin""",
    """CREATE TABLE IF NOT EXISTS context_evidence (
    ref VARCHAR(36) NOT NULL,
    buyer VARCHAR(256) NOT NULL,
    session VARCHAR(256) NOT NULL,
    kind VARCHAR(32) NOT NULL,
    payload LONGTEXT NOT NULL,
    sha256 VARCHAR(64) NOT NULL,
    created DOUBLE NOT NULL,
    fence BIGINT NOT NULL,
    PRIMARY KEY (ref),
    KEY ix_evidence_scope (buyer, session, fence, created, ref),
    KEY ix_evidence_scope_kind (buyer, session, kind, fence, created)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin""",
    """CREATE TABLE IF NOT EXISTS storage_write_locks (
    name VARCHAR(32) NOT NULL,
    PRIMARY KEY (name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin""",
    """CREATE TABLE IF NOT EXISTS agui_events (
    run_id VARCHAR(256) NOT NULL,
    seq BIGINT NOT NULL,
    event_json LONGTEXT NOT NULL,
    PRIMARY KEY (run_id, seq),
    FOREIGN KEY(run_id) REFERENCES agui_runs (run_id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin""",
    """CREATE TABLE IF NOT EXISTS catalog_skus (
    sku_id VARCHAR(128) NOT NULL,
    product_id VARCHAR(128) NOT NULL,
    position INTEGER NOT NULL,
    spec VARCHAR(512) NOT NULL,
    price_minor BIGINT NOT NULL,
    currency VARCHAR(8) NOT NULL,
    initial_stock INTEGER NOT NULL,
    PRIMARY KEY (sku_id),
    FOREIGN KEY(product_id) REFERENCES catalog_products (product_id) ON DELETE CASCADE,
    KEY ix_catalog_sku_product_position (product_id, position)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin""",
    """CREATE TABLE IF NOT EXISTS conversation_sessions (
    session_id VARCHAR(256) NOT NULL,
    buyer_id VARCHAR(256) NOT NULL,
    locale VARCHAR(16) NOT NULL,
    currency VARCHAR(8) NOT NULL,
    created_at DATETIME NOT NULL DEFAULT now(),
    last_active_at DATETIME NOT NULL DEFAULT now(),
    PRIMARY KEY (session_id),
    KEY ix_conversation_sessions_buyer_id (buyer_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin""",
    """CREATE TABLE IF NOT EXISTS conversation_messages (
    id BIGINT NOT NULL AUTO_INCREMENT,
    session_id VARCHAR(256) NOT NULL,
    turn_index INTEGER NOT NULL,
    buyer_id VARCHAR(256) NOT NULL,
    `role` VARCHAR(16) NOT NULL,
    content LONGTEXT NOT NULL,
    model VARCHAR(64) NOT NULL,
    latency_ms INTEGER NOT NULL,
    created_at DATETIME NOT NULL DEFAULT now(),
    PRIMARY KEY (id),
    KEY ix_conversation_messages_session_id (session_id),
    KEY ix_msg_session_turn (session_id, turn_index)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin""",
    """CREATE TABLE IF NOT EXISTS conversation_events (
    id BIGINT NOT NULL AUTO_INCREMENT,
    session_id VARCHAR(256) NOT NULL,
    type VARCHAR(32) NOT NULL,
    payload JSON NOT NULL,
    occurred_at VARCHAR(40) NOT NULL,
    PRIMARY KEY (id),
    KEY ix_conversation_events_session_id (session_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin""",
    """CREATE TABLE IF NOT EXISTS agent_session_states (
    session_id VARCHAR(256) NOT NULL,
    state_json LONGTEXT NOT NULL,
    updated_at DATETIME NOT NULL DEFAULT now(),
    PRIMARY KEY (session_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin""",
    """CREATE TABLE IF NOT EXISTS session_write_claims (
    session_id VARCHAR(256) NOT NULL,
    owner_id VARCHAR(256),
    revision INTEGER NOT NULL,
    fence INTEGER NOT NULL,
    PRIMARY KEY (session_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin""",
    """CREATE TABLE IF NOT EXISTS task_access_bindings (
    task_id VARCHAR(128) NOT NULL,
    session_id VARCHAR(256) NOT NULL,
    buyer_id VARCHAR(256) NOT NULL,
    PRIMARY KEY (task_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin""",
    """CREATE TABLE IF NOT EXISTS context_checkpoints (
    checkpoint_id VARCHAR(128) NOT NULL,
    session_id VARCHAR(256) NOT NULL,
    buyer_id VARCHAR(256) NOT NULL,
    revision INTEGER NOT NULL,
    payload LONGTEXT NOT NULL,
    PRIMARY KEY (checkpoint_id),
    KEY ix_context_checkpoints_session_id (session_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin""",
    """CREATE TABLE IF NOT EXISTS context_operations (
    operation_id VARCHAR(128) NOT NULL,
    session_id VARCHAR(256) NOT NULL,
    buyer_id VARCHAR(256) NOT NULL,
    request_id VARCHAR(256) NOT NULL,
    expected_revision INTEGER NOT NULL,
    status VARCHAR(32) NOT NULL,
    payload LONGTEXT NOT NULL,
    deadline DOUBLE NOT NULL,
    PRIMARY KEY (operation_id),
    KEY ix_context_operations_session_id (session_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin""",
)


def upgrade() -> None:
    for statement in DDL:
        op.execute(statement)
    op.execute(
        "INSERT INTO storage_write_locks(name) VALUES ('catalog'), ('session'), ('agui') "
        "ON DUPLICATE KEY UPDATE name=storage_write_locks.name"
    )


def downgrade() -> None:
    raise RuntimeError("初始迁移包含业务历史，回退前请备份并恢复到独立数据库")
