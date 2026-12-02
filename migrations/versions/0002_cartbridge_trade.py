"""在现有 CartBridge MySQL 中建立交易台账，商品原表保持原结构。"""
from alembic import op

revision = "0002_cartbridge_trade"
down_revision = "0001_cartbridge_storage"
branch_labels = None
depends_on = None


DDL = (
    """CREATE TABLE IF NOT EXISTS trade_sku_stock (
        sku_id VARCHAR(128) NOT NULL,
        stock BIGINT NOT NULL,
        PRIMARY KEY (sku_id),
        FOREIGN KEY (sku_id) REFERENCES catalog_skus(sku_id),
        CONSTRAINT ck_trade_sku_stock_nonnegative CHECK (stock >= 0)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin""",
    """CREATE TABLE IF NOT EXISTS orders (
        order_id VARCHAR(32) NOT NULL,
        buyer_id VARCHAR(64) NOT NULL,
        status VARCHAR(16) NOT NULL,
        currency VARCHAR(8) NOT NULL,
        total_amount_minor BIGINT NOT NULL,
        shipping_address_json JSON NOT NULL,
        created_at DATETIME(6) NOT NULL,
        confirmed_at DATETIME(6),
        cancelled_at DATETIME(6),
        cancel_reason VARCHAR(255),
        PRIMARY KEY (order_id),
        KEY ix_orders_buyer_created (buyer_id, created_at, order_id)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin""",
    """CREATE TABLE IF NOT EXISTS order_items (
        id BIGINT NOT NULL AUTO_INCREMENT,
        order_id VARCHAR(32) NOT NULL,
        product_id VARCHAR(64) NOT NULL,
        sku_id VARCHAR(64) NOT NULL,
        title VARCHAR(255) NOT NULL,
        unit_price_minor BIGINT NOT NULL,
        currency VARCHAR(8) NOT NULL,
        quantity BIGINT NOT NULL,
        PRIMARY KEY (id),
        FOREIGN KEY (order_id) REFERENCES orders(order_id),
        KEY ix_order_items_order_id (order_id)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin""",
    """CREATE TABLE IF NOT EXISTS trade_confirmations (
        confirmation_id VARCHAR(32) NOT NULL,
        operation_id VARCHAR(128) NOT NULL,
        buyer_id VARCHAR(64) NOT NULL,
        session_id VARCHAR(64) NOT NULL,
        action VARCHAR(16) NOT NULL,
        request_hash VARCHAR(64) NOT NULL,
        payload JSON NOT NULL,
        snapshot_hash VARCHAR(64) NOT NULL,
        expires_at VARCHAR(40) NOT NULL,
        status VARCHAR(16) NOT NULL,
        result JSON,
        created_at VARCHAR(40) NOT NULL,
        resolved_at VARCHAR(40),
        PRIMARY KEY (confirmation_id),
        UNIQUE (operation_id),
        KEY ix_trade_confirmation_owner (buyer_id, session_id, created_at),
        CONSTRAINT ck_trade_decision CHECK (status IN ('pending', 'approved', 'rejected'))
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin""",
    """CREATE TABLE IF NOT EXISTS trade_operations (
        operation_id VARCHAR(128) NOT NULL,
        confirmation_id VARCHAR(32) NOT NULL,
        approved BOOLEAN NOT NULL,
        result JSON,
        resolved_at VARCHAR(40) NOT NULL,
        PRIMARY KEY (operation_id),
        UNIQUE (confirmation_id),
        FOREIGN KEY (confirmation_id) REFERENCES trade_confirmations(confirmation_id)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin""",
)


def upgrade() -> None:
    for statement in DDL:
        op.execute(statement)
    op.execute("""
        INSERT INTO trade_sku_stock (sku_id, stock)
        SELECT c.sku_id, c.initial_stock FROM catalog_skus AS c
        LEFT JOIN trade_sku_stock AS t ON t.sku_id = c.sku_id
        WHERE t.sku_id IS NULL ORDER BY c.sku_id
    """)


def downgrade() -> None:
    raise RuntimeError("迁移包含交易及实时库存，请先核对备份和新记录再人工回切")
