"""CartBridge MySQL 商品、库存和运行日志表结构。"""
from sqlalchemy import (
    BigInteger, CheckConstraint, ForeignKey, Index, Integer, JSON, String, Text,
)
from sqlalchemy.dialects.mysql import DOUBLE, LONGTEXT
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class CartBridgeBase(DeclarativeBase):
    pass


class StorageLockRow(CartBridgeBase):
    __tablename__ = "storage_write_locks"

    name: Mapped[str] = mapped_column(String(32), primary_key=True)


class CatalogProductRow(CartBridgeBase):
    __tablename__ = "catalog_products"

    product_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    position: Mapped[int] = mapped_column(Integer)
    title: Mapped[str] = mapped_column(String(512))
    brand: Mapped[str] = mapped_column(String(255))
    category: Mapped[str] = mapped_column(String(128), index=True)
    attributes: Mapped[dict] = mapped_column(JSON)


class CatalogSkuRow(CartBridgeBase):
    __tablename__ = "catalog_skus"
    __table_args__ = (Index("ix_catalog_sku_product_position", "product_id", "position"),)

    sku_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    product_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("catalog_products.product_id", ondelete="CASCADE"),
    )
    position: Mapped[int] = mapped_column(Integer)
    spec: Mapped[str] = mapped_column(String(512))
    price_minor: Mapped[int] = mapped_column(BigInteger)
    currency: Mapped[str] = mapped_column(String(8))
    initial_stock: Mapped[int] = mapped_column(Integer)


class TradeSkuStockRow(CartBridgeBase):
    __tablename__ = "trade_sku_stock"
    __table_args__ = (CheckConstraint("stock >= 0", name="ck_trade_sku_stock_nonnegative"),)

    sku_id: Mapped[str] = mapped_column(ForeignKey("catalog_skus.sku_id"), primary_key=True)
    stock: Mapped[int] = mapped_column(BigInteger)


class ContextEvidenceRow(CartBridgeBase):
    __tablename__ = "context_evidence"
    __table_args__ = (
        Index("ix_evidence_scope", "buyer", "session", "fence", "created", "ref"),
        Index("ix_evidence_scope_kind", "buyer", "session", "kind", "fence", "created"),
    )

    ref: Mapped[str] = mapped_column(String(36), primary_key=True)
    buyer: Mapped[str] = mapped_column(String(256))
    session: Mapped[str] = mapped_column(String(256))
    kind: Mapped[str] = mapped_column(String(32))
    payload: Mapped[str] = mapped_column(LONGTEXT)
    sha256: Mapped[str] = mapped_column(String(64))
    created: Mapped[float] = mapped_column(DOUBLE)
    fence: Mapped[int] = mapped_column(BigInteger, default=0)


class ConversationTopicRow(CartBridgeBase):
    __tablename__ = "conversation_topics"
    __table_args__ = (Index("ix_topics_session", "session_id"),)

    topic_id: Mapped[str] = mapped_column(String(256), primary_key=True)
    session_id: Mapped[str] = mapped_column(String(256))
    title: Mapped[str] = mapped_column(Text)
    messages_json: Mapped[str] = mapped_column(LONGTEXT)
    state_json: Mapped[str] = mapped_column(LONGTEXT)
    last_run_id: Mapped[str | None] = mapped_column(String(256))
    updated_at: Mapped[float] = mapped_column(DOUBLE)
    revision: Mapped[int] = mapped_column(Integer, default=0)
    fence: Mapped[int] = mapped_column(Integer, default=0)


class AGUIRunRow(CartBridgeBase):
    __tablename__ = "agui_runs"
    __table_args__ = (
        Index("agui_run_session", "session_id", "status"),
        Index("agui_run_lease", "status", "lease_until"),
    )

    journal_sequence: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(String(256), unique=True)
    session_id: Mapped[str] = mapped_column(String(256))
    topic_id: Mapped[str] = mapped_column(String(256))
    buyer_id: Mapped[str] = mapped_column(String(256))
    fingerprint: Mapped[str] = mapped_column(String(64))
    input_json: Mapped[str] = mapped_column(LONGTEXT)
    projection_json: Mapped[str] = mapped_column(LONGTEXT)
    status: Mapped[str] = mapped_column(String(16))
    owner: Mapped[str] = mapped_column(String(128))
    lease_until: Mapped[float] = mapped_column(DOUBLE)
    last_seq: Mapped[int] = mapped_column(BigInteger, server_default="0")
    stop_requested: Mapped[int] = mapped_column(Integer, server_default="0")
    created_at: Mapped[float] = mapped_column(DOUBLE)
    updated_at: Mapped[float] = mapped_column(DOUBLE)


class AGUIEventRow(CartBridgeBase):
    __tablename__ = "agui_events"

    run_id: Mapped[str] = mapped_column(
        String(256), ForeignKey("agui_runs.run_id", ondelete="CASCADE"), primary_key=True,
    )
    seq: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    event_json: Mapped[str] = mapped_column(LONGTEXT)
