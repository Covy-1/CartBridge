"""为主题的消息游标与商品批次游标建立索引，不增加表。"""
from alembic import op
from sqlalchemy import inspect

revision = "0005_cartbridge_history_indexes"
down_revision = "0004_cartbridge_message_history"
branch_labels = None
depends_on = None

INDEXES = (
    ("conversation_messages", "ix_cartbridge_message_page", ["session_id", "buyer_id", "id"]),
    ("agui_runs", "ix_cartbridge_topic_run_page", ["topic_id", "buyer_id", "journal_sequence"]),
)


def upgrade():
    inspector = inspect(op.get_bind())
    for table, name, columns in INDEXES:
        if name not in {index["name"] for index in inspector.get_indexes(table)}:
            op.create_index(name, table, columns)


def downgrade():
    inspector = inspect(op.get_bind())
    for table, name, _ in reversed(INDEXES):
        if name in {index["name"] for index in inspector.get_indexes(table)}:
            op.drop_index(name, table_name=table)
