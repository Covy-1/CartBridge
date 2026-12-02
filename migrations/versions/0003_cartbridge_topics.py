"""合并会话主记录和交易结果，建立主题，退役编排诊断事件表。"""
import os
import re

from alembic import op
from sqlalchemy import inspect

revision = "0003_cartbridge_topics"
down_revision = "0002_cartbridge_trade"
branch_labels = None
depends_on = None

RETIRED = ("trade_operations", "session_write_claims", "agui_sessions", "conversation_events")


def upgrade() -> None:
    db = op.get_bind()
    source = db.exec_driver_sql("SELECT DATABASE()").scalar_one()
    present = set(inspect(db).get_table_names()) & set(RETIRED)
    if not present:
        if not inspect(db).has_table("conversation_topics"):
            raise RuntimeError("缺少旧表且主题结构未创建")
        return  # 原子改名已提交时，允许重试 Alembic 版本戳。
    if present != set(RETIRED):
        raise RuntimeError("退役表不完整，请先核对备份和迁移阶段")
    archive = os.environ.get("CARTBRIDGE_LEGACY_ARCHIVE_SCHEMA", "")
    if archive:
        if not re.fullmatch(r"[a-z][a-z0-9_]{0,63}", archive) or archive == source:
            raise RuntimeError("请指定独立的备份库名称")
        if set(inspect(db).get_table_names(schema=archive)) & present:
            raise RuntimeError("备份库中已有同名表，请改用新的备份库")
    elif any(db.exec_driver_sql(f"SELECT 1 FROM {name} LIMIT 1").first() for name in RETIRED):
        raise RuntimeError("退役表中有记录，请指定 CARTBRIDGE_LEGACY_ARCHIVE_SCHEMA")

    owners = """
        SELECT session_id,buyer_id FROM conversation_sessions
        UNION ALL SELECT session_id,owner_id AS buyer_id FROM session_write_claims WHERE owner_id IS NOT NULL
        UNION ALL SELECT session_id,buyer_id FROM agui_sessions
        UNION ALL SELECT session_id,buyer_id FROM agui_runs
    """
    disagreement = db.exec_driver_sql(
        f"SELECT 1 FROM ({owners}) owners GROUP BY session_id HAVING COUNT(DISTINCT buyer_id)>1 LIMIT 1"
    ).first()
    if disagreement:
        raise RuntimeError("旧会话归属记录冲突，请核对后重试")
    if db.exec_driver_sql("""
        SELECT 1 FROM trade_operations o LEFT JOIN trade_confirmations c
        ON o.confirmation_id=c.confirmation_id
        WHERE c.operation_id IS NULL OR c.operation_id<>o.operation_id
        OR c.status<>IF(o.approved,'approved','rejected')
        OR NOT (c.result <=> o.result) OR NOT (c.resolved_at <=> o.resolved_at) LIMIT 1
    """).first():
        raise RuntimeError("确认与操作结果不一致，请核对后重试")

    def add_column(table, name, definition):
        if name not in {column["name"] for column in inspect(db).get_columns(table)}:
            op.execute(f"ALTER TABLE {table} ADD COLUMN {name} {definition}")

    add_column("conversation_sessions", "title", "VARCHAR(255) NOT NULL DEFAULT ''")
    add_column("conversation_sessions", "active_topic_id", "VARCHAR(256) NULL")
    add_column("agui_runs", "topic_id", "VARCHAR(256) NULL")
    op.execute("""
        CREATE TABLE IF NOT EXISTS conversation_topics (
            topic_id VARCHAR(256) NOT NULL,
            session_id VARCHAR(256) NOT NULL,
            title TEXT NOT NULL,
            messages_json LONGTEXT NOT NULL,
            state_json LONGTEXT NOT NULL,
            last_run_id VARCHAR(256),
            updated_at DOUBLE NOT NULL,
            revision INT NOT NULL,
            fence INT NOT NULL,
            PRIMARY KEY (topic_id),
            KEY ix_topics_session (session_id),
            CONSTRAINT fk_topic_conversation FOREIGN KEY(session_id) REFERENCES conversation_sessions(session_id)
                ON DELETE CASCADE
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin
    """)
    op.execute(f"""
        INSERT INTO conversation_sessions(session_id,buyer_id,locale,currency,created_at,last_active_at)
        SELECT owners.session_id,MIN(owners.buyer_id),'zh-CN','CNY',UTC_TIMESTAMP(),UTC_TIMESTAMP()
        FROM ({owners}) owners LEFT JOIN conversation_sessions current_session
        ON current_session.session_id=owners.session_id
        WHERE current_session.session_id IS NULL AND owners.buyer_id<>''
        GROUP BY owners.session_id
    """)
    op.execute("""
        INSERT INTO conversation_topics
            (topic_id,session_id,title,messages_json,state_json,last_run_id,updated_at,revision,fence)
        SELECT s.session_id,s.session_id,COALESCE(a.title,''),COALESCE(a.messages_json,'[]'),
               COALESCE(a.state_json,'{}'),a.last_run_id,COALESCE(a.updated_at,UNIX_TIMESTAMP(s.last_active_at)),
               COALESCE(c.revision,0),COALESCE(c.fence,0)
        FROM conversation_sessions s
        LEFT JOIN agui_sessions a ON a.session_id=s.session_id
        LEFT JOIN session_write_claims c ON c.session_id=s.session_id
        LEFT JOIN conversation_topics current_topic ON current_topic.topic_id=s.session_id
        WHERE current_topic.topic_id IS NULL
    """)
    op.execute("""
        UPDATE conversation_sessions s JOIN agui_sessions a ON s.session_id=a.session_id
        SET s.title=CASE WHEN s.title='' THEN a.title ELSE s.title END,
            s.active_topic_id=COALESCE(s.active_topic_id,s.session_id)
    """)
    op.execute("UPDATE agui_runs SET topic_id=session_id WHERE topic_id IS NULL")
    op.execute("ALTER TABLE agui_runs MODIFY COLUMN topic_id VARCHAR(256) NOT NULL")
    indexes = {index["name"] for index in inspect(db).get_indexes("agui_runs")}
    if "ix_agui_topic_status" not in indexes:
        op.execute("CREATE INDEX ix_agui_topic_status ON agui_runs(topic_id,status)")

    if archive:
        # 归档中的确认 ID 保留，旧归档无权约束活跃库中的交易清理。
        for foreign_key in inspect(db).get_foreign_keys("trade_operations"):
            op.drop_constraint(foreign_key["name"], "trade_operations", type_="foreignkey")
        # 单条 RENAME 保留原表和数据，当前库以外的备份表不参与应用。
        quoted = db.dialect.identifier_preparer.quote
        pairs = ", ".join(f"{quoted(source)}.{quoted(name)} TO {quoted(archive)}.{quoted(name)}" for name in RETIRED)
        op.execute("RENAME TABLE " + pairs)
    else:
        op.execute("DROP TABLE " + ", ".join(RETIRED))


def downgrade() -> None:
    raise RuntimeError("需要发布前备份及切换后记录核对，请勿直接降级")
