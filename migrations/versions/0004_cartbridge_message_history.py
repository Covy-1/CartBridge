"""保留旧记录，从网页运行投影按稳定消息 ID 回填权威消息表。"""
from hashlib import sha256
import json

from alembic import op
from sqlalchemy import inspect

revision = "0004_cartbridge_message_history"
down_revision = "0003_cartbridge_topics"
branch_labels = None
depends_on = None


def upgrade():
    db = op.get_bind()
    columns = {column["name"] for column in inspect(db).get_columns("conversation_messages")}
    if "message_id" not in columns:
        op.execute("""ALTER TABLE conversation_messages
            ADD COLUMN message_id TEXT NULL,
            ADD COLUMN message_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
            ADD UNIQUE KEY ux_message_scope_key (session_id, message_key)""")
    # 分页的游标是已持久化的到达顺序。继续使用旧表，不覆盖没有稳定 ID 的旧行。
    cursor = 0
    while True:
        rows = db.exec_driver_sql("""
            SELECT journal_sequence,topic_id,buyer_id,projection_json,updated_at FROM agui_runs
            WHERE journal_sequence > %s ORDER BY journal_sequence LIMIT 100
        """, (cursor,)).mappings().all()
        if not rows:
            break
        for row in rows:
            cursor = row["journal_sequence"]
            current_index = db.exec_driver_sql("""SELECT COALESCE(MAX(turn_index),0)
                FROM conversation_messages WHERE session_id=%s""", (row["topic_id"],)).scalar_one()
            for message in json.loads(row["projection_json"])["messages"]:
                if message["role"] not in {"user", "assistant"} or not isinstance(message.get("content"), str):
                    continue
                identifier = message["id"]
                current_index += 1
                db.exec_driver_sql("""
                    INSERT INTO conversation_messages
                    (session_id,buyer_id,turn_index,`role`,content,model,latency_ms,message_id,message_key,created_at)
                    VALUES (%s,%s,%s,%s,%s,'',0,%s,%s,FROM_UNIXTIME(%s)) AS incoming
                    ON DUPLICATE KEY UPDATE content=incoming.content
                """, (row["topic_id"], row["buyer_id"], current_index,
                      "buyer" if message["role"] == "user" else "agent", message["content"], identifier,
                      sha256(identifier.encode()).hexdigest(), row["updated_at"]))


def downgrade():
    raise RuntimeError("保留权威消息与历史记录，回退时使用兼容代码和数据库快照")
