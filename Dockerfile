# syntax=docker/dockerfile:1
# ---- 构建阶段：uv 安装依赖到独立虚拟环境 ----
FROM python:3.11-slim AS builder

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy

# 先装依赖（利用层缓存），再拷源码
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project --no-dev

COPY app ./app

# ---- 运行阶段：slim 运行时，仅带 venv 与源码 ----
FROM python:3.11-slim

WORKDIR /app
ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1

COPY --from=builder /app/.venv /app/.venv
COPY app ./app
# 品类知识文档由独立同步命令发布。
COPY examples/knowledge ./knowledge
COPY alembic.ini ./
COPY migrations ./migrations
COPY scripts/init_cartbridge_storage.py ./scripts/init_cartbridge_storage.py
COPY scripts/import_catalog.py ./scripts/import_catalog.py
COPY scripts/build_product_index.py ./scripts/build_product_index.py
COPY scripts/sync_category_knowledge.py ./scripts/sync_category_knowledge.py
COPY scripts/issue_identity_token.py ./scripts/issue_identity_token.py
# 样例放在数据卷之外，由运行者显式导入。
COPY examples/catalog.sample.jsonl ./examples/catalog.sample.jsonl

# 运行时数据目录（会话/偏好；向量库走 QDRANT_URL 指向 qdrant 服务）
RUN mkdir -p /app/data
ENV DATA_DIR=/app/data

EXPOSE 8000
CMD ["uvicorn", "app.presentation.server:app", "--host", "0.0.0.0", "--port", "8000"]
