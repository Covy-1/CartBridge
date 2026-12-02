"""更新或核对 Qdrant 的品类知识索引。API 与 worker 启动时不会同步。"""
import argparse
import asyncio
import json
from pathlib import Path

from app.infrastructure.rag.category_knowledge import build_category_knowledge_base, sync_category_knowledge
from app.infrastructure.settings import load_settings


async def run(directory, check):
    knowledge = build_category_knowledge_base(load_settings(require_chat_key=False))
    try:
        return await sync_category_knowledge(knowledge, directory, check=check)
    finally:
        await knowledge.vector_store.__aexit__(None, None, None)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--knowledge-dir", type=Path)
    parser.add_argument("--check", action="store_true", help="只读检查文档和指纹")
    args = parser.parse_args()
    try:
        result = asyncio.run(run(args.knowledge_dir, args.check))
    except Exception as error:
        print(json.dumps({"status": "error", "error_type": type(error).__name__}, ensure_ascii=False))
        raise SystemExit(1) from None
    print(json.dumps(result, ensure_ascii=False))
    if result["status"] != "current":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
