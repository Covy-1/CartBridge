"""根据受版本管理的 Prompt、Skill 和工具源码生成发布清单。"""
import argparse
import json
from pathlib import Path

from app.infrastructure.bundled_assets import MANIFEST, build_manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true')
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    path = root / MANIFEST
    manifest = build_manifest(root)
    if args.check:
        if json.loads(path.read_text(encoding='utf-8')) != manifest:
            raise SystemExit('内置资产清单不一致')
    else:
        path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2, sort_keys=True) + '\n', encoding='utf-8', newline='\n')


if __name__ == '__main__':
    main()
