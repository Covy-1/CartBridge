import json
from pathlib import Path
from shutil import copytree

import pytest

from app.infrastructure.bundled_assets import BundledAssets, MANIFEST
from app.infrastructure.capability_registry import CapabilityError
from app.infrastructure.prompt_registry import PromptRegistryError


ROOT = Path(__file__).resolve().parents[1]


async def test_package_prompt_and_skill_load_without_a_registry():
    assets = BundledAssets(ROOT)
    assigned = await assets.assign('travel', 'test-buyer')
    assert assigned['version_id'] == assets.describe()['baseline']
    assert assigned['variant'] == 'bundled'
    assert assigned['document']['main_agent']['system_prompt']
    assert await assets.assign('travel', 'test-buyer') == assigned
    assert assets.metadata(available_tools={'product_search_tool'}) == []
    tools = {'product_search_tool', 'category_insight_tool'}
    item = assets.metadata(available_tools=tools)[0]
    assert item['id'] == 'travel-packing' and item['version'] == '1.0.0'
    assert 'body' not in item
    assert assets.load_skill(item['id'], item['version'], available_tools=tools)['authority'] == 'reference_only'
    with pytest.raises(CapabilityError):
        assets.load_skill(item['id'], item['version'], available_tools=[])
    with pytest.raises(PromptRegistryError, match='固定 Prompt'):
        BundledAssets(ROOT, pinned_version='unknown')


def test_modified_manifest_fails_closed(tmp_path):
    copytree(ROOT / 'app', tmp_path / 'app', ignore=lambda path, names: ['__pycache__'] if '__pycache__' in names else [])
    path = tmp_path / MANIFEST
    manifest = json.loads(path.read_text(encoding='utf-8'))
    manifest['skills'][0]['version'] = '9.9.9'
    path.write_text(json.dumps(manifest), encoding='utf-8')
    with pytest.raises(PromptRegistryError, match='发布清单'):
        BundledAssets(tmp_path)
