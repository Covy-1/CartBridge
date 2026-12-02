"""加载随工程发布的内置 Prompt、Skill 与工具权限。"""
from copy import deepcopy
from pathlib import Path
import json

from app.infrastructure.capability_registry import CapabilityError, CapabilityVersionChanged, parse_time, now, validate
from app.infrastructure.prompt_registry import PromptRegistryError, canonical, read_prompt, sha256, toolset_contract


MANIFEST = Path('app/application/assets-manifest.json')
PROMPT = Path('app/application/prompts/cartbridge.yml')


def build_manifest(root):
    contract = toolset_contract(root)
    tools = {name.replace('\\', '/'): digest for name, digest in contract['source_files'].items()}
    permissions = root / 'app/application/agents/permissions.py'
    if not permissions.is_file():
        raise PromptRegistryError('内置工具权限清单缺少权限源码')
    document, yaml_hash = read_prompt(root / PROMPT)
    version = 'p-' + sha256(canonical({'prompts': document, 'toolset': {
        'schema': 1, 'web_search_enabled': False, 'source_files': tools}}))
    skills = []
    for path in sorted((root / 'app/application/skills').glob('*.json')):
        doc = validate(json.loads(path.read_text(encoding='utf-8')))
        if doc['kind'] != 'skill':
            raise CapabilityError('内置 Skill 目录只接受选购 Skill')
        skills.append({'path': path.relative_to(root).as_posix(), 'id': doc['id'], 'version': doc['version'],
                       'allowed_tools': doc['allowed_tools'], 'content_hash': sha256(canonical(doc))})
    return {'schema': 1, 'prompt': {'path': PROMPT.as_posix(), 'version': version, 'yaml_sha256': yaml_hash},
            'skills': skills, 'tool_files': tools}


class BundledAssets:
    def __init__(self, root, *, web_search_enabled=False, pinned_version=''):
        manifest = json.loads((root / MANIFEST).read_text(encoding='utf-8'))
        actual = build_manifest(root)
        if manifest != actual:
            raise PromptRegistryError('内置资产与发布清单的指纹不一致，请重新生成并核对清单')
        document, yaml_hash = read_prompt(root / PROMPT)
        tools = {'schema': 1, 'web_search_enabled': web_search_enabled, 'source_files': actual['tool_files']}
        content = sha256(canonical({'prompts': document, 'toolset': tools}))
        self._release = sha256(canonical(actual))
        self._version = {'version_id': 'p-' + content, 'content_sha256': content, 'yaml_sha256': yaml_hash,
                         'toolset_sha256': sha256(canonical(tools)), 'document': document}
        if pinned_version and pinned_version != self._version['version_id']:
            raise PromptRegistryError('固定 Prompt 版本不属于当前内置发布，请部署对应版本或显式使用旧注册表')
        self._skills = {}
        for entry in actual['skills']:
            doc = validate(json.loads((root / entry['path']).read_text(encoding='utf-8')))
            if doc['id'] in self._skills:
                raise CapabilityError('内置 Skill ID 重复')
            self._skills[doc['id']] = {**doc, 'content_hash': entry['content_hash'],
                                      'reviewer': None, 'state': 'published'}

    def describe(self):
        return {'source': 'bundled', 'deployment_id': 'bundle-' + self._release, 'baseline': self._version['version_id'],
                'candidate': None, 'candidate_bps': 0, 'effective_version': {
                    key: value for key, value in self._version.items() if key != 'document'}}

    async def assign(self, session_id, buyer_id):
        return {**deepcopy(self._version), 'session_id': session_id, 'buyer_id': buyer_id,
                'deployment_id': 'bundle-' + self._release, 'variant': 'bundled'}

    def _active_skills(self):
        return [doc for doc in self._skills.values() if not doc['expires_at'] or parse_time(doc['expires_at']) > now()]

    def version_fingerprint(self):
        return sha256(canonical([(doc['id'], doc['version'], doc['content_hash']) for doc in self._active_skills()]))

    def bind_session(self, session_id, buyer_id):
        return self.version_fingerprint()

    def _check_digest(self, expected):
        if expected is not None and expected != self.version_fingerprint():
            raise CapabilityVersionChanged('本轮绑定的内置 Skill 已变化，请新建主题或选购会话')

    def metadata(self, *, available_tools=None, expected_digest=None):
        self._check_digest(expected_digest)
        keys = ('kind', 'id', 'version', 'title', 'description', 'scope', 'allowed_tools', 'expires_at',
                'content_hash', 'reviewer', 'state')
        return [deepcopy({key: doc[key] for key in keys}) for doc in self._active_skills()
                if available_tools is None or set(doc['allowed_tools']) <= set(available_tools)]

    def load_skill(self, skill_id, version, *, available_tools, expected_digest=None):
        for item in self.metadata(available_tools=available_tools, expected_digest=expected_digest):
            if item['id'] == skill_id and item['version'] == version:
                return {**deepcopy(self._skills[skill_id]), 'authority': 'reference_only'}
        raise CapabilityError('内置 Skill 版本不存在、已过期或依赖工具不可用')

    def lookup_strategies(self, query, scope='shopping', *, limit=3, expected_digest=None):
        self._check_digest(expected_digest)
        return []
