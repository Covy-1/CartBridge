from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

from fastapi import FastAPI
import httpx

from app.presentation.health import register_health_routes


async def test_health_contracts_keep_optional_fallback_and_hide_internal_errors():
    class BrokenEngine:
        @asynccontextmanager
        async def connect(self):
            raise RuntimeError('private driver details')
            yield

    c = SimpleNamespace(db_engine=None, trade_db_engine=None, task_queue=None,
                        settings=SimpleNamespace(llm_model='test', redis_url='configured', run_executor='api'),
                        cache=SimpleNamespace(enabled=True, ping=AsyncMock(return_value=False)),
                        vector_index=SimpleNamespace(status=AsyncMock(return_value='missing')))
    api = FastAPI()
    register_health_routes(api, lambda: c)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(api), base_url='http://test') as client:
        assert (await client.get('/health/live')).json()['status'] == 'alive'
        assert c.cache.ping.await_count == 0
        assert (await client.get('/health/ready')).status_code == 200
        c.settings.deployment_profile = 'production'
        blocked = await client.get('/health/ready')
        assert blocked.status_code == 503 and blocked.json()['dependencies']['redis'] == 'error'
        c.settings.deployment_profile = 'development'
        report = (await client.get('/health/dependencies')).json()
        assert report['product_index'] == 'missing' and report['redis'] == 'error' and report['execution'] == 'api'
        c.trade_db_engine = BrokenEngine()
        blocked = await client.get('/health/ready')
        assert blocked.status_code == 503 and blocked.json()['dependencies']['trade_database'] == 'error'
        assert 'private driver details' not in blocked.text
        assert (await client.get('/health/live')).status_code == 200
