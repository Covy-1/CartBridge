"""同库不同运行实例验证领取、取消、游标与执行边界。"""
import asyncio
import os
from types import SimpleNamespace

from ag_ui.core import RunAgentInput
import httpx
import pytest

from app.infrastructure.ag_ui_journal import AGUIJournal, JournalLeaseLost
from app.infrastructure.eventbus import TradeEventBus
from app.infrastructure.persistence.sql.repositories import SqlSessionStore, create_engine
from app.presentation import server
from app.presentation.ag_ui import parse_intent
from app.presentation.ag_ui_runtime import AGUIRuntime
from tests.test_ag_ui_journal import ControlledOrchestrator, body, frames, wait_status


@pytest.fixture(params=['sqlite', 'mysql'])
async def shared_runtime(request, tmp_path, monkeypatch):
    if request.param == 'mysql' and os.environ.get('CARTBRIDGE_VERIFY_STORAGE') != '1':
        pytest.skip('真实 MySQL 由发布验收命令提供临时库')
    engines = [create_engine(os.environ['CARTBRIDGE_MYSQL_URL']) for _ in range(3)] if request.param == 'mysql' else []
    path = tmp_path / 'runs.db'
    journals = [AGUIJournal(path, mysql_engine=engines[i] if engines else None) for i in range(3)]
    api_agent, agent_a, agent_b = [ControlledOrchestrator(block=True) for _ in journals]
    api, worker_a, worker_b = [AGUIRuntime(journal, agent, durable=True, poll_seconds=0.025,
                                            lease_seconds=2, heartbeat_seconds=0.03, recovery_seconds=0.03)
                                 for journal, agent in zip(journals, (api_agent, agent_a, agent_b))]
    store = SqlSessionStore(engines[0]) if engines else None

    async def start():
        await api.startup(execute=False)

    c = SimpleNamespace(ag_ui_runtime=api, orchestrator=api_agent, confirmations=None, session_store=store,
                        task_queue=None, bus=TradeEventBus(), backplane=None, startup=start, shutdown=api.shutdown,
                        settings=SimpleNamespace(queue_wait_seconds=3))

    async def build():
        return c

    monkeypatch.setattr(server, 'build_container', build)
    app = server.build_app()
    try:
        async with app.router.lifespan_context(app), httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url='http://test') as http:
            yield http, api, worker_a, worker_b, store, request.param
    finally:
        await worker_a.shutdown()
        await worker_b.shutdown()
        for engine in engines:
            await engine.dispose()


async def test_rest_retry_uses_web_journal_and_expired_claim_is_delivered_once(shared_runtime):
    client, api, first, second, _, backend = shared_runtime
    submission = {'buyer_id': 'b1', 'request_id': f'dispatch-retry-{backend}', 'raw_query': '合成检索请求'}
    response = await client.post('/commerce/intents/async', json=submission)
    assert response.status_code == 200, response.text
    task = response.json()
    assert task['state'] == 'queued'
    run_id, session = task['task_id'], task['shopping_session_id']
    duplicate = await client.post('/commerce/intents/async', json=submission)
    assert duplicate.json() == task
    assert (await client.post('/commerce/intents/async', json={**submission, 'raw_query': '不同请求'})).status_code == 409
    assert (await client.post('/commerce/ag-ui/run', json=body(run='web-conflict', session=session))).status_code == 409
    assert (await client.get(f'/commerce/tasks/{run_id}', params={'buyer_id': 'unrelated'})).status_code == 403
    abandoned = await first.journal.claim_next('candidate-crashed-before-activation', 0.03)
    assert abandoned['runId'] == run_id
    await asyncio.sleep(0.06)
    assert not await first.journal.activate(run_id, 'candidate-crashed-before-activation', 2)

    await asyncio.gather(first.startup(), second.startup())
    await wait_status(api.journal, run_id, 'running')
    for worker in (first, second):
        worker.orchestrator.release.set()
    retried = await client.post('/commerce/intents', json=submission)
    assert retried.status_code == 200 and retried.json()['task_id'] == run_id and retried.json()['state'] == 'done'
    assert first.orchestrator.calls + second.orchestrator.calls == 1 and api.orchestrator.calls == 0
    response = await client.get(f'/commerce/ag-ui/runs/{run_id}/events', params={'buyer_id': 'b1'})
    all_events = frames(response.text)
    assert sum(event['type'] == 'RUN_STARTED' for _, event in all_events) == 1
    assert all_events[-1][1]['type'] == 'RUN_FINISHED'
    response = await client.get(f'/commerce/ag-ui/runs/{run_id}/events', params={'buyer_id': 'b1'},
                                headers={'Last-Event-ID': all_events[-2][0]})
    assert frames(response.text) == all_events[-1:]
    assert (await client.post(f'/commerce/tasks/{run_id}/cancel', params={'buyer_id': 'b1'})).json()['state'] == 'done'
    print(f'{backend}: abandoned claim reclaimed, 2 workers/1 execution, REST and SSE share terminal cursor')


async def test_cancel_and_expired_active_owner_do_not_replay(shared_runtime):
    client, api, first, second, store, backend = shared_runtime
    session = f'cancel-queue-{backend}'
    submission = {'buyer_id': 'b1', 'shopping_session_id': session, 'request_id': 'cancel', 'raw_query': '合成取消任务'}
    queued = (await client.post('/commerce/intents/async', json=submission)).json()['task_id']
    stopped = await client.post(f'/commerce/tasks/{queued}/cancel', params={'buyer_id': 'b1'})
    assert stopped.json()['state'] == 'cancelled'
    assert await first.journal.claim_next('should-not-run', 2) is None

    running_id = f'cancel-running-{backend}'
    request = RunAgentInput.model_validate(body(run=running_id, session=session))
    await api.start(request, parse_intent(request))
    await first.startup()
    await asyncio.wait_for(first.orchestrator.entered.wait(), 2)
    await client.post(f'/commerce/tasks/{running_id}/cancel', params={'buyer_id': 'b1'})
    await wait_status(api.journal, running_id, 'stopped')
    await first.shutdown()

    interrupted_id, interrupted_session = f'crashed-{backend}', f'crashed-session-{backend}'
    if store is not None:
        await store.assert_owner(interrupted_session, 'b1', create=True)
    await api.journal.reserve(body(run=interrupted_id, session=interrupted_session), 'b1', '', queued=True)
    claim = await first.journal.claim_next('crashed-in-flight', 1)
    assert claim['runId'] == interrupted_id and await first.journal.activate(interrupted_id, 'crashed-in-flight', 0.2)
    await first.journal.append(interrupted_id, 'crashed-in-flight', [
        {'type': 'RUN_STARTED', 'threadId': interrupted_session, 'runId': interrupted_id},
        {'type': 'TEXT_MESSAGE_START', 'messageId': 'partial'},
        {'type': 'TEXT_MESSAGE_CONTENT', 'messageId': 'partial', 'delta': '已持久化进度'},
    ])
    await asyncio.sleep(0.24)
    assert await second.journal.claim_next('other-worker', 2) is None
    await wait_status(api.journal, interrupted_id, 'interrupted')
    assert (await api.journal.run(interrupted_id, 'b1'))['messages'][-1]['content'] == '已持久化进度'
    assert (await client.get(f'/commerce/tasks/{interrupted_id}', params={'buyer_id': 'b1'})).json()['state'] == 'interrupted'
    with pytest.raises(JournalLeaseLost):
        await first.journal.append(interrupted_id, 'crashed-in-flight', [{'type': 'RUN_FINISHED'}])
    print(f'{backend}: cancelled before/after start, expired active owner fenced without replay')
