from unittest.mock import AsyncMock

from ag_ui.core import RunAgentInput
import pytest

from app.infrastructure.ag_ui_journal import AGUIJournal, JournalNotFound
from app.infrastructure.buyer_admission import BuyerAdmissionError, BuyerAdmissionLimiter
from app.presentation.ag_ui import parse_intent
from app.presentation.ag_ui_runtime import AGUIRuntime
from tests.test_ag_ui_journal import body


async def test_account_limits_hash_keys_and_fail_closed_when_redis_is_down():
    redis = AsyncMock()
    limit = BuyerAdmissionLimiter(redis, "mysql+aiomysql://test:secret@database:3306/test", 12)
    redis.eval.return_value = 48
    with pytest.raises(BuyerAdmissionError) as throttled:
        await limit.check("synthetic-buyer", "run:synthetic-run")
    assert (throttled.value.status, throttled.value.retry_after) == (429, 48)
    _, key_count, key, quota, operation = redis.eval.await_args.args
    assert (key_count, quota) == (1, 12)
    assert "synthetic-buyer" not in key and "secret" not in key
    assert len(operation) == 64
    redis.eval.side_effect = ConnectionError
    with pytest.raises(BuyerAdmissionError) as unavailable:
        await limit.check("synthetic-buyer")
    assert (unavailable.value.status, unavailable.value.retry_after) == (503, 3)


@pytest.mark.parametrize("status", [429, 503])
async def test_admission_denial_preserves_persisted_retry_without_creating_sessions(tmp_path, status):
    limiter = AsyncMock()
    journal = AGUIJournal(tmp_path / "admission.db")
    runtime = AGUIRuntime(journal, None, durable=True, buyer_admission=limiter)
    existing = RunAgentInput.model_validate(body())
    binder = AsyncMock()
    original = await runtime.start(existing, parse_intent(existing), bind_session=binder)
    binder.assert_awaited_once_with(create=True)
    binder.reset_mock()
    limiter.check.side_effect = BuyerAdmissionError(status, "限流测试", 60)
    retry = await runtime.start(existing, parse_intent(existing), bind_session=binder)
    assert retry["runId"] == original["runId"]
    binder.assert_awaited_once_with(create=False)
    binder.reset_mock()
    novel = RunAgentInput.model_validate(body(run="new-run", session="new-session"))
    with pytest.raises(BuyerAdmissionError) as rejected:
        await runtime.start(novel, parse_intent(novel), bind_session=binder)
    assert rejected.value.status == status
    binder.assert_not_awaited()
    with pytest.raises(JournalNotFound):
        await journal.run("new-run", "b1")
