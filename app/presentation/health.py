"""分别检查进程存活、接收请求所需的依赖及可降级依赖。"""
import asyncio
import logging

from fastapi.responses import JSONResponse
from sqlalchemy import text

from app.infrastructure.persistence.sql.mysql_transactions import require_schema

logger = logging.getLogger(__name__)


async def probe(name, check):
    try:
        async with asyncio.timeout(2):
            return await check()
    except Exception as error:
        logger.warning("依赖探测失败：%s (%s)", name, type(error).__name__)
        return "error"


async def database_status(engine, *, absent="disabled"):
    if engine is None:
        return absent
    async with engine.connect() as db:
        await db.execute(text("SELECT 1"))
    return engine.url.get_backend_name()


async def configured_mysql(engine):
    if engine is None:
        return "disabled"
    await require_schema(engine)
    return "ok"


async def redis_status(container):
    if not container.cache.enabled:
        return "error" if getattr(container.settings, "redis_url", "") else "disabled"
    return "ok" if await container.cache.ping() else "error"


async def worker_status(container):
    if getattr(container.settings, "run_executor", "api") != "worker":
        return {"status": "disabled", "active": None}
    runtime = getattr(container, "ag_ui_runtime", None)
    return await runtime.worker_status() if runtime else {"status": "unavailable", "active": 0}


async def queue_signals(container, worker):
    runtime = getattr(container, "ag_ui_runtime", None)
    queue = await probe("run_queue", runtime.journal.queue_summary) if runtime else None
    alerts = []
    if worker["status"] not in {"available", "disabled"}:
        alerts.append({"name": "run_worker_unavailable", "status": worker["status"], "scope": "shared_run_queue"})
    oldest = queue.get("oldest_queued_seconds") if isinstance(queue, dict) else None
    threshold = getattr(container.settings, "worker_queue_alert_seconds", 30)
    if oldest is not None and oldest >= threshold:
        alerts.append({"name": "run_queue_wait_seconds", "actual": oldest, "threshold": threshold,
                       "scope": "shared_run_queue"})
    return queue, alerts


async def required_states(container):
    database, trade, mysql, redis, worker = await asyncio.gather(
        probe("database", lambda: database_status(container.db_engine, absent="file")),
        probe("trade", lambda: database_status(getattr(container, "trade_db_engine", None))),
        probe("mysql", lambda: configured_mysql(getattr(container, "mysql_engine", None))),
        probe("redis", lambda: redis_status(container)),
        worker_status(container),
    )
    states = {"database": database, "trade_database": trade, "mysql_database": mysql, "redis": redis,
              "run_worker": worker}
    ready = "error" not in (database, trade, mysql)
    if container.task_queue is not None or getattr(container.settings, "deployment_profile", "") == "production":
        ready = ready and redis == "ok"
    return ready and worker["status"] in {"available", "disabled"}, states


def register_health_routes(api, get_container):
    @api.get("/health/live")
    async def live():
        return {"status": "alive"}

    @api.get("/health/ready")
    async def ready():
        container = get_container()
        ok, states = await required_states(container)
        return JSONResponse({"status": "ready" if ok else "unready", "dependencies": states}, status_code=200 if ok else 503)

    @api.get("/health/dependencies")
    async def dependencies():
        container = get_container()
        ok, states = await required_states(container)

        async def knowledge():
            kb = getattr(container, "knowledge_base", None)
            if kb is None:
                return "disabled"
            store = kb.vector_store
            if not await store.has_collection(kb.collection):
                return "missing"
            return "ok" if (await store.get_client().count(kb.collection, exact=False)).count else "empty"

        async def products():
            index = getattr(container, "vector_index", None)
            return await index.status() if index is not None else "disabled"

        product_status, knowledge_status, signals = await asyncio.gather(
            probe("product_index", products), probe("knowledge", knowledge), queue_signals(container, states["run_worker"]))
        queue, alerts = signals
        return {"ready": ok, **states, "product_index": product_status, "knowledge_index": knowledge_status,
                "execution": getattr(container.settings, "run_executor", "api"), "run_queue": queue, "alerts": alerts}

    @api.get("/health")
    async def health():
        container = get_container()
        ok, states = await required_states(container)
        ok = ok and states["redis"] != "error"  # 兼容旧健康检查口径
        result = {"status": "ok" if ok else "degraded", **states, "model": container.settings.llm_model,
                  "runtime": getattr(container, "runtime", {}), "semantic_cache": container.semantic_cache.enabled,
                  "queue": "enabled" if container.task_queue is not None else "disabled",
                  "execution": getattr(container.settings, "run_executor", "api")}
        registry = getattr(container, "prompt_registry", None)
        if registry is not None:
            description = await probe("prompt_assets", lambda: asyncio.to_thread(registry.describe))
            if isinstance(description, dict):
                result["prompt_registry"] = description
            else:
                result.update(status="degraded", prompt_registry={"status": "unavailable"})
                ok = False
        return JSONResponse(result, status_code=200 if ok else 503)
