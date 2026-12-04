# -*- coding: utf-8 -*-
"""装配容器（Composition Root）

API 进程与 worker 进程共用同一份接线，避免两处各自 new 一套导致行为漂移。
洋葱由内向外装配：infrastructure → application → （presentation 在 server.py）。

所有外部依赖都是可选的，按「不配就降级」设计：
    DATABASE_URL 未配 → SQLite；= "file" → JSON 文件存储
    REDIS_URL    未配 → 无缓存、无队列、无跨进程事件背板
    QUEUE_ENABLED=0  → 关闭 Redis 意图队列，由统一运行层执行。
"""
from __future__ import annotations

import hashlib
import asyncio
import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

from app.application.agents.main_agent import MainAgentFactory, SessionRegistry
from app.application.agents.orchestrator import MainAgentOrchestrator
from app.application.agents.search_agent import SearchAgentFactory
from app.application.agents.trade_agent import TradeAgentFactory
from app.application.harness.assertions import SequencingTracker
from app.application.harness.drift_detector import DriftDetector
from app.application.harness.loop_detector import LoopDetector
from app.application.memory.preference_selector import PreferenceSelector
from app.infrastructure.buyer_skills import BuyerSkillStore
from app.infrastructure.buyer_favorites import BuyerFavoriteStore
from app.infrastructure.persistence.sql.buyer_workspace import BuyerWorkspaceDatabase
from app.infrastructure.persistence.sql.buyer_workspace_import import migrate_buyer_workspace
from app.application.usecases.catalog_search import CatalogSearchUseCase
from app.application.usecases.confirmation_service import ConfirmationService
from app.infrastructure.persistence.sql.trade_store import SqlTradeStore
from app.infrastructure.persistence.sql.mysql_trade_store import MySQLTradeStore, assert_no_legacy_trade
from app.application.usecases.order_usecases import (
    CancelOrderUseCase,
    PlaceOrderUseCase,
    QueryOrderUseCase,
)
from app.domain.queue.ports.task_queue import TaskQueue
from app.infrastructure.cache.cached_embedding_client import CachedEmbeddingClient
from app.infrastructure.cache.redis_cache import RedisCache
from app.infrastructure.persistence.sql.catalog_repository import MySQLProductRepository
from app.infrastructure.persistence.sql.mysql_context_evidence import MySQLContextEvidenceStore
from app.infrastructure.persistence.sql.mysql_transactions import require_schema
from app.infrastructure.worker_presence import WorkerPresence
from app.infrastructure.buyer_admission import BuyerAdmissionLimiter
from app.infrastructure.cache.semantic_cache import SemanticCache
from app.infrastructure.embedding.openai_embedding_client import OpenAIEmbeddingClient
from app.infrastructure.eventbus import TradeEventBus
from app.infrastructure.persistence.in_memory_repositories import (
    InMemoryProductRepository,
)
from app.infrastructure.persistence.json_file_stores import (
    JsonFileConversationStore,
    JsonFilePreferenceStore,
    JsonFileSessionStore,
)
from app.infrastructure.persistence.sql.repositories import (
    SqlConversationStore,
    SqlPreferenceStore,
    SqlSessionStore,
    bootstrap_schema,
    create_engine,
)
from app.infrastructure.queue.redis_stream_queue import (
    RedisEventBackplane,
    RedisStreamTaskQueue,
)
from app.infrastructure.rag.category_knowledge import build_category_knowledge_base
from app.infrastructure.rerank.http_reranker import HttpReranker
from app.infrastructure.resilience import CircuitBreakerRegistry
from app.infrastructure.settings import Settings, load_settings
from app.infrastructure.identity import IdentityPolicy
from app.infrastructure.browser_accounts import BrowserAccounts
from app.infrastructure.prompt_registry import PromptRegistry, toolset_contract
from app.infrastructure.shared_breaker import SharedCircuitBreakerRegistry
from app.infrastructure.throttle import GatewayThrottle
from app.infrastructure.shared_throttle import RedisGatewayThrottle
from app.infrastructure.tracing import setup_tracing, shutdown_tracing
from app.infrastructure.ag_ui_journal import AGUIJournal
from app.infrastructure.queue.archive import QueueArchive
from app.infrastructure.capability_registry import CapabilityRegistry
from app.presentation.ag_ui_runtime import AGUIRuntime
from app.infrastructure.runtime_version import app_source_fingerprint
from app.infrastructure.vector.qdrant_product_index import QdrantProductIndex, embedding_fingerprint

logger = logging.getLogger(__name__)


def _prompt_fingerprint() -> str:
    """提示词文件指纹，用作语义缓存 namespace 的一部分。

    prompt 一改，旧缓存的回复就不再代表当前 Agent 行为，必须作废。
    读不到文件时返回固定值，不因此阻断启动。
    """
    path = Path(__file__).resolve().parent / "application" / "prompts" / "cartbridge.yml"
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()[:8]
    except OSError:
        return "noprompt"


@dataclass
class Container:
    settings: Settings
    bus: TradeEventBus
    orchestrator: MainAgentOrchestrator
    cache: RedisCache
    semantic_cache: SemanticCache
    task_queue: Optional[TaskQueue]
    backplane: Optional[RedisEventBackplane]
    query_order: QueryOrderUseCase
    cancel_order: CancelOrderUseCase
    product_repo: InMemoryProductRepository | MySQLProductRepository
    embedder: Any
    vector_index: QdrantProductIndex
    knowledge_base: Any
    db_engine: Any
    confirmations: Any = None
    trade_store: Any = None
    trade_db_engine: Any = None
    runtime: dict = field(default_factory=dict)
    ag_ui_runtime: Any = None
    session_store: Any = None
    identity_policy: Any = None
    browser_accounts: BrowserAccounts | None = None
    prompt_registry: Any = None
    context_service: Any = None
    mysql_engine: Any = None
    shopping_form_store: Any = None
    favorite_store: BuyerFavoriteStore | None = None
    buyer_workspace_database: BuyerWorkspaceDatabase | None = None
    buyer_admission: BuyerAdmissionLimiter | None = None

    async def startup(self, *, execute_runs: bool | None = None) -> None:
        """校验存储和交易后启动运行协调器。索引发布由独立命令完成。"""
        if self.mysql_engine is not None:
            await require_schema(self.mysql_engine)
            evidence_store = getattr(self.context_service, "evidence", None)
            if isinstance(evidence_store, MySQLContextEvidenceStore):
                await evidence_store.import_legacy(self.settings.data_dir / "context_evidence.db")
            if self.buyer_workspace_database is not None:
                await migrate_buyer_workspace(self.buyer_workspace_database, self.settings.data_dir,
                    self.settings.database_url, check=True)
            if self.shopping_form_store is not None:
                await self.shopping_form_store.import_legacy(
                    self.settings.data_dir / "shopping_forms.db", check=True,
                )
            legacy_db = (
                self.db_engine.url.database if self.db_engine is not None and self.db_engine.dialect.name == "sqlite"
                else None
            )
            for path in {Path(legacy_db or self.settings.data_dir / "cartbridge.db"), self.settings.data_dir / "trade.db"}:
                await asyncio.to_thread(assert_no_legacy_trade, path)
        if self.context_service is not None:
            await self.context_service.startup()
        if self.db_engine is not None and (self.trade_store is None or self.db_engine is not self.trade_db_engine):
            try:
                await bootstrap_schema(self.db_engine)
            except Exception as err:  # noqa: BLE001
                logger.warning("数据库建表失败，持久化能力不可用：%s", err)
        # 交易账本不可降级到内存：持久化失败时拒绝启动，避免返回虚假成功。
        if isinstance(self.trade_store, MySQLTradeStore):
            await self.trade_store.initialize_inventory()
            self.product_repo.bind_inventory(self.trade_store.get_inventory)
        elif self.trade_store is not None:
            await self.trade_store.initialize_inventory(await self.product_repo.list_all())
            self.product_repo.bind_inventory(self.trade_store.get_inventory)
        if isinstance(self.task_queue, RedisStreamTaskQueue):
            try:
                async with asyncio.timeout(2):
                    await self.task_queue.ensure_group()
            except Exception as err:  # noqa: BLE001
                logger.warning("队列消费者组创建失败：%s", err)
        if self.ag_ui_runtime is not None:
            await self.ag_ui_runtime.startup(execute=self.settings.run_executor == "api" if execute_runs is None else execute_runs)

    async def shutdown(self, *, drain_seconds=0) -> None:
        if self.context_service is not None:
            await self.context_service.shutdown()
        if self.ag_ui_runtime is not None:
            await self.ag_ui_runtime.shutdown(drain_seconds=drain_seconds)
        if isinstance(self.session_store, JsonFileSessionStore):
            await self.session_store.close()
        await self.vector_index.close()
        await self.knowledge_base.vector_store.__aexit__(None, None, None)
        await self.cache.close()
        if (self.trade_db_engine is not None and self.trade_db_engine is not self.db_engine
                and self.trade_db_engine is not self.mysql_engine):
            await self.trade_db_engine.dispose()
        if self.db_engine is not None:
            await self.db_engine.dispose()
        if self.mysql_engine is not None:
            await self.mysql_engine.dispose()
        if self.buyer_workspace_database is not None:
            await asyncio.to_thread(self.buyer_workspace_database.close)
        await asyncio.to_thread(shutdown_tracing)


async def build_container() -> Container:
    source_fingerprint = app_source_fingerprint()
    settings = load_settings()
    if settings.run_executor not in {"api", "worker"}:
        raise ValueError("RUN_EXECUTOR 只支持 api 或 worker")
    if settings.run_executor == "worker" and not settings.redis_url:
        raise ValueError("RUN_EXECUTOR=worker 必须配置 REDIS_URL 用于执行 Worker 心跳")
    if settings.worker_queue_alert_seconds < 1:
        raise ValueError("WORKER_QUEUE_ALERT_SECONDS 必须为正数")
    request_limit = settings.buyer_model_requests_per_minute
    if request_limit < 0 or (settings.deployment_profile == "production" and request_limit == 0):
        raise ValueError("正式部署的 BUYER_MODEL_REQUESTS_PER_MINUTE 必须为正数")
    if request_limit and (settings.identity_mode != "hmac" or not settings.redis_url):
        raise ValueError("买家限流需要签名身份和共享 Redis")
    identity_policy = IdentityPolicy.from_settings(settings)
    if settings.browser_accounts_enabled and not (
        identity_policy.mode == "hmac" and identity_policy.browser_origin
        and settings.cartbridge_mysql_url and settings.redis_url
    ):
        raise ValueError("网页账号需要严格身份模式、HTTPS PUBLIC_ORIGIN、MySQL 和 Redis")
    project_root = Path(__file__).resolve().parent.parent
    if settings.prompt_asset_source not in {"auto", "bundled", "registry"}:
        raise ValueError("PROMPT_ASSET_SOURCE 只支持 auto、bundled 或 registry")
    use_bundled = settings.prompt_asset_source == "bundled" or (
        settings.prompt_asset_source == "auto" and bool(settings.cartbridge_mysql_url))
    if use_bundled:
        from app.infrastructure.bundled_assets import BundledAssets
        prompt_registry = await asyncio.to_thread(BundledAssets, project_root,
            web_search_enabled=bool(settings.tavily_api_key), pinned_version=settings.prompt_pin_version)
        capability_registry = prompt_registry
    else:
        prompt_registry = PromptRegistry(settings.data_dir / "prompts" / "registry.sqlite3",
            toolset_contract(project_root, web_search_enabled=bool(settings.tavily_api_key)), pinned_version=settings.prompt_pin_version)
        await asyncio.to_thread(prompt_registry.bootstrap, project_root / "app/application/prompts/cartbridge.yml")
        capability_registry = CapabilityRegistry(settings.data_dir / "capabilities.db")
    setup_tracing(settings)

    # ---- Infrastructure ----
    mysql_engine = create_engine(settings.cartbridge_mysql_url) if settings.cartbridge_mysql_url else None
    if mysql_engine is not None and mysql_engine.dialect.name != "mysql":
        await mysql_engine.dispose()
        raise ValueError("CARTBRIDGE_MYSQL_URL 必须使用 MySQL 异步驱动")
    product_repo = MySQLProductRepository(mysql_engine) if mysql_engine else InMemoryProductRepository()
    bus = TradeEventBus()
    vector_index = QdrantProductIndex(settings, versioned=True)

    cache = RedisCache(settings.redis_url)
    browser_accounts = BrowserAccounts(mysql_engine, cache.client) if settings.browser_accounts_enabled else None
    if browser_accounts is not None and not cache.enabled:
        await mysql_engine.dispose()
        raise RuntimeError("网页账号无法初始化 Redis 客户端")
    dispatch_db = settings.cartbridge_mysql_url or f"sqlite+aiosqlite:///{settings.data_dir / 'ag_ui_runs.db'}"
    buyer_admission = BuyerAdmissionLimiter(cache.client, dispatch_db, request_limit) if request_limit else None
    raw_embedder = OpenAIEmbeddingClient(settings)
    embedder = (
        CachedEmbeddingClient(raw_embedder, cache, embedding_fingerprint(settings))
        if cache.enabled
        else raw_embedder
    )
    semantic_cache = SemanticCache(
        cache,
        embedder,
        threshold=settings.semantic_cache_threshold,
        enabled=settings.semantic_cache_enabled,
        # 模型名 + 提示词指纹入 key：改 prompt 或换模型后旧回复自动失效
        namespace=f"{settings.llm_model}:{_prompt_fingerprint()}",
    )
    knowledge_base = build_category_knowledge_base(settings)

    # 队列与事件背板都依赖 Redis：没有 Redis 就退回单进程直跑
    task_queue: Optional[TaskQueue] = None
    backplane: Optional[RedisEventBackplane] = None
    if cache.enabled and settings.queue_enabled:
        task_queue = RedisStreamTaskQueue(cache.client, QueueArchive(settings.data_dir / "queue_archive.db"))
        backplane = RedisEventBackplane(cache.client)
        # 关键：worker 与 API 是两个进程，不接背板前端收不到 worker 产生的事件
        bus.attach_backplane(backplane)
        logger.info("队列已启用（Redis Stream），事件走跨进程背板")
    else:
        logger.info("队列未启用，意图在当前进程内直接执行")

    # 存储形态
    use_database = settings.database_url != "file"
    db_engine = create_engine(settings.database_url) if use_database else None
    if db_engine is not None:
        preference_store = SqlPreferenceStore(db_engine) if mysql_engine is None else None
        session_store = SqlSessionStore(db_engine)
        conversation_store = SqlConversationStore(db_engine)
        logger.info("持久化形态：%s", db_engine.url.get_backend_name())
    else:
        preference_store = JsonFilePreferenceStore(settings.data_dir) if mysql_engine is None else None
        session_store = JsonFileSessionStore(settings.data_dir)
        conversation_store = JsonFileConversationStore(settings.data_dir)
        logger.info("持久化形态：本地 JSON 文件（DATABASE_URL=file）")
    if mysql_engine is not None:
        session_store = SqlSessionStore(mysql_engine)
        conversation_store = SqlConversationStore(mysql_engine)
        logger.info("商品、会话、压缩证据与网页事件使用 CartBridge MySQL")

    # 旧版 file 订单无法按未知格式自动并账，必须先显式迁移。
    if not use_database or mysql_engine is not None:
        legacy_orders = settings.data_dir / "orders.json"
        if legacy_orders.exists() and legacy_orders.read_text().strip() not in {"", "[]", "{}"}:
            raise RuntimeError("检测到旧 orders.json，请先核对并迁移至交易账本，不能忽略历史订单后启动")
    trade_db_engine = mysql_engine or db_engine or create_engine(f"sqlite+aiosqlite:///{settings.data_dir / 'trade.db'}")
    trade_store = MySQLTradeStore(trade_db_engine) if mysql_engine is not None else SqlTradeStore(trade_db_engine)
    confirmations = ConfirmationService(product_repo, trade_store, bus=bus)

    # 熔断注册表：开 BREAKER_SHARED 且 Redis 可用时跨实例共享，否则进程内
    if settings.breaker_shared and cache.enabled:
        circuit_registry = SharedCircuitBreakerRegistry(
            cache,
            failure_threshold=settings.tool_failure_threshold,
            reset_seconds=settings.tool_circuit_reset_seconds,
        )
        logger.info("熔断状态：Redis 跨实例共享")
    else:
        circuit_registry = CircuitBreakerRegistry(
            failure_threshold=settings.tool_failure_threshold,
            reset_seconds=settings.tool_circuit_reset_seconds,
        )
    # 全进程唯一的网关配额闸门：三个 Agent 工厂共用，否则各限一份等于没限
    throttle = (
        RedisGatewayThrottle(
            cache.client,
            max_concurrency=settings.llm_max_concurrency,
            min_interval_seconds=settings.llm_min_interval_seconds,
            namespace=f"{settings.llm_base_url}\n{settings.llm_model}",
        ) if cache.enabled else GatewayThrottle(
            max_concurrency=settings.llm_max_concurrency,
            min_interval_seconds=settings.llm_min_interval_seconds,
        )
    )
    # 护栏判定器同样全进程唯一：按会话累积状态，需跨 Agent 实例与轮次共享
    sequencing_tracker = SequencingTracker()
    loop_detector = LoopDetector(repeat_threshold=settings.loop_repeat_threshold,
                                 max_calls=settings.tool_calls_per_turn)
    from app.infrastructure.harness_middleware import HarnessToolMiddleware
    tool_harness = HarnessToolMiddleware(sequencing=sequencing_tracker, loop_detector=loop_detector,
                                         bus=bus) if settings.harness_enabled else None
    # 漂移检测默认关：它会改变模型行为（并可选地额外调轻量模型），
    # 必须是显式开启的选择；关时注入 None，主链路零开销
    drift_detector = DriftDetector() if settings.drift_detect_enabled else None

    from app.infrastructure.rerank.factory import create_reranker
    reranker = create_reranker(settings, throttle=throttle, bus=bus)

    # ---- Application ----
    catalog_search = CatalogSearchUseCase(
        product_repo, embedder=embedder, vector_index=vector_index, reranker=reranker,
        hybrid_enabled=settings.hybrid_recall_enabled,
        hybrid_lexical_weight=settings.hybrid_lexical_weight,
        hybrid_vector_weight=settings.hybrid_vector_weight,
        recall_candidates=settings.recall_candidates,
    )
    place_order = PlaceOrderUseCase(confirmations)
    query_order = QueryOrderUseCase(trade_store)
    cancel_order = CancelOrderUseCase(confirmations)

    search_factory = SearchAgentFactory(
        settings, catalog_search, bus, knowledge_base, circuit_registry, throttle,
        evidence_store=MySQLContextEvidenceStore(mysql_engine) if mysql_engine else None,
        harness=tool_harness,
    )
    trade_factory = TradeAgentFactory(
        settings, place_order, query_order, cancel_order, bus, circuit_registry, throttle,
        harness=tool_harness, evidence_store=search_factory.evidence_store,
    )
    # 规范化事实与向量同库提交；默认长期记忆走语义检索。
    from app.infrastructure.semantic_memory import SemanticPreferenceStore, PreferenceDistiller
    from app.infrastructure.llm import create_chat_model
    workspace_database = BuyerWorkspaceDatabase(mysql_engine.url) if mysql_engine is not None else None
    preference_store = SemanticPreferenceStore(
        settings.data_dir / "buyer_memory.db", preference_store,
        PreferenceDistiller(create_chat_model(settings, stream=False, throttle=throttle, bus=bus)),
        embedder, settings.embedding_model + ":" + str(settings.embedding_dim),
        database=workspace_database,
    )
    preference_selector = preference_store
    from app.infrastructure.shopping_forms import ShoppingFormStore
    from app.infrastructure.persistence.sql.shopping_forms import MySQLShoppingFormStore

    form_store = (MySQLShoppingFormStore(mysql_engine) if mysql_engine is not None
                  else ShoppingFormStore(settings.data_dir / "shopping_forms.db"))
    main_factory = MainAgentFactory(
        settings, search_factory, trade_factory, bus, preference_store, circuit_registry, throttle,
        sequencing=sequencing_tracker,
        loop_detector=loop_detector,
        preference_selector=preference_selector,
        capability_registry=capability_registry,
        buyer_skill_store=BuyerSkillStore(settings.data_dir / "buyer_skills.db", database=workspace_database),
        shopping_form_store=form_store,
    )
    sessions = SessionRegistry(main_factory, session_store, enforce_owner=settings.session_owner_binding, prompt_registry=prompt_registry)
    orchestrator = MainAgentOrchestrator(
        sessions, bus, preference_store, conversation_store, semantic_cache,
        output_guard_enabled=settings.output_guard_enabled,
        loop_detector=loop_detector,
        token_budget_total=settings.token_budget_total,
        drift_detector=drift_detector,
        preference_selector=preference_selector,
        preference_top_k=settings.preference_top_k,
        session_lease_factory=task_queue.session_lease if task_queue is not None else None,
        evidence_store=search_factory.evidence_store,
        trade_state_provider=confirmations.agent_state,
    )

    from app.application.agents.context_service import ContextService
    return Container(
        settings=settings,
        bus=bus,
        orchestrator=orchestrator,
        context_service=ContextService(orchestrator, session_store, search_factory.evidence_store, confirmations, settings),
        cache=cache,
        semantic_cache=semantic_cache,
        task_queue=task_queue,
        backplane=backplane,
        query_order=query_order,
        cancel_order=cancel_order,
        product_repo=product_repo,
        embedder=embedder,
        vector_index=vector_index,
        knowledge_base=knowledge_base,
        db_engine=db_engine,
        confirmations=confirmations,
        trade_store=trade_store,
        trade_db_engine=trade_db_engine,
        runtime={"app_source_sha256": source_fingerprint, "product_index_collection": vector_index.collection_name},
        ag_ui_runtime=AGUIRuntime(
            AGUIJournal(settings.data_dir / "ag_ui_runs.db", mysql_engine=mysql_engine),
            orchestrator, confirmations, durable=True, concurrency=settings.worker_concurrency,
            worker_presence=WorkerPresence(cache.client, dispatch_db) if settings.run_executor == "worker" else None,
            buyer_admission=buyer_admission,
        ),
        session_store=session_store,
        identity_policy=identity_policy,
        browser_accounts=browser_accounts,
        prompt_registry=prompt_registry,
        mysql_engine=mysql_engine,
        shopping_form_store=form_store,
        favorite_store=BuyerFavoriteStore(settings.data_dir / "buyer_favorites.db", database=workspace_database),
        buyer_workspace_database=workspace_database,
        buyer_admission=buyer_admission,
    )
