# -*- coding: utf-8 -*-
"""settings

从启动环境与仓库外的配置文件读取运行配置。

向量索引、缓存与重排服务按配置启用。
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

from app.infrastructure.environment import load_environment
from app.infrastructure.langfuse_config import LangfuseConfig

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent

load_environment()


@dataclass(frozen=True)
class Settings:
    llm_base_url: str
    llm_api_key: str = field(repr=False)
    llm_model: str
    port: int
    log_level: str
    # ---- 检索升级（模块一）----
    embedding_base_url: str
    embedding_api_key: str = field(repr=False)
    embedding_model: str
    embedding_dim: int  # 知识库建库需显式维度
    qdrant_url: str  # 空 = qdrant-client 本地嵌入模式（DATA_DIR/qdrant）
    qdrant_collection: str
    reranker_base_url: str  # 空 = 降级为按向量分排序
    reranker_model: str
    tavily_api_key: str = field(repr=False)  # 空 = 不注册 web_search_tool
    # ---- 可观测（模块四）----
    otlp_endpoint: str  # 空 = 不启用 TracingMiddleware
    # ---- 数据目录----
    data_dir: Path
    # ---- 品类知识库 ----
    category_kb_collection: str
    # ---- Context 工程 ----
    context_size: int  # 模型上下文窗口，压缩阈值按此比例计算
    tool_result_limit: int  # 单个工具结果 token 上限（AgentScope 2.0.8 口径）
    reply_token_budget: int  # 0 = 不启用 Token 预算护栏
    # ---- 工具韧性 ----
    tool_failure_threshold: int  # 连续失败达阈值后熔断
    tool_circuit_reset_seconds: float  # 熔断后多久转半开探测
    # ---- 前端 ----
    cors_origins: list[str]
    # ---- 模型回退与网关配额闸门 ----
    llm_fallback_model: str = ""  # 空 = 不回退，重试用尽直接报错
    llm_max_concurrency: int = 2  # 同时在飞的模型请求上限
    llm_min_interval_seconds: float = 1.0  # 相邻请求起跑最小间隔，治速率爬升过快
    llm_max_retries: int = 2  # 瞬时故障重试次数（指数退避）
    # ---- 存储 ----
    # 本地开发默认使用 SQLite。
    # 正式 MySQL 使用 CARTBRIDGE_MYSQL_URL。
    # DATABASE_URL=file 时使用文件存储适配器。
    context_strategy: str = "legacy"
    context_pruning_timing: str = "after_use"
    context_product_tokens: int = 6000
    context_target_tokens: int = 48000
    database_url: str = ""
    cartbridge_mysql_url: str = field(default="", repr=False)
    # ---- Redis 缓存 ----
    redis_url: str = field(default="", repr=False)  # 空 = 全部缓存能力关闭
    semantic_cache_enabled: bool = True  # Redis 可用时是否开启语义缓存
    semantic_cache_threshold: float = 0.95  # 余弦相似度阈值，调低会提高答非所问风险
    # ---- 队列削峰 ----
    queue_enabled: bool = True  # 需同时配上 REDIS_URL 才生效；否则意图在 API 进程内直跑
    queue_wait_seconds: float = 300.0  # 同步接口等待队列结果的上限
    run_executor: str = "api"  # 持久运行由 API 或独立 worker 领取
    worker_queue_alert_seconds: int = 30
    worker_concurrency: int = 2  # 单个 worker 同时处理的任务数
    # ---- 运行时护栏（Harness / 安全 / 预算）----
    # 默认值取向：零成本的纯本地护栏默认开，
    # 会额外调模型或改变模型选择的一律默认关，必须是显式开启的选择。
    harness_enabled: bool = True  # 单步断言 + 循环检测 + L3 内容过滤
    loop_repeat_threshold: int = 3  # 相同工具和参数连续调用达此数即提示
    tool_calls_per_turn: int = 30
    output_guard_enabled: bool = True  # L4 输出审核（纯正则）
    drift_detect_enabled: bool = False  # 需额外轻量 LLM 调用，默认关
    token_budget_total: int = 0  # 0 = 不启用请求级 Token 预算与四档降级
    breaker_shared: bool = False  # 熔断状态跨实例共享（需 REDIS_URL）
    # 长期记忆：偏好注入策略
    preference_relevance_enabled: bool = False  # 向量相关性筛选，每轮多一次 embedding，默认关
    preference_top_k: int = 5  # like 注入上限；dislike（黑名单）不受此限
    preference_subagent_inject: bool = True  # 给检索子 Agent 注入偏好（纯本地拼装，零成本）
    queue_priority_enabled: bool = True  # 双队列优先级（无 Redis 时自动无效）
    queue_large_request_turns: int = 30  # 对话轮数 >= 此值走大请求队列
    # OTLP 信号专用配置优先；认证头不可出现在 Settings 的 repr/日志中。
    otlp_traces_endpoint: str = ""
    otlp_headers: str = field(default="", repr=False)
    otlp_traces_headers: str = field(default="", repr=False)
    langfuse_base_url: str = field(default="", repr=False)
    langfuse_public_key: str = field(default="", repr=False)
    langfuse_secret_key: str = field(default="", repr=False)
    otel_service_name: str = "cartbridge-agent"
    otlp_timeout_seconds: float = 5.0
    session_owner_binding: bool = True
    identity_mode: str = "demo"
    deployment_profile: str = "development"
    public_origin: str = ""
    browser_accounts_enabled: bool = False
    buyer_model_requests_per_minute: int = 0
    prompt_pin_version: str = ""
    prompt_asset_source: str = "auto"
    metrics_reader_buyers: tuple[str, ...] = ()
    identity_hmac_secret: str = field(default="", repr=False)
    reranker_mode: str = "http"  # 只允许专用 HTTP 精排或显式关闭
    reranker_api_key: str = field(default="", repr=False)
    reranker_protocol: str = "flat"  # flat / dashscope
    reranker_timeout_seconds: float = 15.0
    hybrid_recall_enabled: bool = False  # 冻结评测证明收益后再启用实验召回
    hybrid_lexical_weight: float = 1.0
    hybrid_vector_weight: float = 1.0
    recall_candidates: int = 32


def load_settings(*, require_chat_key: bool = True) -> Settings:
    llm_base_url = os.getenv("LLM_BASE_URL", "https://dashscope.aliyuncs.com/compatible-mode/v1")
    llm_api_key = os.getenv("LLM_API_KEY", "")
    if require_chat_key and not llm_api_key:
        raise RuntimeError("未配置 LLM_API_KEY，请通过进程环境变量或 CARTBRIDGE_ENV_FILE 注入。")
    data_dir = Path(os.getenv("DATA_DIR", str(PROJECT_ROOT / "data")))
    data_dir.mkdir(parents=True, exist_ok=True)  # SQLite 默认落在此目录，建库前必须存在
    return Settings(
        context_strategy=os.getenv("CONTEXT_STRATEGY", "legacy"),
        context_pruning_timing=os.getenv("CONTEXT_PRUNING_TIMING", "after_use"),
        context_product_tokens=int(os.getenv("CONTEXT_PRODUCT_TOKENS", "6000")),
        context_target_tokens=int(os.getenv("CONTEXT_TARGET_TOKENS", "48000")),
        llm_base_url=llm_base_url,
        llm_api_key=llm_api_key,
        llm_model=os.getenv("LLM_MODEL", "qwen3-max"),
        reranker_mode=os.getenv("RERANKER_MODE", "http"),
        reranker_api_key=os.getenv("RERANKER_API_KEY") or llm_api_key,
        reranker_protocol=os.getenv("RERANKER_PROTOCOL", "flat"),
        reranker_timeout_seconds=float(os.getenv("RERANKER_TIMEOUT_SECONDS", "15")),
        hybrid_recall_enabled=os.getenv("HYBRID_RECALL_ENABLED", "0") in ("1", "true", "True"),
        hybrid_lexical_weight=float(os.getenv("HYBRID_LEXICAL_WEIGHT", "1")),
        hybrid_vector_weight=float(os.getenv("HYBRID_VECTOR_WEIGHT", "1")),
        recall_candidates=int(os.getenv("RECALL_CANDIDATES", "32")),
        port=int(os.getenv("PORT", "8000")),
        log_level=os.getenv("LOG_LEVEL", "info"),
        # embedding 默认复用 LLM 网关（OpenAI 兼容 /v1/embeddings）
        embedding_base_url=os.getenv("EMBEDDING_BASE_URL") or llm_base_url,
        embedding_api_key=os.getenv("EMBEDDING_API_KEY") or llm_api_key,
        embedding_model=os.getenv("EMBEDDING_MODEL", "text-embedding-v4"),
        embedding_dim=int(os.getenv("EMBEDDING_DIM", "1024")),
        qdrant_url=os.getenv("QDRANT_URL", ""),
        qdrant_collection=os.getenv("QDRANT_COLLECTION", "cartbridge_products"),
        reranker_base_url=os.getenv("RERANKER_BASE_URL", ""),
        reranker_model=os.getenv("RERANKER_MODEL", ""),
        tavily_api_key=os.getenv("TAVILY_API_KEY", ""),
        otlp_endpoint=os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", ""),
        data_dir=data_dir,
        category_kb_collection=os.getenv("CATEGORY_KB_COLLECTION", "cartbridge_category_kb"),
        context_size=int(os.getenv("CONTEXT_SIZE", "128000")),
        tool_result_limit=int(os.getenv("TOOL_RESULT_LIMIT", "20000")),
        reply_token_budget=int(os.getenv("REPLY_TOKEN_BUDGET", "0")),
        tool_failure_threshold=int(os.getenv("TOOL_FAILURE_THRESHOLD", "3")),
        tool_circuit_reset_seconds=float(os.getenv("TOOL_CIRCUIT_RESET_SECONDS", "60")),
        cors_origins=[
            origin.strip()
            for origin in os.getenv("CORS_ORIGINS", "http://localhost:5173").split(",")
            if origin.strip()
        ],
        # 主模型遇到限流且重试用尽时使用备用模型。
        llm_fallback_model=os.getenv("LLM_FALLBACK_MODEL", "qwen-plus"),
        llm_max_concurrency=int(os.getenv("LLM_MAX_CONCURRENCY", "2")),
        llm_min_interval_seconds=float(os.getenv("LLM_MIN_INTERVAL_SECONDS", "1.0")),
        llm_max_retries=int(os.getenv("LLM_MAX_RETRIES", "2")),
        # 兼容早期变量名 MYSQL_URL；两者都没配时默认本地 SQLite
        database_url=(
            os.getenv("DATABASE_URL")
            or os.getenv("MYSQL_URL")
            or f"sqlite+aiosqlite:///{data_dir / 'cartbridge.db'}"
        ),
        cartbridge_mysql_url=os.getenv("CARTBRIDGE_MYSQL_URL", ""),
        redis_url=os.getenv("REDIS_URL", ""),
        semantic_cache_enabled=os.getenv("SEMANTIC_CACHE_ENABLED", "1") not in ("0", "false", "False"),
        semantic_cache_threshold=float(os.getenv("SEMANTIC_CACHE_THRESHOLD", "0.95")),
        queue_enabled=os.getenv("QUEUE_ENABLED", "1") not in ("0", "false", "False"),
        queue_wait_seconds=float(os.getenv("QUEUE_WAIT_SECONDS", "300")),
        run_executor=os.getenv("RUN_EXECUTOR", "api"),
        worker_queue_alert_seconds=int(os.getenv("WORKER_QUEUE_ALERT_SECONDS", "30")),
        worker_concurrency=int(os.getenv("WORKER_CONCURRENCY", "2")),
        harness_enabled=os.getenv("HARNESS_ENABLED", "1") not in ("0", "false", "False"),
        loop_repeat_threshold=int(os.getenv("LOOP_REPEAT_THRESHOLD", "3")),
        tool_calls_per_turn=int(os.getenv("TOOL_CALLS_PER_TURN", "30")),
        output_guard_enabled=os.getenv("OUTPUT_GUARD_ENABLED", "1") not in ("0", "false", "False"),
        drift_detect_enabled=os.getenv("DRIFT_DETECT_ENABLED", "0") not in ("0", "false", "False"),
        token_budget_total=int(os.getenv("TOKEN_BUDGET_TOTAL", "0")),
        breaker_shared=os.getenv("BREAKER_SHARED", "1" if os.getenv("CARTBRIDGE_MYSQL_URL") else "0") not in ("0", "false", "False"),
        preference_relevance_enabled=os.getenv("PREFERENCE_RELEVANCE_ENABLED", "0")
        not in ("0", "false", "False"),
        preference_top_k=int(os.getenv("PREFERENCE_TOP_K", "5")),
        preference_subagent_inject=os.getenv("PREFERENCE_SUBAGENT_INJECT", "1")
        not in ("0", "false", "False"),
        queue_priority_enabled=os.getenv("QUEUE_PRIORITY_ENABLED", "1") not in ("0", "false", "False"),
        queue_large_request_turns=int(os.getenv("QUEUE_LARGE_REQUEST_TURNS", "30")),
        otlp_traces_endpoint=os.getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", ""),
        otlp_headers=os.getenv("OTEL_EXPORTER_OTLP_HEADERS", ""),
        otlp_traces_headers=os.getenv("OTEL_EXPORTER_OTLP_TRACES_HEADERS", ""),
        langfuse_base_url=os.getenv("LANGFUSE_BASE_URL", ""),
        langfuse_public_key=os.getenv("LANGFUSE_PUBLIC_KEY", ""),
        langfuse_secret_key=os.getenv("LANGFUSE_SECRET_KEY", ""),
        otel_service_name=os.getenv("OTEL_SERVICE_NAME", "cartbridge-agent"),
        otlp_timeout_seconds=float(os.getenv("OTEL_EXPORTER_OTLP_TRACES_TIMEOUT") or os.getenv("OTEL_EXPORTER_OTLP_TIMEOUT", "5")),
        session_owner_binding=os.getenv("SESSION_OWNER_BINDING", "1") not in ("0", "false", "False"),
        identity_mode=os.getenv("IDENTITY_MODE", "demo"),
        deployment_profile=os.getenv("DEPLOYMENT_PROFILE", "development"),
        public_origin=os.getenv("PUBLIC_ORIGIN", ""),
        browser_accounts_enabled=os.getenv("BROWSER_ACCOUNTS_ENABLED", "0") in ("1", "true", "True"),
        buyer_model_requests_per_minute=int(os.getenv("BUYER_MODEL_REQUESTS_PER_MINUTE",
            "12" if os.getenv("DEPLOYMENT_PROFILE") == "production" else "0")),
        prompt_pin_version=os.getenv("PROMPT_PIN_VERSION", ""),
        prompt_asset_source=os.getenv("PROMPT_ASSET_SOURCE", "auto"),
        metrics_reader_buyers=tuple(item.strip() for item in os.getenv("METRICS_READER_BUYERS", "").split(",") if item.strip()),
        identity_hmac_secret=os.getenv("IDENTITY_HMAC_SECRET", ""),
    )
