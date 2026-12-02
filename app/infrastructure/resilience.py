# -*- coding: utf-8 -*-
"""ToolResilienceMiddleware

工具韧性中间件（复用 2.0 ToolMiddlewareBase 的洋葱式拦截）：

    超时：单次工具执行超过阈值即中断，返回结构化 error chunk，不把异常抛穿到 Agent 循环
    熔断：按工具名统计连续失败，达阈值后打开熔断，reset_seconds 内直接短路返回降级提示；
          冷却期满转半开，放一次探测请求，成功即闭合、失败即重新打开

设计取舍：熔断状态按 (工具名) 维度进程内共享（CircuitBreakerRegistry），
让同一工具在不同 Agent 实例间共享故障视图；降级返回始终是 ToolChunk(ERROR)，
Agent 能看到失败原因并如实告知买家，不会误以为工具成功。
"""
from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import asdict, dataclass, field
from threading import Lock
from typing import Any, AsyncGenerator, Callable, Optional
from uuid import uuid4

from agentscope.message import TextBlock, ToolResultState
from agentscope.tool import ToolBase, ToolChunk, ToolMiddlewareBase

from app.infrastructure.context import ShoppingContext
from app.infrastructure.eventbus import TradeEventBus
from app.infrastructure.transient import is_transient_error

logger = logging.getLogger(__name__)

# 工具超时分级（秒）：检索/知识库偏长，订单要快，子代理调度最宽松
DEFAULT_TIMEOUTS: dict[str, float] = {
    "product_search_tool": 15.0,
    "category_insight_tool": 15.0,
    "web_search_tool": 20.0,
    "create_order_tool": 10.0,
    "query_order_tool": 10.0,
    "cancel_order_tool": 10.0,
    "remember_preference_tool": 90.0,
    "update_preference_tool": 90.0,
    "task_dispatch": 180.0,
}
_FALLBACK_TIMEOUT = 30.0


@dataclass
class _CircuitState:
    epoch: str = field(default_factory=lambda: uuid4().hex)
    consecutive_failures: int = 0
    opened_at: Optional[float] = None
    probe: str = ""
    probe_until: float = 0


@dataclass(frozen=True)
class CircuitPermit:
    epoch: str
    probe: str = ""
    shared: bool = False


@dataclass
class CircuitBreakerRegistry:
    """进程内共享的熔断状态表（按工具名）。"""

    failure_threshold: int = 3
    reset_seconds: float = 60.0
    _states: dict[str, _CircuitState] = field(default_factory=dict)
    _lock: Any = field(default_factory=Lock, repr=False)

    def _transition(self, original, action, now, *, permit=None, lease_seconds=0, shared=False):
        state = _CircuitState(**asdict(original)) if original is not None else _CircuitState()
        probing = bool(state.probe and state.probe_until > now)
        if action == "status":
            return original, "closed" if state.opened_at is None else "half_open" if probing else "open"
        if action == "acquire":
            if state.opened_at is None:
                return state, CircuitPermit(state.epoch, shared=shared)
            if now - state.opened_at < self.reset_seconds or probing:
                return original, None
            state.probe, state.probe_until = uuid4().hex, now + max(1.0, lease_seconds)
            return state, CircuitPermit(state.epoch, state.probe, shared)
        if permit is not None and (state.epoch != permit.epoch
                or (permit.probe and (not probing or state.probe != permit.probe))
                or (not permit.probe and state.opened_at is not None)):
            return original, False
        if action == "abandon":
            if permit is None or not permit.probe:
                return original, False
            state.probe, state.probe_until = "", 0
        elif action == "success":
            if state.opened_at is not None:
                state = _CircuitState()
            else:
                state.consecutive_failures = 0
        elif state.opened_at is not None or state.consecutive_failures + 1 >= self.failure_threshold:
            state = _CircuitState(opened_at=now)
        else:
            state.consecutive_failures += 1
        return state, True

    def _local(self, tool_name, action, now=None, **details):
        with self._lock:
            original = self._states.get(tool_name)
            state, result = self._transition(original, action, time.monotonic() if now is None else now, **details)
            if state is not None and state is not original:
                self._states[tool_name] = state
            return result

    async def acquire(self, tool_name, *, lease_seconds, now=None):
        return self._local(tool_name, "acquire", now, lease_seconds=lease_seconds)

    async def resolve(self, tool_name, permit, outcome, *, now=None):
        return self._local(tool_name, outcome, now, permit=permit)

    async def inspect_status(self, tool_name, *, now=None):
        return self._local(tool_name, "status", now)

    def status(self, tool_name):
        return self._local(tool_name, "status")


class ToolResilienceMiddleware(ToolMiddlewareBase):
    """工具超时 + 熔断中间件。

    熔断注册表可以是进程内的 `CircuitBreakerRegistry`，
    也可以是 Redis 支撑的 `SharedCircuitBreakerRegistry`（跨实例共享）。
    执行结果绑定本次实际取得的许可，旧请求和过期探测没有写权限。
    """

    def __init__(
        self,
        registry: CircuitBreakerRegistry,
        bus: Optional[TradeEventBus] = None,
        timeouts: Optional[dict[str, float]] = None,
    ) -> None:
        self._registry = registry
        self._bus = bus
        self._timeouts = timeouts or DEFAULT_TIMEOUTS

    def _timeout_for(self, tool_name: str) -> float:
        return self._timeouts.get(tool_name, _FALLBACK_TIMEOUT)

    def _publish_circuit(self, tool_name: str, circuit: str, detail: str) -> None:
        if self._bus is None:
            return
        self._bus.publish(
            ShoppingContext.current_session_id(),
            "tool.result",
            {"tool": tool_name, "circuit": circuit, "error": detail},
        )

    async def on_tool_call(
        self,
        tool: ToolBase,
        input_kwargs: dict[str, Any],
        next_handler: Callable[..., AsyncGenerator[ToolChunk, None]],
    ) -> AsyncGenerator[ToolChunk, None]:
        tool_name = tool.name

        timeout = self._timeout_for(tool_name)
        permit = await self._registry.acquire(tool_name, lease_seconds=timeout + 5)
        if permit is None:
            detail = f"{tool_name} 连续失败已熔断，暂不可用，请稍后再试或改用其他方式"
            logger.warning("工具熔断短路：%s", tool_name)
            self._publish_circuit(tool_name, "open", detail)
            yield ToolChunk(
                content=[TextBlock(type="text", text=f"[error] {detail}")],
                state=ToolResultState.ERROR,
            )
            return

        chunks: list[ToolChunk] = []
        try:
            # 先在超时保护内收集全部 chunk，再对外 yield：
            # 保证超时能被拦在中间件内部，不会把半截流交给 Agent
            async def _collect() -> list[ToolChunk]:
                collected: list[ToolChunk] = []
                async for chunk in next_handler(**input_kwargs):
                    collected.append(chunk)
                return collected

            chunks = await asyncio.wait_for(_collect(), timeout=timeout)
        except asyncio.CancelledError:
            await self._registry.resolve(tool_name, permit, "abandon")
            raise
        except asyncio.TimeoutError:
            await self._registry.resolve(tool_name, permit, "failure")
            detail = f"{tool_name} 执行超过 {timeout:.0f} 秒已中断"
            logger.warning("工具超时：%s（%.0fs）", tool_name, timeout)
            self._publish_circuit(tool_name, await self._registry.inspect_status(tool_name), detail)
            yield ToolChunk(
                content=[TextBlock(type="text", text=f"[error] {detail}")],
                state=ToolResultState.ERROR,
            )
            return
        except Exception as err:  # noqa: BLE001 —— 未捕获异常也计入失败并降级
            await self._registry.resolve(tool_name, permit, "failure")
            detail = f"{tool_name} 执行异常：{err}"
            logger.warning("工具异常：%s（%s）", tool_name, err)
            self._publish_circuit(tool_name, await self._registry.inspect_status(tool_name), detail)
            yield ToolChunk(
                content=[TextBlock(type="text", text=f"[error] {detail}")],
                state=ToolResultState.ERROR,
            )
            return

        # 只有瞬时基础设施错误才计入熔断。参数校验、目的国不支持、订单不存在等
        # 确定性业务错误说明工具本身仍然健康，不能让一批坏请求毒死后续正常流量。
        if chunks and chunks[-1].state == ToolResultState.ERROR and _is_transient_tool_error(chunks[-1]):
            await self._registry.resolve(tool_name, permit, "failure")
        else:
            await self._registry.resolve(tool_name, permit, "success")

        for chunk in chunks:
            yield chunk


def _is_transient_tool_error(chunk: ToolChunk) -> bool:
    texts: list[str] = []
    for block in chunk.content or []:
        if isinstance(block, dict):
            texts.append(str(block.get("text", "")))
        else:
            texts.append(str(getattr(block, "text", "")))
    return is_transient_error(RuntimeError("\n".join(texts)))


