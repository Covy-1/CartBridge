"""用参数签名识别重复动作，按主题与当前轮限制业务工具调用。"""
from collections import deque
from dataclasses import dataclass, field
from hashlib import sha256
import json
import unicodedata


@dataclass(frozen=True)
class ToolAdmission:
    hint: str | None = None
    rejected: str | None = None


@dataclass
class LoopDetector:
    repeat_threshold: int = 3
    window: int = 6
    max_calls: int = 30
    _calls: dict = field(default_factory=dict)
    _counts: dict = field(default_factory=dict)

    def __post_init__(self):
        if min(self.repeat_threshold, self.window, self.max_calls) < 1:
            raise ValueError("工具重复阈值、观察窗口和调用预算必须为正整数")
        self.window = max(self.window, self.repeat_threshold)

    def admit(self, session_id: str, tool_name: str, arguments=None) -> ToolAdmission:
        calls = self._counts.get(session_id, 0)
        if calls >= self.max_calls:
            return ToolAdmission(rejected="本轮工具调用预算已用完，请根据已核验的信息作答并说明待确认事项。")
        normalized = dict(arguments or {})
        for key in ("query", "normalized_query"):
            value = normalized.get(key)
            if isinstance(value, str):
                normalized[key] = " ".join(unicodedata.normalize("NFKC", value).casefold().split())
        if isinstance(normalized.get("ship_to"), str):
            normalized["ship_to"] = normalized["ship_to"].strip().upper()
        raw = json.dumps(normalized, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)
        signature = (tool_name, sha256(raw.encode()).digest())
        history = self._calls.setdefault(session_id, deque(maxlen=self.window))
        repeat = 1
        for previous in reversed(history):
            if previous != signature:
                break
            repeat += 1
        if repeat > self.repeat_threshold:
            return ToolAdmission(rejected="本轮已多次执行相同工具请求，请更换查询条件或基于已核验的信息作答。")
        self._counts[session_id] = calls + 1
        history.append(signature)
        if repeat == self.repeat_threshold:
            return ToolAdmission(hint=f"已连续 {repeat} 次调用 {tool_name} 且参数相同。请调整查询条件，或说明还无法确认的信息。")
        return ToolAdmission()

    def check(self, session_id: str, tool_name: str) -> str | None:
        return self.admit(session_id, tool_name).hint

    def reset(self, session_id: str) -> None:
        self._calls.pop(session_id, None)
        self._counts.pop(session_id, None)
