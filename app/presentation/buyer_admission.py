"""对直接触发模型的买家端点执行已认证限流。"""
from fastapi import Request


async def require_model_admission(request: Request, buyer: str, operation: str | None = None):
    limiter = getattr(request.app.state, "buyer_admission", None)
    if limiter is not None:
        await limiter.check(buyer, operation)
