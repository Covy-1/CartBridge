"""所有买家入口共用身份与会话归属检查；严格模式不接收 query 中的 token。"""
from __future__ import annotations

import json

from fastapi import FastAPI, HTTPException, Request, Response, WebSocket
from fastapi.responses import JSONResponse

from app.domain.session.ports.session_store import SessionNotFound, SessionOwnerMismatch, SessionStoreError
from app.infrastructure.browser_accounts import AccountError, BrowserAccounts, BrowserBuyer, SESSION_TTL, account_credentials
from app.infrastructure.identity import IdentityError, IdentityPolicy, buyer_identity

SESSION_COOKIE = "__Host-cartbridge-session"
SESSION_HEADERS = {"Cache-Control": "no-store"}
COOKIE_OPTIONS = {"secure": True, "httponly": True, "samesite": "strict", "path": "/"}


def identity_policy(request: Request | WebSocket) -> IdentityPolicy:
    return getattr(request.app.state, "identity_policy", None) or IdentityPolicy()


def _token(request: Request | WebSocket) -> str:
    authorization = request.headers.get("authorization", "")
    if "authorization" in request.headers:
        scheme, separator, value = authorization.partition(" ")
        if separator and scheme.lower() == "bearer" and value and " " not in value:
            return value
        return ""
    if isinstance(request, WebSocket):
        protocols = request.headers.get("sec-websocket-protocol", "").split(",")
        tokens = [item.strip()[len("cartbridge-auth."):] for item in protocols if item.strip().startswith("cartbridge-auth.")]
        if len(tokens) == 1:
            return tokens[0]
    return ""


def _require_browser_origin(request: Request | WebSocket, policy: IdentityPolicy) -> None:
    if not policy.browser_origin or request.headers.get("origin") != policy.browser_origin:
        raise HTTPException(status_code=403, detail="浏览器请求来源无效", headers=SESSION_HEADERS)


def _browser_accounts(request: Request | WebSocket) -> BrowserAccounts | None:
    return getattr(request.app.state, "browser_accounts", None)


def _browser_cookie(request: Request | WebSocket, policy: IdentityPolicy) -> str:
    cookie = request.cookies.get(SESSION_COOKIE, "") if policy.browser_origin else ""
    if cookie and (isinstance(request, WebSocket) or request.method not in {"GET", "HEAD", "OPTIONS"}):
        _require_browser_origin(request, policy)
    return cookie


def _require_signed_buyer(policy: IdentityPolicy, token: str) -> str:
    try:
        return policy.verify(token)
    except IdentityError as error:
        raise HTTPException(status_code=401, detail="需要有效的买家身份凭证",
                            headers={**SESSION_HEADERS, "WWW-Authenticate": "Bearer"}) from error


def _account_error(error: AccountError) -> HTTPException:
    headers = dict(SESSION_HEADERS)
    if error.retry_after is not None:
        headers["Retry-After"] = str(error.retry_after)
    return HTTPException(status_code=error.status, detail=str(error), headers=headers)


async def _require_verified_buyer(request: Request | WebSocket, policy: IdentityPolicy) -> str:
    if "authorization" in request.headers or (
        isinstance(request, WebSocket)
        and any(protocol.startswith("cartbridge-auth.") for protocol in request.scope.get("subprotocols", ()))
    ):
        return _require_signed_buyer(policy, _token(request))
    cookie = _browser_cookie(request, policy)
    accounts = _browser_accounts(request)
    if accounts is None:
        return _require_signed_buyer(policy, cookie)
    try:
        buyer = await accounts.read_session(cookie)
    except AccountError as error:
        raise _account_error(error) from error
    if buyer is None:
        raise HTTPException(status_code=401, detail="请先登录", headers=SESSION_HEADERS)
    return buyer.buyer_id


async def _read_credentials(request: Request) -> tuple[str, bytes]:
    if request.headers.get("content-type", "").partition(";")[0].strip().lower() != "application/json":
        raise AccountError(415, "请以 JSON 提交用户名和密码。")
    payload = bytearray()
    async for chunk in request.stream():
        if len(payload) + len(chunk) > 4096:
            raise AccountError(413, "账号请求内容过长。")
        payload.extend(chunk)
    try:
        data = json.loads(payload)
    except (ValueError, RecursionError):
        raise AccountError(422, "账号请求格式无效。") from None
    return account_credentials(data)


def _account_response(policy: IdentityPolicy, buyer: BrowserBuyer | None, status_code: int = 200) -> JSONResponse:
    return JSONResponse({"mode": policy.mode, "password_enabled": True,
                         "buyer_id": buyer.buyer_id if buyer else None,
                         "username": buyer.username if buyer else None},
                        status_code=status_code, headers=SESSION_HEADERS)


def register_identity_routes(api: FastAPI) -> None:
    def browser_policy(request: Request) -> IdentityPolicy:
        policy = identity_policy(request)
        if policy.mode != "hmac" or not policy.browser_origin:
            raise HTTPException(status_code=404, detail="浏览器登录未启用", headers=SESSION_HEADERS)
        _require_browser_origin(request, policy)
        return policy

    async def account_login(request: Request, *, register: bool = False) -> JSONResponse:
        policy = browser_policy(request)
        accounts = _browser_accounts(request)
        if accounts is None:
            raise HTTPException(status_code=404, detail="网页账号未启用", headers=SESSION_HEADERS)
        try:
            username, password = await _read_credentials(request)
            client_ip = request.client.host if request.client else "unknown"
            await accounts.throttle("register" if register else "login", client_ip, username)
            buyer = (await accounts.register(username, password) if register
                     else await accounts.authenticate(username, password))
            token = await accounts.start_session(buyer, request.cookies.get(SESSION_COOKIE, ""))
        except AccountError as error:
            raise _account_error(error) from error
        response = _account_response(policy, buyer, status_code=201 if register else 200)
        response.set_cookie(SESSION_COOKIE, token, max_age=SESSION_TTL, **COOKIE_OPTIONS)
        return response

    @api.post("/commerce/identity/register", status_code=201)
    async def register_account(request: Request):
        return await account_login(request, register=True)

    @api.get("/commerce/identity/session")
    async def browser_session(request: Request):
        policy = identity_policy(request)
        accounts = _browser_accounts(request)
        if accounts is not None:
            try:
                return _account_response(policy, await accounts.read_session(request.cookies.get(SESSION_COOKIE, "")))
            except AccountError as error:
                raise _account_error(error) from error
        buyer = None
        if policy.mode == "hmac" and policy.browser_origin:
            try:
                buyer = policy.verify(request.cookies.get(SESSION_COOKIE, ""))
            except IdentityError:
                pass
        return JSONResponse({"mode": policy.mode, "buyer_id": buyer}, headers=SESSION_HEADERS)

    @api.post("/commerce/identity/session")
    async def login(request: Request):
        if _browser_accounts(request) is not None:
            return await account_login(request)
        policy = browser_policy(request)
        token = _token(request)
        buyer = _require_signed_buyer(policy, token)
        response = JSONResponse({"mode": policy.mode, "buyer_id": buyer}, headers=SESSION_HEADERS)
        response.set_cookie(SESSION_COOKIE, token, **COOKIE_OPTIONS)
        return response

    @api.delete("/commerce/identity/session", status_code=204)
    async def logout(request: Request):
        browser_policy(request)
        accounts = _browser_accounts(request)
        if accounts is not None:
            try:
                await accounts.end_session(request.cookies.get(SESSION_COOKIE, ""))
            except AccountError as error:
                raise _account_error(error) from error
        response = Response(status_code=204, headers=SESSION_HEADERS)
        response.delete_cookie(SESSION_COOKIE, **COOKIE_OPTIONS)
        return response


async def require_buyer(request: Request | WebSocket, claimed_buyer: str) -> str:
    policy = identity_policy(request)
    if policy.mode == "hmac":
        verified = await _require_verified_buyer(request, policy)
        try:
            claimed = buyer_identity(claimed_buyer)
        except IdentityError as error:
            raise HTTPException(status_code=422, detail=str(error)) from error
        if verified != claimed or claimed != claimed_buyer:
            raise HTTPException(status_code=403, detail="请求买家与签名身份不一致")
        return verified
    try:
        return buyer_identity(claimed_buyer)
    except IdentityError as error:
        raise HTTPException(status_code=422, detail=str(error)) from error


def session_error(error: SessionStoreError) -> HTTPException:
    code = 403 if isinstance(error, SessionOwnerMismatch) else 404 if isinstance(error, SessionNotFound) else 409
    return HTTPException(status_code=code, detail={"code": error.code, "message": str(error)})


async def require_session(request: Request | WebSocket, buyer_id: str, session_id: str, *, create: bool = False) -> None:
    store = getattr(request.app.state, "session_store", None)
    if store is None:
        # 独立演示路由可以不配置持久层；严格运行态绝不降级跳过归属检查。
        if identity_policy(request).mode == "hmac":
            raise HTTPException(status_code=503, detail="会话归属存储未就绪")
        return
    try:
        await store.assert_owner(session_id, buyer_id, create=create,
            enforce_owner=getattr(request.app.state, "session_owner_binding", True))
    except SessionStoreError as error:
        raise session_error(error) from error
    except ValueError as error:
        raise HTTPException(status_code=422, detail=str(error)) from error


async def require_task(request: Request, buyer_id: str, task_id: str) -> None:
    store = getattr(request.app.state, "session_store", None)
    if store is None:
        raise HTTPException(status_code=503, detail="任务归属存储未就绪")
    try:
        session_id = await store.assert_task_owner(task_id, buyer_id)
    except SessionStoreError as error:
        raise session_error(error) from error
    await require_session(request, buyer_id, session_id)


async def require_metrics_reader(request: Request) -> str:
    """全进程聚合指标只对服务端明确授权的签名主体开放。"""
    readers = getattr(request.app.state, "metrics_reader_buyers", ())
    if not readers:
        raise HTTPException(status_code=404, detail="运维指标接口未启用")
    policy = identity_policy(request)
    if policy.mode != "hmac":
        raise HTTPException(status_code=503, detail="运维指标要求配置严格签名身份")
    try:
        buyer_id = policy.verify(_token(request))
    except IdentityError as error:
        raise HTTPException(status_code=401, detail="需要有效的运维读取凭证", headers={"WWW-Authenticate": "Bearer"}) from error
    if buyer_id not in readers:
        raise HTTPException(status_code=403, detail="该主体没有运维指标读取权限")
    return buyer_id
