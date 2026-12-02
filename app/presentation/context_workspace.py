"""买家上下文维护 API，操作独立于请求连接。"""
import json

from fastapi import HTTPException, Query, Request
from pydantic import BaseModel, Field, ConfigDict
from app.presentation.identity import require_buyer, require_session, session_error
from app.presentation.buyer_admission import require_model_admission
from app.domain.session.ports.session_store import SessionStoreError

class CompactRequest(BaseModel):
    model_config = ConfigDict(extra='forbid')
    buyer_id: str = Field(min_length=1,max_length=128)
    session_id: str = Field(min_length=1,max_length=256)
    topic_id: str | None = Field(default=None, min_length=1, max_length=256)
    request_id: str = Field(min_length=1,max_length=128)
    expected_revision: int = Field(ge=0)


def register_context_routes(api, get_service):
    def service():
        value = get_service()
        if value is None or not hasattr(value.store,'context_view'):
            raise HTTPException(503,'上下文整理需要数据库会话存储')
        return value

    async def scope(session_id, buyer, topic_id):
        if topic_id is None:
            return session_id
        resolver = getattr(service().store, "resolve_topic", None)
        if resolver is None:
            raise HTTPException(404, "当前存储未启用多主题")
        return await resolver(session_id, buyer, topic_id)

    @api.get('/commerce/context')
    async def read_context(request:Request,buyer_id:str=Query(min_length=1),session_id:str=Query(min_length=1),
                           topic_id:str|None=Query(default=None,min_length=1,max_length=256)):
        buyer=await require_buyer(request,buyer_id)
        await require_session(request,buyer,session_id)
        try:return await service().view(await scope(session_id,buyer,topic_id),buyer)
        except SessionStoreError as error:raise session_error(error) from error

    @api.post('/commerce/context/compact',status_code=202)
    async def compact(body:CompactRequest,request:Request):
        buyer=await require_buyer(request,body.buyer_id)
        await require_session(request,buyer,body.session_id)
        try:
            target = await scope(body.session_id,buyer,body.topic_id)
            await require_model_admission(request, buyer, "compact:" + json.dumps([target, body.request_id]))
            return await service().start(target,buyer,body.request_id,body.expected_revision)
        except SessionStoreError as error:raise session_error(error) from error

    @api.get('/commerce/context/operations/{operation_id}')
    async def operation(operation_id:str,request:Request,buyer_id:str=Query(min_length=1)):
        buyer=await require_buyer(request,buyer_id)
        try:return await service().store.context_operation(operation_id,buyer)
        except SessionStoreError as error:raise session_error(error) from error
