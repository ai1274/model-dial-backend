import asyncio
import functools
import hashlib
import json
from contextlib import asynccontextmanager
from typing import Annotated

import httpx
from fastapi import FastAPI, Request
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.dependencies import get_http_request
from pydantic import Field, ValidationError

from .gateway import Gateway, error, network_reason, upstream_client
from .ledger import Filter, listing, summary
from .profiles import Profile, Protocol, Tuning, capabilities


def app_for(store, hosts, port):
    mcp = FastMCP("Model Dial", mask_error_details=True)
    public_key = bytes(store.private.public_key)
    key_id = hashlib.blake2b(public_key, digest_size=32).hexdigest()

    def tool(read=False, external=False):
        def register(fn):
            @functools.wraps(fn)
            async def safe(*a, **kw):
                try:
                    return await fn(*a, **kw)
                except httpx.HTTPStatusError as exc:
                    raise ToolError("上游 HTTP " + str(exc.response.status_code)) from None
                except httpx.HTTPError as exc:
                    raise ToolError(network_reason(exc)) from None
                except ValidationError:
                    raise ToolError("参数与模型能力不符，请检查温度与深度") from None
                except ValueError as exc:
                    raise ToolError(str(exc) if type(exc) is ValueError else "响应格式无效") from None

            return mcp.tool(
                annotations=dict(readOnlyHint=read, openWorldHint=external, destructiveHint=not read)
            )(safe)

        return register

    def device():
        return get_http_request().state.device

    @tool(True)
    async def dial_info() -> dict:
        """当前设备、密钥封装公钥和 API 地址。"""
        d = device()
        return dict(
            device=d["id"],
            name=d["name"],
            version="0.2.1",
            fingerprint=d["api"],
            public_key=public_key.hex(),
            key_id=key_id,
            url="http://" + get_http_request().headers["host"] + "/v1",
        )

    @tool(True)
    async def dial_footer_candidates() -> dict:
        """查询本设备近期消息页脚候选。时间差和覆盖范围以毫秒计，started 是 UTC 秒。

        覆盖范围从服务启动或最近被容量淘汰的条目的结算点起算，最长 120000 毫秒。
        摘要为 BLAKE2b-256，以 16 字节 salt 为键，输入为换行归一化后的 UTF-8 正文。
        """
        device_id = device()["id"]
        return dict(device=device_id, key_id=key_id, **gateway.footer_candidates(device_id))

    @tool(True)
    async def dial_profiles() -> dict:
        """共享方案与此设备的启用版本。"""
        return await store.profiles(device()["id"])

    @tool()
    async def dial_profile_save(
        profile: Profile, sealed: str = "", id: str = "", version: int = 0, copy: bool = False
    ) -> dict:
        """按原版本更新，或另存为新方案。新密钥必须先封装。"""
        return await store.save(profile, sealed, id, version, copy)

    @tool()
    async def dial_profile_delete(id: str, version: int) -> dict:
        """仅删除未被设备引用且版本未改变的方案。"""
        return await store.delete(id, version)

    @tool()
    async def dial_profile_activate(id: str, version: int) -> dict:
        """为本设备切换版本并清除临时调节。"""
        return await store.activate(device()["id"], id, version)

    @tool()
    async def dial_device_override(id: str, version: int, tuning: Tuning | None = None) -> dict:
        """对本设备应用覆盖，省略 tuning 时恢复方案。"""
        return await store.override(device()["id"], id, version, tuning)

    @tool(True)
    async def dial_capabilities(protocol: Protocol, model: str) -> dict:
        """模型能力规则，未实测的模型会标为 unverified。"""
        return capabilities(protocol, model)

    @tool(True, True)
    async def dial_models(profile: Profile, sealed: str = "", id: str = "", version: int = 0) -> dict:
        """仅访问指定服务的模型目录。"""
        async with store.lock:
            key = await store.secret(profile, sealed, id, version)
        return await gateway.models(profile, key)

    @tool(False, True)
    async def dial_test(
        profile: Profile, confirmed: bool, sealed: str = "", id: str = "", version: int = 0
    ) -> dict:
        """经明确确认发送短测试消息，会计费并计入记录。"""
        if not confirmed:
            raise ValueError("测试需要确认")
        async with store.lock:
            key = await store.secret(profile, sealed, id, version)
        response = await gateway.request(
            device(),
            dict(model="gateway-chat", messages=[dict(role="user", content="Reply OK")], max_tokens=128),
            dict(profile.model_dump(), id=id or "test", version=version, secret=key),
        )
        if response.status_code >= 400:
            raise ValueError(json.loads(response.body)["error"]["message"])
        return {"ok": True}

    @tool(True)
    async def dial_usage_list(
        query: Filter, cursor: int = 0, limit: Annotated[int, Field(ge=1, le=100)] = 30
    ) -> dict:
        """查询请求元数据，cursor 为上一页的下一页游标。"""
        return await listing(store, query, cursor, limit)

    @tool(True)
    async def dial_usage_get(uid: str) -> dict:
        """查看一次请求及所属工具调用链。"""
        async with store.lock:
            row = await store.one("SELECT detail FROM requests WHERE uid=?", uid)
        if not row:
            raise ValueError("未找到记录")
        detail = json.loads(row[0])
        chain = await listing(store, Filter(chain=detail["chain"]), 0, 100)
        return dict(detail=detail, chain=[i["uid"] for i in chain["items"]])

    @tool(True)
    async def dial_usage_summary(query: Filter) -> dict:
        """按 UTC 秒半开区间汇总，offset 是当地相对 UTC 的分钟偏移。"""
        return await summary(store, query)

    @tool()
    async def dial_token_rotate(expected: str, confirmed: bool) -> dict:
        """确认后更换本设备原生令牌。旧令牌立即失效，新值只显示一次。"""
        if not confirmed:
            raise ValueError("需确认换钥")
        return await store.rotate(device()["id"], expected)

    accepted = [f"{h}:{port}" for h in hosts]
    transport = mcp.http_app(
        path="/mcp",
        stateless_http=True,
        json_response=True,
        host_origin_protection=True,
        allowed_hosts=accepted,
    )
    gateway = None

    @asynccontextmanager
    async def lifetime(app):
        nonlocal gateway
        async with upstream_client() as client, transport.lifespan(app):
            gateway = Gateway(store, client)
            try:
                yield
            finally:
                gateway.close_footer()

    api = FastAPI(lifespan=lifetime, docs_url=None, redoc_url=None, openapi_url=None)

    @api.get("/health")
    async def health():
        return {"ok": True}

    @api.get("/v1/models")
    async def models():
        return {
            "object": "list",
            "data": [{"object": "model", "id": "gateway-chat", "owned_by": "model-dial", "created": 0}],
        }

    @api.post("/v1/chat/completions")
    async def chat(req: Request):
        try:
            buf = bytearray()
            async for part in req.stream():
                buf.extend(part)
                if len(buf) > 32 * 1024 * 1024:
                    return error(413, "请求超过 32 MiB")
            src = json.loads(buf)
            if not isinstance(src, dict) or type(src.get("stream", False)) != bool:
                return error(400, "请求格式错误")
            # StreamingResponse takes ownership of receive after headers. Until then
            # also cancel slow connects and non-streaming upstream requests.
            work = asyncio.create_task(gateway.request(req.state.device, src))
            disconnected = asyncio.create_task(req.receive())
            try:
                await asyncio.wait((work, disconnected), return_when=asyncio.FIRST_COMPLETED)
                if not work.done() and disconnected.result()["type"] == "http.disconnect":
                    work.cancel()
                    await asyncio.gather(work, return_exceptions=True)
                    return error(499, "客户端已停止")
                return await work
            finally:
                disconnected.cancel()
                if not work.done():
                    work.cancel()
                await asyncio.gather(disconnected, work, return_exceptions=True)
        except ValidationError:
            return error(400, "参数与模型不兼容，请检查模型、温度和思考设置")
        except (ValueError, TypeError, KeyError, IndexError, AttributeError) as exc:
            return error(400, str(exc) if type(exc) is ValueError else "请检查消息、图片及工具格式")

    api.mount("/", transport)

    async def secured(scope, receive, send):
        if scope["type"] == "http":
            req = Request(scope)
            path = scope["path"]
            if req.headers.get("host") not in accepted or req.headers.get("origin"):
                return await error(403, "请检查连接地址")(scope, receive, send)
            if path != "/health":
                kind, _, token = req.headers.get("authorization", "").partition(" ")
                d = (
                    await store.auth(token, "api" if path.startswith("/v1/") else "mcp")
                    if kind.lower() == "bearer"
                    else None
                )
                if not d:
                    return await error(401, "设备令牌无效")(scope, receive, send)
                req.state.device = d
        return await api(scope, receive, send)

    return secured
