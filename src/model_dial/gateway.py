import asyncio
import hashlib
import json
import secrets
import socket
import ssl
import time
from collections import deque

import anyio
import httpx
import truststore
from fastapi.responses import JSONResponse, StreamingResponse

from .decoder import Reply, events
from .ledger import record
from .profiles import Profile, effective, model_id
from .store import reveal
from .wire import headers, prepare


FOOTER_TTL = 120
FOOTER_LIMIT = 32
FOOTER_FIELDS = ("uid", "model", "input", "output", "cache", "write", "ttft", "elapsed", "started")


def upstream_client():
    # Windows builds the chain using the user's trust store, including cached intermediates.
    context = truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    return httpx.AsyncClient(
        verify=context, timeout=httpx.Timeout(150, connect=10), trust_env=False, follow_redirects=False
    )


def network_reason(exc):
    if isinstance(exc, httpx.TimeoutException):
        return "上游请求超时"
    if isinstance(exc, httpx.ProxyError):
        return "上游代理连接失败"
    cause = exc
    while cause:
        if isinstance(cause, ssl.SSLCertVerificationError) or "CERTIFICATE_VERIFY_FAILED" in str(cause):
            return "上游证书校验失败"
        if isinstance(cause, ssl.SSLError):
            return "上游 TLS 握手失败"
        if isinstance(cause, socket.gaierror) or "getaddrinfo failed" in str(cause):
            return "上游域名解析失败"
        cause = cause.__cause__ or (None if cause.__suppress_context__ else cause.__context__)
    return "连接上游失败"


async def rejected_parameter(response):
    # Never persist or forward the upstream error body. It can echo prompts or credentials.
    if response.status_code not in (400, 422):
        return None
    data = bytearray()
    try:
        async with asyncio.timeout(2):
            async for chunk in response.aiter_bytes():
                if len(data) + len(chunk) > 65536:
                    return None
                data.extend(chunk)
        err = json.loads(data).get("error", {})
        param = err.get("param") or err.get("field")
        fields = {
            "temperature": "温度",
            "generationConfig.temperature": "温度",
            "reasoning_effort": "思考深度",
            "reasoning.effort": "思考深度",
            "output_config.effort": "思考深度",
            "thinking": "思考设置",
            "generationConfig.thinkingConfig": "思考设置",
            "model": "模型 ID",
            "max_tokens": "最大输出 Token",
            "max_completion_tokens": "最大输出 Token",
            "max_output_tokens": "最大输出 Token",
            "tools": "工具定义",
        }
        if isinstance(param, str) and param in fields:
            return "上游不接受" + fields[param]
    except (TimeoutError, httpx.HTTPError, ValueError, AttributeError, RecursionError):
        pass
    return None


def error(code, message):
    return JSONResponse(
        {"error": {"message": message, "type": "gateway_error", "code": code}}, status_code=code
    )


def sse(body):
    return ("data: " + json.dumps(body, ensure_ascii=False) + "\n\n").encode()


class Gateway:
    def __init__(self, store, client):
        self.store = store
        self.client = client
        self.links = {}
        self._footer_started = time.monotonic()
        self._footer = {}
        self._footer_timer = None

    def _prune_footer(self):
        self._footer_timer = None
        cutoff = time.monotonic() - FOOTER_TTL
        for device, (_, entries) in list(self._footer.items()):
            while entries and entries[0][1] <= cutoff:
                entries.popleft()
            if not entries:
                del self._footer[device]
        if self._footer:
            oldest = min(entries[0][1] for _, entries in self._footer.values())
            self._footer_timer = asyncio.get_running_loop().call_later(oldest - cutoff, self._prune_footer)

    def close_footer(self):
        if self._footer_timer:
            self._footer_timer.cancel()
        self._footer.clear()

    def _remember_footer(self, row, text, start):
        finished = time.monotonic()
        device = row["device"]
        since, entries = self._footer.get(device, (self._footer_started, deque()))
        salt = secrets.token_bytes(16)
        text = text.replace("\r\n", "\n").replace("\r", "\n").encode("utf-8")
        digest = hashlib.blake2b(text, key=salt, digest_size=32)
        item = {field: row.get(field) for field in FOOTER_FIELDS}
        entries.append((start, finished, dict(item, salt=salt.hex(), digest=digest.hexdigest())))
        if len(entries) > FOOTER_LIMIT:
            # Coverage starts at the settlement time of the newest omitted candidate.
            _, since, _ = entries.popleft()
        self._footer[device] = since, entries
        if self._footer_timer is None:
            self._footer_timer = asyncio.get_running_loop().call_later(FOOTER_TTL, self._prune_footer)

    def footer_candidates(self, device):
        now = time.monotonic()
        since, entries = self._footer.get(device, (self._footer_started, ()))
        return dict(
            coverage_ms=int(min(FOOTER_TTL, now - since) * 1000),
            items=[
                dict(
                    item,
                    started_ago_ms=int((now - start) * 1000),
                    finished_ago_ms=int((now - finished) * 1000),
                )
                for start, finished, item in reversed(entries)
                if now - finished < FOOTER_TTL
            ],
        )

    async def models(self, p, secret):
        auth = headers(p, reveal(secret).decode())
        models, cursors, params = {}, set(), {}
        remaining = 4 * 1024 * 1024
        for _ in range(50):
            # Only opaque cursors may change between pages, never the destination.
            req = self.client.build_request(
                "GET", p.base() + "/models", params=params, headers=auth, timeout=15
            )
            req.headers.pop("cookie", None)
            r = await self.client.send(req, stream=True)
            try:
                r.raise_for_status()
                data = bytearray()
                async for chunk in r.aiter_bytes():
                    remaining -= len(chunk)
                    if remaining < 0:
                        raise ValueError("模型目录过大")
                    data.extend(chunk)
            finally:
                await r.aclose()
            try:
                obj = json.loads(data)
            except (ValueError, RecursionError):
                raise ValueError("模型目录格式不符") from None
            rows = obj.get("data", obj.get("models")) if isinstance(obj, dict) else None
            if not isinstance(rows, list):
                raise ValueError("模型目录格式不符")
            for item in rows:
                if not isinstance(item, dict):
                    continue
                value = item.get("id") or item.get("name")
                if p.protocol == "gemini" and isinstance(value, str):
                    value = value.removeprefix("models/")
                try:
                    models[model_id(value, p.protocol)] = None
                except ValueError:
                    continue
            if p.protocol == "gemini" and obj.get("nextPageToken"):
                field, cursor = "pageToken", obj["nextPageToken"]
            elif p.protocol == "claude" and obj.get("has_more"):
                field, cursor = "after_id", obj.get("last_id")
            else:
                if (rows or cursors) and not models:
                    raise ValueError("模型目录格式不符")
                return {"models": list(models)}
            if not isinstance(cursor, str) or not cursor or len(cursor) > 4096 or cursor in cursors:
                raise ValueError("模型目录分页异常")
            cursors.add(cursor)
            params = {field: cursor}
        raise ValueError("模型目录分页过多")

    def continuation(self, d, src):
        now = time.monotonic()
        self.links = {k: v for k, v in self.links.items() if v["expires"] > now}
        links = {}
        tail = None
        pending = set()
        for msg in src["messages"]:
            role = msg["role"]
            if pending and role != "tool":
                raise ValueError("请先提交全部并行工具结果")
            if role == "user":
                tail = None
            ids = [c["id"] for c in msg.get("tool_calls") or []]
            if ids and role != "assistant":
                raise ValueError("工具调用消息角色无效")
            if role == "tool":
                id = msg["tool_call_id"]
                if id not in pending:
                    raise ValueError("工具结果缺少关联调用")
                pending.remove(id)
                continue
            for id in ids:
                item = self.links.get((d, id))
                if not item:
                    raise ValueError("工具关联已失效，请重新生成本轮或开启新对话")
                if id in links or item["group"] != ids or (tail and tail["chain"] != item["chain"]):
                    raise ValueError("工具调用链不匹配")
                pending.add(id)
                links[id] = tail = item
        if pending:
            raise ValueError("请先提交全部并行工具结果")
        return links, tail

    async def request(self, d, src, test=None):
        if (
            src.get("model") != "gateway-chat"
            or src.get("n", 1) != 1
            or not isinstance(src.get("messages"), list)
            or not src["messages"]
        ):
            return error(400, "请使用 gateway-chat 并提交单组聊天消息")
        links, tail = self.continuation(d["id"], src)
        selected = test or (tail["profile"] if tail else await self.store.current(d["id"]))
        if not selected:
            return error(409, "请先在调律中启用方案")
        # Freeze resolved follow-mode values for tool continuations, even after an activation.
        p = effective(Profile(**{k: selected[k] for k in Profile.model_fields}), src)
        pinned = selected | p.model_dump()
        pinned["stream"] = selected["stream"]
        if any(x["profile"]["protocol"] != p.protocol for x in links.values()):
            raise ValueError("跨协议的历史工具消息无法还原，请开启新对话")
        url, body = prepare(p, src, links)
        start = time.monotonic()
        uid = secrets.token_hex(12)
        reply = Reply(p.protocol)
        row = dict(
            uid=uid,
            started=time.time(),
            status="pending",
            device=d["id"],
            device_name=d["name"],
            name=p.name,
            profile=selected["id"],
            version=selected["version"],
            model=p.model,
            protocol=p.protocol,
            stream=p.stream,
            temperature=body.get("generationConfig", body).get("temperature"),
            effort=p.effort,
            budget=p.budget,
            max_tokens=body.get("max_tokens", p.max_tokens),
            chain=tail["chain"] if tail else uid,
            images=sum(
                1
                for m in src["messages"]
                if isinstance(m.get("content"), list)
                for b in m["content"]
                if b.get("type") == "image_url"
            ),
            test=bool(test),
        )
        await record(self.store, row)
        meta = dict(id="chatcmpl-" + uid, created=int(row["started"]), model="gateway-chat")

        def chunk(delta, finish=None):
            return sse(
                dict(
                    meta,
                    object="chat.completion.chunk",
                    choices=[dict(index=0, delta=delta, finish_reason=finish)],
                )
            )

        async def close(status, code=None, delivered=False):
            finished = time.monotonic()
            ms = round((finished - start) * 1000)
            row.update(status=status, code=code, elapsed=ms, finish=reply.reason, tools=len(reply.calls))
            if code and "reason" not in row:
                row["reason"] = {
                    400: "上游不接受请求参数",
                    401: "上游身份验证失败",
                    403: "上游拒绝访问",
                    404: "未找到模型或接口",
                    413: "请求体过大",
                    429: "上游限流或额度不足",
                    502: "连接或响应格式异常",
                    504: "上游响应超时",
                }.get(code, "上游请求失败")
            try:
                row.update(reply.counts())
            except (ValueError, TypeError, AttributeError):
                pass
            if row.get("output") is not None and ms > row.get("ttft", ms):
                row["speed"] = round(row["output"] * 1000 / (ms - row["ttft"]), 2)
            await record(self.store, row)
            if (
                delivered
                and status == "succeeded"
                and not row["test"]
                and reply.reason == "stop"
                and reply.text.strip()
            ):
                self._remember_footer(row, reply.text, start)

        try:
            req = self.client.build_request(
                "POST", url, headers=headers(p, reveal(selected["secret"]).decode()), json=body
            )
            req.headers.pop("cookie", None)
            upstream = await self.client.send(req, stream=True)
        except asyncio.CancelledError:
            with anyio.CancelScope(shield=True):
                await close("cancelled")
            raise
        except (ValueError, TypeError, httpx.InvalidURL):
            await close("failed", 400)
            return error(400, "请检查请求格式及上游地址")
        except httpx.HTTPError as exc:
            code = 504 if isinstance(exc, httpx.TimeoutException) else 502
            row["reason"] = network_reason(exc)
            await close("failed", code)
            return error(code, row["reason"])
        if not upstream.is_success:
            code = upstream.status_code
            try:
                if reason := await rejected_parameter(upstream):
                    row["reason"] = reason
            finally:
                with anyio.CancelScope(shield=True):
                    await upstream.aclose()
                    await close("failed", code)
            return error(code if 400 <= code <= 599 else 502, f"上游返回 {code}，{row['reason']}")

        async def output():
            status = "cancelled"
            code = None
            delivered = False
            try:
                if src.get("stream"):
                    yield chunk({"role": "assistant"})
                async for e, is_sse in events(upstream):
                    for part in reply.consume(e, is_sse):
                        if "content" in part and "ttft" not in row:
                            row["ttft"] = round((time.monotonic() - start) * 1000)
                        if src.get("stream"):
                            yield chunk(part)
                msg = reply.finish()
                counts = reply.counts()
                usage = {
                    k: counts[n]
                    for k, n in [
                        ("prompt_tokens", "input"),
                        ("completion_tokens", "output"),
                        ("total_tokens", "total"),
                    ]
                    if counts[n] is not None
                }
                if counts["cache"] is not None:
                    usage["prompt_tokens_details"] = {"cached_tokens": counts["cache"]}
                if counts["reasoning"] is not None:
                    usage["completion_tokens_details"] = {"reasoning_tokens": counts["reasoning"]}
                group = [c["id"] for c in reply.calls.values()]
                for c in reply.calls.values():
                    if len(self.links) >= 512:
                        self.links.pop(next(iter(self.links)))
                    self.links[d["id"], c["id"]] = dict(
                        c,
                        raw=reply.raw,
                        profile=pinned,
                        group=group,
                        chain=row["chain"],
                        expires=time.monotonic() + 1800,
                    )
                status = "succeeded"
                if src.get("stream"):
                    yield chunk({}, reply.reason)
                    if usage and (src.get("stream_options") or {}).get("include_usage"):
                        yield sse(dict(meta, object="chat.completion.chunk", choices=[], usage=usage))
                    yield b"data: [DONE]\n\n"
                else:
                    yield JSONResponse(
                        dict(
                            meta,
                            object="chat.completion",
                            choices=[dict(index=0, message=msg, finish_reason=reply.reason)],
                            usage=usage,
                        )
                    )
                delivered = True
            except (httpx.HTTPError, ValueError, KeyError, TypeError, IndexError, AttributeError):
                status = "interrupted" if p.stream else "failed"
                code = 502
                if src.get("stream"):
                    yield sse({"error": {"code": 502, "message": "上游响应中断或格式无效"}})
                else:
                    yield error(502, "上游响应中断或格式无效")
            finally:
                with anyio.CancelScope(shield=True):
                    try:
                        await upstream.aclose()
                    finally:
                        await close(status, code, delivered)

        if src.get("stream"):
            return StreamingResponse(
                output(),
                media_type="text/event-stream",
                headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
            )
        async for result in output():
            pass
        return result
