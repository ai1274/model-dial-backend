"""Incremental SSE/JSON decoders. Retain native tool state only for continuations."""

import json
import secrets

from .wire import metrics


async def events(response):
    if "text/event-stream" not in response.headers.get("content-type", ""):
        data = bytearray()
        async for chunk in response.aiter_bytes():
            data.extend(chunk)
            if len(data) > 32 * 1024 * 1024:
                raise ValueError("上游响应过大")
        yield json.loads(data), False
        return
    lines = []
    size = 0
    async for line in response.aiter_lines():
        size += len(line)
        if size > 8 * 1024 * 1024:
            raise ValueError("上游事件过大")
        if line.startswith("data:"):
            lines.append(line[5:].lstrip(" "))
        if not line and lines:
            text = "\n".join(lines)
            lines = []
            size = 0
            if text == "[DONE]":
                yield None, True
                return
            yield json.loads(text), True
    if lines:
        raise ValueError("事件未完成")


class Reply:
    def __init__(self, proto):
        self.proto = proto
        self.text = ""
        self.calls = {}
        self.usage = {}
        self.blocks = {}
        self.raw = []
        self.reason = None
        self.complete = False
        self.emitted = {}
        self.fragments = []

    def tool(self, index, original="", name="", args=""):
        if index not in self.calls:
            self.calls[index] = dict(original="", name="", args="", id="call_" + secrets.token_hex(12))
        c = self.calls[index]
        c["original"] = original or c["original"]
        c["name"] += name
        c["args"] += args
        if not c["name"]:
            return
        slot = list(self.calls).index(index)
        update = {"index": slot, "function": {"arguments": args}}
        if index not in self.emitted:
            self.emitted[index] = True
            update.update(id=c["id"], type="function")
            update["function"]["name"] = c["name"]
        elif name:
            update["function"]["name"] = name
        self.fragments.append({"tool_calls": [update]})

    def add(self, text):
        if text:
            self.text += text
            self.fragments.append({"content": text})

    def consume(self, e, sse):
        self.fragments = []
        if e is None:
            if self.proto == "chat":
                self.complete = bool(self.reason)
            return []
        if not isinstance(e, dict) or e.get("error"):
            raise ValueError("上游返回错误")
        getattr(self, "read_" + self.proto)(e, sse)
        if not sse and self.reason:
            self.complete = True
        return self.fragments

    def read_chat(self, e, sse):
        self.usage.update(e.get("usage") or {})
        for item in e.get("choices", []):
            if item.get("index", 0) != 0:
                continue
            part = item.get("delta" if sse else "message") or {}
            self.add(part.get("content"))
            for i, c in enumerate(part.get("tool_calls") or []):
                f = c.get("function") or {}
                self.tool(c.get("index", i), c.get("id"), f.get("name") or "", f.get("arguments") or "")
            if part.get("reasoning_content"):
                self.blocks[0] = self.blocks.get(0, "") + part["reasoning_content"]
            reason = item.get("finish_reason")
            if reason and reason not in ("stop", "tool_calls", "length", "content_filter"):
                raise ValueError("结束原因无效")
            self.reason = reason or self.reason

    def read_responses(self, e, sse):
        t = e.get("type")
        idx = e.get("output_index", 0)
        if t == "response.output_text.delta":
            self.add(e["delta"])
        elif t == "response.output_item.added" and e["item"]["type"] == "function_call":
            f = e["item"]
            self.tool(idx, f["call_id"], f["name"], f.get("arguments", ""))
        elif t == "response.function_call_arguments.delta":
            self.tool(idx, args=e["delta"])
        elif t in ("response.failed", "error"):
            raise ValueError("上游生成失败")
        elif not sse or t in ("response.completed", "response.incomplete"):
            obj = e.get("response", e)
            if obj.get("status") not in ("completed", "incomplete") and t != "response.completed":
                raise ValueError("上游未结束")
            self.usage = obj.get("usage") or {}
            self.raw = obj["output"]
            has_text = bool(self.text)
            for i, part in enumerate(self.raw):
                if part["type"] == "function_call":
                    if i not in self.calls:
                        self.tool(i, part["call_id"], part["name"], part["arguments"])
                    elif not self.calls[i]["args"]:
                        self.tool(i, args=part["arguments"])
                if part["type"] == "message" and not has_text:
                    for b in part["content"]:
                        self.add(b.get("text") or b.get("refusal"))
            self.reason = "length" if obj.get("status") == "incomplete" else "stop"
            self.complete = True

    def read_claude(self, e, sse):
        t = e.get("type")
        i = e.get("index", 0)
        d = e.get("delta", {})
        self.usage.update(e.get("usage") or e.get("message", {}).get("usage") or {})
        if t == "content_block_stop" and i in self.calls and not self.calls[i]["args"]:
            self.tool(i, args=json.dumps(self.blocks[i].get("input", {})))
        elif t == "content_block_start":
            b = e["content_block"]
            self.blocks[i] = b
            if b["type"] == "tool_use":
                self.tool(i, b["id"], b["name"])
            if b["type"] == "text":
                self.add(b["text"])
        elif t == "content_block_delta":
            if "partial_json" in d:
                self.tool(i, args=d["partial_json"])
            for k in ("text", "thinking", "signature"):
                if k in d:
                    self.blocks[i][k] = self.blocks[i].get(k, "") + d[k]
            self.add(d.get("text"))
        elif t == "message_stop":
            self.complete = True
        elif not sse:
            for i, b in enumerate(e["content"]):
                self.blocks[i] = b
                if b["type"] == "text":
                    self.add(b["text"])
                if b["type"] == "tool_use":
                    self.tool(i, b["id"], b["name"], json.dumps(b["input"]))
        reason = d.get("stop_reason") or e.get("stop_reason")
        if reason:
            self.reason = {"max_tokens": "length", "tool_use": "tool_calls"}.get(reason, "stop")

    def read_gemini(self, e, sse):
        self.usage.update(e.get("usageMetadata") or {})
        for c in e.get("candidates", [])[:1]:
            for b in c.get("content", {}).get("parts", []):
                self.raw.append(b)
                if not b.get("thought"):
                    self.add(b.get("text"))
                if f := b.get("functionCall"):
                    self.tool(len(self.calls), f.get("id"), f["name"], json.dumps(f.get("args", {})))
            if r := c.get("finishReason"):
                self.reason = {
                    "STOP": "stop",
                    "MAX_TOKENS": "length",
                    "SAFETY": "content_filter",
                    "RECITATION": "content_filter",
                }.get(r)
                self.complete = bool(self.reason)

    def finish(self):
        if not self.complete or not self.reason:
            raise ValueError("上游断流")
        message = {"role": "assistant", "content": self.text}
        if self.calls:
            if self.reason in ("length", "content_filter"):
                raise ValueError("工具生成未完成")
            self.reason = "tool_calls"
            message["tool_calls"] = []
            for i, c in self.calls.items():
                if (
                    (self.proto != "gemini" and not c["original"])
                    or not c["name"]
                    or not isinstance(json.loads(c["args"] or "{}"), dict)
                ):
                    raise ValueError("工具结果不完整")
                if self.proto == "claude":
                    self.blocks[i]["input"] = json.loads(c["args"] or "{}")
                message["tool_calls"].append(
                    dict(
                        type="function",
                        id=c["id"],
                        function=dict(name=c["name"], arguments=c["args"] or "{}"),
                    )
                )
            if self.proto == "claude":
                self.raw = list(self.blocks.values())
            if self.proto == "chat":
                self.raw = message | {
                    "tool_calls": [
                        f | {"id": c["original"]}
                        for c, f in zip(self.calls.values(), message["tool_calls"])
                    ]
                }
                if self.blocks:
                    self.raw["reasoning_content"] = self.blocks[0]
        return message

    def counts(self):
        return metrics(self.proto, self.usage)
