"""Translate native Chat Completions requests and normalize provider counters."""

import base64
import json
import re
from urllib.parse import quote, urlsplit


def headers(p, key):
    if p.protocol == "claude":
        return {"x-api-key": key, "anthropic-version": "2023-06-01"}
    if p.protocol == "gemini":
        return {"x-goog-api-key": key}
    return {"authorization": "Bearer " + key}


def metrics(proto, u):
    i, o, total, cache, write, think = [None] * 6
    if proto == "gemini":
        i, o, total, cache, think = (
            u.get(k)
            for k in [
                "promptTokenCount",
                "candidatesTokenCount",
                "totalTokenCount",
                "cachedContentTokenCount",
                "thoughtsTokenCount",
            ]
        )
        if o is not None:
            o += think or 0
    elif proto == "claude":
        i, o, cache, write = (
            u.get(k)
            for k in [
                "input_tokens",
                "output_tokens",
                "cache_read_input_tokens",
                "cache_creation_input_tokens",
            ]
        )
        if i is not None:
            i += (cache or 0) + (write or 0)
    else:
        a, b = (
            ("input_tokens", "output_tokens")
            if proto == "responses"
            else ("prompt_tokens", "completion_tokens")
        )
        i, o, total = u.get(a), u.get(b), u.get("total_tokens")
        cache = (u.get(a + "_details") or {}).get("cached_tokens")
        think = (u.get(b + "_details") or {}).get("reasoning_tokens")
    if total is None and None not in (i, o):
        total = i + o
    result = dict(input=i, output=o, total=total, cache=cache, write=write, reasoning=think)
    if any(x is not None and (type(x) != int or x < 0 or x > 2**53) for x in result.values()):
        raise ValueError("用量数据格式错误")
    return result


def image(url, proto):
    if not isinstance(url, str):
        raise ValueError("图片地址无效")
    if url.startswith("data:"):
        m = re.fullmatch(r"data:(image/(?:png|jpeg|webp|gif));base64,([A-Za-z0-9+/=]+)", url)
        if not m:
            raise ValueError("图片格式不支持")
        mime, raw = m.groups()
        base64.b64decode(raw, validate=True)
        if proto == "gemini":
            return {"inlineData": {"mimeType": mime, "data": raw}}
        if proto == "claude":
            return dict(type="image", source=dict(type="base64", media_type=mime, data=raw))
    else:
        u = urlsplit(url)
        if u.scheme != "https" or not u.hostname or u.username is not None:
            raise ValueError("图片请使用 HTTPS 或 Base64")
        if proto == "gemini":
            if u.hostname != "generativelanguage.googleapis.com":
                raise ValueError("Gemini 请传 Base64 或 Files API 图片")
            return {"fileData": {"fileUri": url}}
        if proto == "claude":
            return dict(type="image", source=dict(type="url", url=url))
    if proto == "chat":
        return {"type": "image_url", "image_url": {"url": url}}
    return {"type": "input_image", "image_url": url}


def parts(msg, proto):
    content = msg.get("content")
    if content is None:
        return []
    if isinstance(content, str):
        content = [dict(type="text", text=content)]
    result = []
    for block in content:
        if block["type"] == "image_url":
            result.append(image(block["image_url"]["url"], proto))
        elif block["type"] == "text":
            part = {"text": block["text"]}
            if proto == "responses":
                part["type"] = "output_text" if msg["role"] == "assistant" else "input_text"
            elif proto != "gemini":
                part["type"] = "text"
            result.append(part)
        else:
            raise ValueError("不支持的消息块")
    return result


def messages(proto, source, links):
    out, system = [], []

    def append(role, blocks):
        key = "parts" if proto == "gemini" else "content"
        if proto == "gemini" and role == "assistant":
            role = "model"
        if proto in ("gemini", "claude") and out and out[-1]["role"] == role:
            out[-1][key].extend(blocks)
        elif blocks:
            out.append({"role": role, key: blocks})

    for msg in source:
        role = msg["role"]
        calls = msg.get("tool_calls") or []
        if role not in ("developer", "system", "user", "assistant", "tool"):
            raise ValueError("不支持的角色")
        if proto == "chat":
            m = dict(msg)
            if isinstance(m.get("content"), list):
                parts(m, proto)
            if calls:
                link = links[calls[0]["id"]]
                m = link["raw"]
            if role == "tool":
                m["tool_call_id"] = links[msg["tool_call_id"]]["original"]
            out.append(m)
            continue
        if role in ("system", "developer") and proto != "responses":
            system.extend(parts(msg, proto))
            continue
        if role == "tool":
            link = links[msg["tool_call_id"]]
            value = msg["content"]
            if not isinstance(value, str):
                value = json.dumps(value, ensure_ascii=False)
            if proto == "responses":
                out.append(dict(type="function_call_output", call_id=link["original"], output=value))
            elif proto == "claude":
                append("user", [dict(type="tool_result", tool_use_id=link["original"], content=value)])
            else:
                f = {"name": link["name"], "response": {"result": value}}
                if link["original"]:
                    f["id"] = link["original"]
                append("user", [{"functionResponse": f}])
        elif calls:
            raw = links[calls[0]["id"]]["raw"]
            if proto == "responses":
                out.extend(raw)
            else:
                append("assistant", raw)
        else:
            append(role, parts(msg, proto))
    return out, system


def add_tools(proto, body, src):
    defs = [t["function"] for t in src.get("tools") or []]
    if not defs:
        return
    choice = src.get("tool_choice", "auto")
    name = choice["function"]["name"] if isinstance(choice, dict) else None
    parallel = src.get("parallel_tool_calls", True)
    if proto == "responses":
        body["tools"] = [{"type": "function", **f, "strict": f.get("strict", False)} for f in defs]
        body["tool_choice"] = {"type": "function", "name": name} if name else choice
        body["parallel_tool_calls"] = parallel
    elif proto == "claude":
        body["tools"] = [
            dict(
                name=f["name"],
                description=f.get("description", ""),
                input_schema=f.get("parameters", {"type": "object"}),
            )
            for f in defs
        ]
        body["tool_choice"] = (
            dict(type="tool", name=name)
            if name
            else dict(type="any" if choice == "required" else choice)
        )
        if not parallel and choice != "none":
            body["tool_choice"]["disable_parallel_tool_use"] = True
    elif proto == "gemini":
        body["tools"] = [
            {
                "functionDeclarations": [
                    dict(
                        name=f["name"],
                        description=f.get("description", ""),
                        parametersJsonSchema=f.get("parameters", {"type": "object"}),
                    )
                    for f in defs
                ]
            }
        ]
        config = {"mode": "ANY" if name or choice == "required" else choice.upper()}
        if name:
            config["allowedFunctionNames"] = [name]
        body["toolConfig"] = {"functionCallingConfig": config}


def prepare(p, src, links):
    proto = p.protocol
    ms, system = messages(proto, src["messages"], links)
    if not ms:
        raise ValueError("需要聊天消息")
    effort = p.effort if p.effort not in ("follow", "default") else None
    temp = {"temperature": p.temperature} if isinstance(p.temperature, float) else {}
    common = dict(model=p.model, stream=p.stream, **temp)
    if "top_p" in src and src["top_p"] is not None:
        common["top_p"] = src["top_p"]
    if proto == "chat":
        body = {
            k: v
            for k, v in src.items()
            if k
            not in (
                "temperature",
                "reasoning_effort",
                "stream_options",
                "max_tokens",
                "max_completion_tokens",
                "store",
            )
        }
        body.update(common, messages=ms)
        if p.stream:
            body["stream_options"] = {"include_usage": True}
        if effort:
            body["reasoning_effort"] = effort
        if p.max_tokens:
            body[
                "max_completion_tokens"
                if "max_completion_tokens" in src or p.model.startswith(("o1", "o3", "o4", "gpt-5"))
                else "max_tokens"
            ] = p.max_tokens
        path = "/chat/completions"
    elif proto == "responses":
        path = "/responses"
        body = dict(common, input=ms, store=False, include=["reasoning.encrypted_content"])
        if p.max_tokens:
            body["max_output_tokens"] = p.max_tokens
        if effort:
            body["reasoning"] = {"effort": effort}
    elif proto == "claude":
        path = "/messages"
        body = dict(common, messages=ms, max_tokens=p.max_tokens or 4096)
        if system:
            body["system"] = system
        if effort:
            body.update(thinking={"type": "adaptive"}, output_config={"effort": effort})
        if src.get("stop"):
            body["stop_sequences"] = [src["stop"]] if isinstance(src["stop"], str) else src["stop"]
    else:
        path = (
            "/models/"
            + quote(p.model.removeprefix("models/"), safe="")
            + (":streamGenerateContent?alt=sse" if p.stream else ":generateContent")
        )
        gen = temp.copy()
        body = {"contents": ms, "generationConfig": gen}
        if p.max_tokens:
            gen["maxOutputTokens"] = p.max_tokens
        if "top_p" in common:
            gen["topP"] = common["top_p"]
        if system:
            body["systemInstruction"] = {"parts": system}
        if effort:
            gen["thinkingConfig"] = {"thinkingLevel": effort.upper()}
        if p.budget is not None:
            gen["thinkingConfig"] = {"thinkingBudget": p.budget}
        if src.get("stop"):
            gen["stopSequences"] = [src["stop"]] if isinstance(src["stop"], str) else src["stop"]
    if proto != "chat":
        add_tools(proto, body, src)
    return p.base() + path, body
