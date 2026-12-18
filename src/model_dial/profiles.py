from typing import Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

Protocol = Literal["chat", "responses", "claude", "gemini"]


def model_id(value, protocol):
    # For Chat, Responses and Messages IDs are opaque JSON values, including provider tags.
    if not isinstance(value, str) or not value.isprintable() or not value.strip() or len(value) > 1024:
        raise ValueError("模型 ID 为空、过长或含控制字符")
    if value != value.strip() or "\\" in value or any(part in (".", "..") for part in value.split("/")):
        raise ValueError("模型 ID 含无效路径或首尾空格")
    if protocol == "gemini" and not value.removeprefix("models/").strip("/"):
        raise ValueError("Gemini 模型 ID 缺少名称")
    return value


def capabilities(protocol, model):
    m = model.lower().split("/")[-1]
    levels = ["low", "medium", "high"]
    budget_min = budget_max = None
    can_disable = False
    rule, budget, temp = "unverified", False, 2
    if protocol == "gemini":
        if m.startswith("gemini-2.5"):
            budget, levels, rule = True, [], "budget"
            is_pro = "pro" in m
            budget_min = 128 if is_pro else (512 if "lite" in m else 1)
            budget_max = 32768 if is_pro else 24576
            can_disable = not is_pro
        elif m.startswith("gemini-3"):
            levels = ["low", "high"] if m.startswith("gemini-3-pro") else ["low", "medium", "high"]
            if "flash" in m:
                levels.insert(0, "minimal")
            rule = "level"
        else:
            levels.insert(0, "minimal")
    elif protocol == "claude":
        temp = 1
        if m.startswith(("claude-opus-4-6", "claude-sonnet-4-6", "claude-opus-4-7")):
            rule = "adaptive"
            if "4-7" in m:
                levels.append("xhigh")
                temp = None
            if "opus" in m:
                levels.append("max")
        elif m.startswith(("claude-3", "claude-haiku-4", "claude-sonnet-4-5")):
            rule, levels = "plain", []
        else:
            levels.extend(["xhigh", "max"])
    elif m.startswith(("gpt-4", "gpt-3.5")):
        levels, rule = [], "plain"
    elif m.startswith(("o1", "o3", "o4", "gpt-5")):
        rule = "reasoning"
        if m.startswith(("gpt-5.1", "gpt-5.2", "gpt-5.4", "gpt-5.5")):
            levels.insert(0, "none")
            rule = "temp_none_only"
            if not m.startswith("gpt-5.1"):
                levels.append("xhigh")
        else:
            temp = None
            if m.startswith("gpt-5"):
                levels.insert(0, "minimal")
    else:
        levels = ["none", "minimal", *levels, "xhigh", "max"]
    return dict(
        levels=levels,
        budget=budget,
        budget_min=budget_min,
        budget_max=budget_max,
        can_disable=can_disable,
        rule=rule,
        temperature_max=temp,
        features={
            key: "unverified" if rule == "unverified" else "protocol"
            for key in ["image", "tools", "stream"]
        },
    )


class Tuning(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    temperature: Literal["follow", "default"] | float = "follow"
    effort: str = Field(default="follow", max_length=16)
    budget: int | None = Field(default=None, ge=0, le=32768)
    max_tokens: int | None = Field(default=None, ge=1, le=1000000)
    stream: bool = True

    @field_validator("temperature", mode="before")
    @classmethod
    def number(cls, v):
        if isinstance(v, bool):
            raise ValueError("温度应为数字")
        return v


class Profile(Tuning):
    name: str = Field(min_length=1, max_length=80)
    protocol: Protocol
    model: str = Field(min_length=1, max_length=1024)
    url: str = Field(max_length=1024)

    @model_validator(mode="after")
    def check(self):
        u = urlsplit(self.url)
        if (
            not self.name.strip()
            or not u.hostname
            or u.username is not None
            or u.query
            or u.fragment
            or "\\" in self.url
            or any(ord(x) <= 32 for x in self.url)
            or ".." in u.path.split("/")
            or not (
                u.scheme == "https"
                or (u.scheme == "http" and u.hostname in ("localhost", "127.0.0.1", "::1"))
            )
        ):
            raise ValueError("填写 HTTPS 上游地址或本机测试地址，不能包含凭据或查询参数")
        if not (u.port is None or 1 <= u.port <= 65535):
            raise ValueError("端口无效")
        model_id(self.model, self.protocol)
        cap = capabilities(self.protocol, self.model)
        if self.effort not in ["follow", "default", *cap["levels"]]:
            raise ValueError("该模型不支持所选思考深度")
        if self.budget is not None and (not cap["budget"] or self.effort != "default"):
            raise ValueError("该模型或深度不支持思考预算")
        if self.budget is not None and not (
            cap["budget_min"] <= self.budget <= cap["budget_max"]
            or (cap["can_disable"] and self.budget == 0)
        ):
            raise ValueError("思考预算超出该模型范围")
        if isinstance(self.temperature, float):
            top = cap["temperature_max"]
            if top is None or not 0 <= self.temperature <= top:
                raise ValueError("温度超出模型允许范围")
            if cap["rule"] == "temp_none_only" and self.effort not in ("none", "follow"):
                raise ValueError("此模型自定义温度需要关闭推理")
        return self

    def base(self):
        return self.url.rstrip("/") + (
            ""
            if urlsplit(self.url).path.strip("/")
            else ("/v1beta" if self.protocol == "gemini" else "/v1")
        )


def effective(p, data):
    values = p.model_dump()
    for key, field in [("temperature", "temperature"), ("effort", "reasoning_effort")]:
        if values[key] == "follow":
            values[key] = data.get(field) if data.get(field) is not None else "default"
    if values["max_tokens"] is None:
        values["max_tokens"] = data.get("max_completion_tokens") or data.get("max_tokens")
    values["stream"] = p.stream and data.get("stream") is True
    return Profile(**values)
