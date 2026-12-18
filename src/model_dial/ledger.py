import datetime as dt
import json

from pydantic import BaseModel, ConfigDict, Field


class Filter(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    start: float = 0
    end: float = 1e12
    device: str = ""
    profile: str = ""
    status: str = ""
    model: str = ""
    chain: str = ""
    offset: int = Field(default=0, ge=-840, le=840)

    def where(self):
        sql = "started>=? AND started<?"
        args = [self.start, self.end]
        for key in ("device", "profile", "model", "status", "chain"):
            if value := getattr(self, key):
                sql += " AND json_extract(detail,'$.chain')=?" if key == "chain" else f" AND {key}=?"
                args.append(value)
        return sql, args


async def record(store, r):
    args = [r[k] for k in ("uid", "started", "device", "profile", "model", "status")] + [
        json.dumps(r, ensure_ascii=False)
    ]
    async with store.write():
        await store.db.execute(
            """INSERT INTO requests(uid,started,device,profile,model,status,detail) VALUES(?,?,?,?,?,?,?)
         ON CONFLICT(uid) DO UPDATE SET status=excluded.status, detail=excluded.detail""",
            args,
        )


async def listing(store, q, cursor, limit):
    where, args = q.where()
    async with store.lock:
        rows = await store.db.execute_fetchall(
            f"SELECT seq,detail FROM requests WHERE {where} AND seq<? ORDER BY seq DESC LIMIT ?",
            (*args, cursor or 2**63 - 1, limit + 1),
        )
        options = await store.db.execute_fetchall(
            "SELECT DISTINCT device, json_extract(detail,'$.device_name'),profile,json_extract(detail,'$.name'),model FROM requests ORDER BY seq DESC LIMIT 400"
        )
    return dict(
        items=[json.loads(r[1]) for r in rows[:limit]],
        cursor=rows[limit - 1][0] if len(rows) > limit else None,
        options=[list(r) for r in options],
    )


async def summary(store, q):
    where, args = q.where()
    counts = {}
    metrics = ["input", "output", "total", "cache", "write", "reasoning", "ttft", "speed"]
    for k in metrics:
        counts[k] = [0, 0]
    n = hits = paired = cache = 0
    groups = {"models": {}, "devices": {}, "trend": {}, "statuses": {}}
    unit = (
        "%H:00" if q.end - q.start <= 86400 else ("%Y-%m" if q.end - q.start > 86400 * 100 else "%m-%d")
    )
    # A separate reader keeps the write queue free during longer reports.
    import aiosqlite

    async with aiosqlite.connect(store.root / "dial.sqlite3") as db:
        async with db.execute(
            f"SELECT detail FROM requests WHERE {where} ORDER BY started", args
        ) as cur:
            async for (raw,) in cur:
                r = json.loads(raw)
                n += 1
                for k in metrics:
                    if r.get(k) is not None:
                        counts[k][0] += r[k]
                        counts[k][1] += 1
                if r.get("cache") is not None:
                    hits += int(r["cache"] > 0)
                    if r.get("input") is not None:
                        paired += r["input"]
                        cache += r["cache"]
                stamp = dt.datetime.fromtimestamp(
                    r["started"] + q.offset * 60, dt.timezone.utc
                ).strftime(unit)
                for group, key in [
                    ("models", r["model"]),
                    ("devices", r["device_name"] + " / " + r["device"][:4]),
                    ("trend", stamp),
                ]:
                    item = groups[group].setdefault(
                        key, {"count": 0, "input": None, "output": None, "cache": None, "total": None}
                    )
                    item["count"] += 1
                    for k in ("input", "output", "cache", "total"):
                        if r.get(k) is not None:
                            item[k] = (item[k] or 0) + r[k]
                states = groups["statuses"]
                states[r["status"]] = states.get(r["status"], 0) + 1
    result = {k: (s / c if k in ("ttft", "speed") else s) if c else None for k, (s, c) in counts.items()}
    return dict(
        total_requests=n,
        coverage={k: c for k, (_, c) in counts.items()},
        hit_rate=hits / counts["cache"][1] if counts["cache"][1] else None,
        cache_ratio=cache / paired if paired else None,
        **result,
        **groups,
    )
