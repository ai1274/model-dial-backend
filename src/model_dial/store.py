import asyncio
import hashlib
import json
import secrets
from contextlib import asynccontextmanager

import aiosqlite
import win32crypt
from nacl.exceptions import CryptoError
from nacl.public import PrivateKey, SealedBox

from .profiles import Profile


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def protect(raw):
    return win32crypt.CryptProtectData(raw, "Model Dial", None, None, None, 1)


def reveal(blob):
    return win32crypt.CryptUnprotectData(blob, None, None, None, 1)[1]


def public(row):
    return dict(json.loads(row["config"]), id=row["id"], version=row["version"], has_key=True)


SCHEMA = """
PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS schema_versions(version INTEGER PRIMARY KEY);
INSERT OR IGNORE INTO schema_versions VALUES(1);
CREATE TABLE IF NOT EXISTS installation(name TEXT PRIMARY KEY,value BLOB);
CREATE TABLE IF NOT EXISTS devices(id TEXT PRIMARY KEY,name TEXT,mcp TEXT UNIQUE,api TEXT UNIQUE,revoked INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS profiles(id TEXT PRIMARY KEY,version INTEGER);
CREATE TABLE IF NOT EXISTS profile_versions(id TEXT REFERENCES profiles ON DELETE CASCADE,version INTEGER,config TEXT,secret BLOB,PRIMARY KEY(id,version));
CREATE TABLE IF NOT EXISTS device_settings(device TEXT PRIMARY KEY REFERENCES devices,id TEXT,version INTEGER,tuning TEXT,FOREIGN KEY(id,version) REFERENCES profile_versions);
CREATE TABLE IF NOT EXISTS requests(seq INTEGER PRIMARY KEY,uid TEXT UNIQUE,started REAL,device TEXT,profile TEXT,model TEXT,status TEXT,detail TEXT);
CREATE INDEX IF NOT EXISTS periods ON requests(started);
"""


class Store:
    def __init__(self, root):
        self.root = root
        self.lock = asyncio.Lock()

    async def __aenter__(self):
        self.root.mkdir(parents=True, exist_ok=True)
        self.db = await aiosqlite.connect(self.root / "dial.sqlite3", isolation_level=None)
        self.db.row_factory = aiosqlite.Row
        try:
            await self.db.executescript(SCHEMA)
            await self.db.execute(
                "INSERT OR IGNORE INTO installation VALUES(?,?)",
                ("private", protect(bytes(PrivateKey.generate()))),
            )
            self.private = PrivateKey(
                reveal((await self.one("SELECT value FROM installation WHERE name='private'"))[0])
            )
            return self
        except BaseException:
            await self.db.close()
            raise

    async def __aexit__(self, *a):
        await self.db.close()

    async def one(self, sql, *args):
        async with self.db.execute(sql, args) as cur:
            return await cur.fetchone()

    @asynccontextmanager
    async def write(self):
        async with self.lock:
            try:
                await self.db.execute("BEGIN IMMEDIATE")
                yield
                await self.db.commit()
            except BaseException:
                await self.db.rollback()
                raise

    async def add(self, name):
        if not name.strip() or len(name) > 64 or not name.isprintable():
            raise ValueError("设备名称无效")
        d = dict(
            id=secrets.token_hex(8),
            name=name,
            mcp=secrets.token_urlsafe(32),
            api=secrets.token_urlsafe(32),
        )
        async with self.write():
            await self.db.execute(
                "INSERT INTO devices(id,name,mcp,api) VALUES(?,?,?,?)",
                (d["id"], name, digest(d["mcp"]), digest(d["api"])),
            )
        return d

    async def revoke(self, d):
        async with self.write():
            await self.db.execute("UPDATE devices SET revoked=1 WHERE id=?", (d,))
            await self.db.execute("DELETE FROM device_settings WHERE device=?", (d,))

    async def auth(self, token, scope):
        if scope not in ("api", "mcp") or not token:
            return None
        async with self.lock:
            r = await self.one(
                f"SELECT id,name,api FROM devices WHERE {scope}=? AND revoked=0", digest(token)
            )
            return dict(r) if r else None

    async def rotate(self, d, expected):
        token = secrets.token_urlsafe(32)
        async with self.write():
            cur = await self.db.execute(
                "UPDATE devices SET api=? WHERE id=? AND api=? AND revoked=0",
                (digest(token), d, expected),
            )
            if not cur.rowcount:
                raise ValueError("令牌已更改，请刷新")
        return {"token": token, "fingerprint": digest(token)}

    async def version(self, id, v):
        r = await self.one("SELECT * FROM profile_versions WHERE id=? AND version=?", id, v)
        if not r:
            raise ValueError("找不到指定方案版本")
        return r

    async def secret(self, p, seal, id="", v=0):
        if seal:
            try:
                url, proto, key = json.loads(SealedBox(self.private).decrypt(bytes.fromhex(seal)))
                if (
                    (url, proto) != (p.url, p.protocol)
                    or not isinstance(key, str)
                    or not key.isascii()
                    or not key.isprintable()
                    or not 1 <= len(key.strip()) <= 4096
                ):
                    raise ValueError
            except (CryptoError, ValueError, TypeError):
                raise ValueError("密钥或目标不匹配，请重新填写") from None
            if await self.one("SELECT 1 FROM devices WHERE mcp=? OR api=?", digest(key), digest(key)):
                raise ValueError("请使用上游 API Key")
            return protect(key.encode())
        if not id:
            raise ValueError("请输入上游密钥")
        old = await self.version(id, v)
        config = json.loads(old["config"])
        if config["url"] != p.url or config["protocol"] != p.protocol:
            raise ValueError("地址或协议已变更，请重新填写密钥")
        return old["secret"]

    async def save(self, p, seal="", id="", v=0, copy=False):
        async with self.write():
            secret = await self.secret(p, seal, id, v)
            if not id or copy:
                id, v = secrets.token_hex(8), 0
                await self.db.execute("INSERT INTO profiles VALUES(?,0)", (id,))
            cur = await self.db.execute(
                "UPDATE profiles SET version=version+1 WHERE id=? AND version=?", (id, v)
            )
            if not cur.rowcount:
                raise ValueError("版本冲突，请刷新或另存为新方案")
            await self.db.execute(
                "INSERT INTO profile_versions VALUES(?,?,?,?)", (id, v + 1, p.model_dump_json(), secret)
            )
            return public(await self.version(id, v + 1))

    async def delete(self, id, v):
        async with self.write():
            if await self.one("SELECT 1 FROM device_settings WHERE id=?", id):
                raise ValueError("有设备仍在使用这个方案")
            if not (
                await self.db.execute("DELETE FROM profiles WHERE id=? AND version=?", (id, v))
            ).rowcount:
                raise ValueError("版本冲突，请刷新")
            return {"deleted": True}

    async def activate(self, d, id, v):
        async with self.write():
            r = await self.version(id, v)
            await self.db.execute(
                "INSERT OR REPLACE INTO device_settings VALUES(?,?,?,NULL)", (d, id, v)
            )
            return public(r)

    async def override(self, d, id, v, tuning):
        async with self.write():
            r = await self.version(id, v)
            if tuning:
                Profile(**(json.loads(r["config"]) | tuning.model_dump()))
            cur = await self.db.execute(
                "UPDATE device_settings SET tuning=? WHERE device=? AND id=? AND version=?",
                (tuning.model_dump_json() if tuning else None, d, id, v),
            )
            if not cur.rowcount:
                raise ValueError("当前方案已变化，请刷新")
            return {"applied": True}

    async def _current(self, d, internal=False):
        row = await self.one(
            "SELECT * FROM device_settings JOIN profile_versions USING(id,version) WHERE device=?", d
        )
        if not row:
            return None
        item = public(row) | json.loads(row["tuning"] or "{}") | {"adjusted": bool(row["tuning"])}
        if internal:
            item["secret"] = row["secret"]
        return item

    async def current(self, d):
        async with self.lock:
            return await self._current(d, True)

    async def profiles(self, d):
        async with self.lock:
            rows = await self.db.execute_fetchall(
                "SELECT * FROM profiles JOIN profile_versions USING(id,version) ORDER BY profiles.rowid DESC"
            )
            return {"profiles": [public(r) for r in rows], "active": await self._current(d)}
