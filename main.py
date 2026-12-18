import argparse
import asyncio
import hashlib
import ipaddress
import logging
import msvcrt
import socket
import sys
from contextlib import ExitStack
from pathlib import Path

import uvicorn

from src.model_dial.server import app_for
from src.model_dial.store import Store


def bind(host, port):
    sock = socket.socket()
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        sock.bind((host, port))
        return sock
    except BaseException:
        sock.close()
        raise


async def main(args):
    hosts = ["127.0.0.1"]
    if args.lan:
        ip = ipaddress.IPv4Address(args.lan)
        if not any(
            ip in ipaddress.ip_network(r) for r in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")
        ):
            raise ValueError("请指定电脑内网 IPv4")
        hosts.append(str(ip))
    with ExitStack() as resources:
        if not (args.add or args.revoke or args.devices):
            args.data.mkdir(parents=True, exist_ok=True)
            lock = resources.enter_context((args.data / "service.lock").open("a+b"))
            lock.seek(0)
            try:
                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError:
                raise ValueError("该数据目录的网关正在运行，请先在原窗口按 Ctrl+C 停止。") from None
        async with Store(args.data) as store:
            await run(args, hosts, store)


async def run(args, hosts, store):
    if args.revoke:
        await store.revoke(args.revoke)
        print("已撤销指定设备")
        return
    devices = await store.db.execute_fetchall("SELECT id,name FROM devices WHERE revoked=0")
    if args.devices:
        for d in devices:
            print(d["id"], d["name"])
        return
    if args.add or not devices:
        if not sys.stdout.isatty():
            raise ValueError("请在本机交互窗口添加设备")
        d = await store.add(args.add or "Windows")
        print("请私密保存，令牌仅显示一次。设备", d["name"], d["id"])
        print("MCP Authorization: Bearer", d["mcp"])
        print("原生 API Key:", d["api"])
        if args.add:
            return
    saved = await store.one("SELECT value FROM installation WHERE name='port'")
    with ExitStack() as sockets:
        port = 0 if args.reset_port or not saved else int(saved[0])
        bound = []
        for host in hosts:
            sock = sockets.enter_context(bind(host, port))
            port = sock.getsockname()[1]
            bound.append(sock)
        await store.db.execute("INSERT OR REPLACE INTO installation VALUES('port',?)", (port,))
        await store.db.execute(
            """UPDATE requests SET status='interrupted',detail=json_set(detail,'$.status','interrupted') WHERE status='pending' """
        )
        config = uvicorn.Config(
            app_for(store, hosts, port),
            access_log=False,
            log_level="warning",
            proxy_headers=False,
            timeout_graceful_shutdown=5,
        )
        server = uvicorn.Server(config)

        async def ready():
            while not server.started and not server.should_exit:
                await asyncio.sleep(0.05)
            if not server.started:
                return
            print("调律 Model Dial 0.2.1 已启动。关闭请按 Ctrl+C")
            print(
                "公钥指纹 BLAKE2b-256",
                hashlib.blake2b(bytes(store.private.public_key), digest_size=32).hexdigest(),
            )
            for host in hosts:
                print(f"MCP http://{host}:{port}/mcp   API http://{host}:{port}/v1")
            print("设备管理请另开窗口运行 start.bat --add Android 或 --devices、--revoke 设备ID。")
            if len(hosts) > 1:
                print("仅限可信 Wi-Fi。HTTP 上的设备令牌、聊天和图片为明文。")

        task = asyncio.create_task(ready())
        try:
            await server.serve(sockets=bound)
        finally:
            task.cancel()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", type=Path, default=Path(__file__).resolve().parent / "data")
    parser.add_argument("--lan")
    parser.add_argument("--reset-port", action="store_true")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--devices", action="store_true")
    group.add_argument("--add")
    group.add_argument("--revoke")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    try:
        asyncio.run(main(parser.parse_args()))
    except KeyboardInterrupt:
        pass
    except OSError:
        sys.exit("网卡或端口不可用，请关闭旧服务或检查 IP，必要时用 --reset-port 重新绑定。")
    except ValueError as exc:
        sys.exit(str(exc))
