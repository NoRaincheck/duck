import argparse
import asyncio
import json

from aiohttp import web

from duck import node as node_mod, server, service


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="duck", description="Duck - a 4chan-style LAN messenger"
    )
    p.add_argument("--name", help="display name announced on the LAN")
    p.add_argument("--store", default="duck.db", help="SQLite database file")
    p.add_argument(
        "--relay-port", type=int, default=0, help="relay TCP port (default: random)"
    )
    p.add_argument("--iface", help="pin multicast discovery to a network interface")
    p.add_argument(
        "--peer", action="append", default=[], help="manual peer address host:port"
    )
    p.add_argument(
        "--wait",
        type=float,
        default=0.0,
        help="seconds to dwell for gossip after an action",
    )
    sub = p.add_subparsers(dest="cmd", required=True)

    run = sub.add_parser("run", help="run the web UI server")
    run.add_argument(
        "--http", default="127.0.0.1:9080", help="bind address for the web UI"
    )

    sub.add_parser("list", help="list boards and their threads")
    sub.add_parser("peers", help="list discovered peers")

    cb = sub.add_parser("create-board", help="create a board")
    cb.add_argument("name")
    cb.add_argument("--about", default="")

    th = sub.add_parser("post", help="start a thread in a board")
    th.add_argument("board_id")
    th.add_argument("body")
    th.add_argument(
        "--title", default=None, help="thread title (default: first chars of body)"
    )

    rp = sub.add_parser("reply", help="reply with a post in a thread")
    rp.add_argument("thread_id")
    rp.add_argument("body")
    return p


def _node(args) -> node_mod.Node:
    return node_mod.Node(
        store_path=args.store,
        display_name=args.name,
        relay_port=args.relay_port,
        advertise_ip=args.iface,
    )


def _print(data) -> None:
    if isinstance(data, str):
        print(data)
    else:
        print(json.dumps(data, indent=2))


async def _start(args, n, min_wait: float = 0.0) -> None:
    await n.start()
    for peer in args.peer:
        await n.mesh.connect_addr(peer)
    wait = max(args.wait, min_wait)
    if wait:
        await asyncio.sleep(wait)


def _tree(svc) -> str:
    lines = []
    for board in svc.list_boards():
        lines.append(f"[board] {board['name']}  ({board['about']})  {board['id']}")
        for t in svc.list_threads(board["id"]):
            lines.append(f"  [thread] {t['title']} by {t['author']}  {t['id']}")
    return "\n".join(lines) or "(empty)"


async def cmd_run(args) -> int:
    n = _node(args)
    await _start(args, n)
    host, _, port = args.http.rpartition(":")
    app = server.create_app(n)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, host, int(port))
    await site.start()
    print(
        f"Duck {n.identity.display_name} -> http://{args.http}  relay {n.advertise_addr}"
    )
    try:
        await asyncio.Event().wait()
    finally:
        await runner.cleanup()
        await n.stop()
    return 0


async def cmd_list(args) -> int:
    n = _node(args)
    svc = service.Service(n)
    try:
        await _start(args, n)
        print(_tree(svc))
    finally:
        await n.stop()
    return 0


async def cmd_peers(args) -> int:
    n = _node(args)
    svc = service.Service(n)
    try:
        await _start(args, n, min_wait=2.0)
        _print(svc.peers())
    finally:
        await n.stop()
    return 0


async def _one_shot(args, action) -> int:
    n = _node(args)
    svc = service.Service(n)
    try:
        await _start(args, n)
        result = action(svc)
        if result is not None:
            _print(result)
    except ValueError as exc:
        print(f"error: {exc}", file=__import__("sys").stderr)
        return 1
    finally:
        await n.stop()
    return 0


async def cmd_create_board(args) -> int:
    return await _one_shot(args, lambda svc: svc.create_board(args.name, args.about))


async def cmd_post(args) -> int:
    return await _one_shot(
        args, lambda svc: svc.create_thread(args.board_id, args.title, args.body)
    )


async def cmd_reply(args) -> int:
    return await _one_shot(args, lambda svc: svc.create_post(args.thread_id, args.body))


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    commands = {
        "run": cmd_run,
        "list": cmd_list,
        "peers": cmd_peers,
        "create-board": cmd_create_board,
        "post": cmd_post,
        "reply": cmd_reply,
    }
    return asyncio.run(commands[args.cmd](args))
