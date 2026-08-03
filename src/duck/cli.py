import argparse
import asyncio
import json

from aiohttp import web

from duck import node as node_mod, server, service


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="duck", description="Duck - a forum-based LAN messenger")
    p.add_argument("--name", help="display name announced on the LAN")
    p.add_argument("--store", default="duck.db", help="SQLite database file")
    p.add_argument("--relay-port", type=int, default=0, help="relay TCP port (default: random)")
    p.add_argument("--iface", help="pin multicast discovery to a network interface")
    p.add_argument("--peer", action="append", default=[], help="manual peer address host:port")
    p.add_argument("--wait", type=float, default=0.0, help="seconds to dwell for gossip after an action")
    sub = p.add_subparsers(dest="cmd", required=True)

    run = sub.add_parser("run", help="run the web UI server")
    run.add_argument("--http", default="127.0.0.1:9080", help="bind address for the web UI")

    sub.add_parser("list", help="list the forum hierarchy")
    sub.add_parser("peers", help="list discovered peers")

    cc = sub.add_parser("create-category", help="create a category")
    cc.add_argument("name")

    ch = sub.add_parser("create-channel", help="create a channel")
    ch.add_argument("category_id")
    ch.add_argument("name")
    ch.add_argument("--kind", choices=service.CHANNEL_KINDS, default="announcement")
    ch.add_argument("--about", default="")

    tp = sub.add_parser("post", help="create a topic")
    tp.add_argument("channel_id")
    tp.add_argument("title")
    tp.add_argument("--body", default="")

    cm = sub.add_parser("comment", help="comment on a topic")
    cm.add_argument("topic_id")
    cm.add_argument("body")

    st = sub.add_parser("status", help="set a topic's status")
    st.add_argument("topic_id")
    st.add_argument("status", choices=service.TOPIC_STATUSES)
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


def _hierarchy(svc) -> str:
    lines = []
    for cat in svc.list_categories():
        lines.append(f"[category] {cat['name']}  ({cat['about']})")
        for ch in svc.list_channels(cat["id"]):
            lines.append(f"  [channel] {ch['name']} ({ch['kind']})  {ch['id']}")
            for t in svc.list_topics(ch["id"]):
                lines.append(f"    [topic] {t['title']} ({t['status']}) by {t['author']}  {t['id']}")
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
    print(f"Duck {n.identity.display_name} -> http://{args.http}  relay {n.advertise_addr}")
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
        print(_hierarchy(svc))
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


async def cmd_create_category(args) -> int:
    return await _one_shot(args, lambda svc: svc.create_category(args.name))


async def cmd_create_channel(args) -> int:
    return await _one_shot(
        args, lambda svc: svc.create_channel(args.category_id, args.name, args.kind, args.about)
    )


async def cmd_post(args) -> int:
    return await _one_shot(args, lambda svc: svc.create_topic(args.channel_id, args.title, args.body))


async def cmd_comment(args) -> int:
    return await _one_shot(args, lambda svc: svc.create_comment(args.topic_id, args.body))


async def cmd_status(args) -> int:
    return await _one_shot(args, lambda svc: svc.set_topic_status(args.topic_id, args.status))


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    commands = {
        "run": cmd_run,
        "list": cmd_list,
        "peers": cmd_peers,
        "create-category": cmd_create_category,
        "create-channel": cmd_create_channel,
        "post": cmd_post,
        "comment": cmd_comment,
        "status": cmd_status,
    }
    return asyncio.run(commands[args.cmd](args))