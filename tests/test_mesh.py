import asyncio

import pytest

from duck import node


async def wait_for(fn, timeout=3.0):
    async def _poll():
        while not fn():
            await asyncio.sleep(0.02)
        return True

    await asyncio.wait_for(_poll(), timeout)


async def make_node(display_name):
    n = node.Node(
        bind_host="127.0.0.1", advertise_ip="127.0.0.1", display_name=display_name
    )
    await n.start()
    return n


async def connect_pair(a, b):
    if a.identity.node_id < b.identity.node_id:
        await a.mesh.connect(b.identity.node_id, b.advertise_addr)
    else:
        await b.mesh.connect(a.identity.node_id, a.advertise_addr)
    await wait_for(lambda: a.identity.node_id in b.mesh.sessions)
    await wait_for(lambda: b.identity.node_id in a.mesh.sessions)


@pytest.mark.asyncio
async def test_live_gossip_between_two_nodes():
    a = await make_node("alpha")
    b = await make_node("beta")
    try:
        await connect_pair(a, b)

        a.publish("board.create", {"id": "b", "name": "Dev"})
        await wait_for(lambda: b.store.board("b") is not None)
        assert b.store.board("b")["name"] == "Dev"

        b.publish(
            "thread.create",
            {"id": "th", "board_id": "b", "title": "Hello", "author": "beta"},
        )
        await wait_for(lambda: a.store.thread("th") is not None)
        assert a.store.thread("th")["title"] == "Hello"
    finally:
        await a.stop()
        await b.stop()


@pytest.mark.asyncio
async def test_history_sync_on_connect():
    a = await make_node("alpha")
    b = await make_node("beta")
    try:
        a.publish("board.create", {"id": "b", "name": "History"})
        a.publish(
            "post.create",
            {
                "id": "po",
                "thread_id": "th",
                "body": "before connect",
                "author": "alpha",
            },
        )

        await connect_pair(a, b)

        await wait_for(lambda: b.store.board("b") is not None)
        await wait_for(lambda: b.store.posts("th") != [])
        assert b.store.posts("th")[0]["body"] == "before connect"
    finally:
        await a.stop()
        await b.stop()


@pytest.mark.asyncio
async def test_self_heal_after_disconnect():
    a = await make_node("alpha")
    b = await make_node("beta")
    c = await make_node("gamma")
    try:
        await connect_pair(a, b)
        await connect_pair(a, c)

        a.publish("board.create", {"id": "b", "name": "Mesh"})
        await wait_for(
            lambda: b.store.board("b") is not None and c.store.board("b") is not None
        )

        await b.stop()
        await wait_for(lambda: b.identity.node_id not in a.mesh.sessions)

        a.publish(
            "thread.create",
            {"id": "th", "board_id": "b", "title": "After drop", "author": "alpha"},
        )
        await wait_for(lambda: c.store.thread("th") is not None)
        assert c.store.thread("th")["title"] == "After drop"
    finally:
        await a.stop()
        await c.stop()
