import asyncio

import pytest

from duck import events, node


async def wait_for(fn, timeout=3.0):
    async def _poll():
        while not fn():
            await asyncio.sleep(0.02)
        return True

    await asyncio.wait_for(_poll(), timeout)


async def make_node(display_name):
    n = node.Node(bind_host="127.0.0.1", advertise_ip="127.0.0.1", display_name=display_name)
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

        a.publish("category.create", {"id": "cat", "name": "Dev"})
        await wait_for(lambda: b.store.category("cat") is not None)
        assert b.store.category("cat")["name"] == "Dev"

        b.publish(
            "topic.create",
            {"id": "tp", "channel_id": "ch", "title": "Hello", "author": "beta"},
        )
        await wait_for(lambda: a.store.topic("tp") is not None)
        assert a.store.topic("tp")["title"] == "Hello"
    finally:
        await a.stop()
        await b.stop()


@pytest.mark.asyncio
async def test_history_sync_on_connect():
    a = await make_node("alpha")
    b = await make_node("beta")
    try:
        a.publish("category.create", {"id": "cat", "name": "History"})
        a.publish(
            "comment.create",
            {"id": "cm", "topic_id": "tp", "body": "before connect", "author": "alpha"},
        )

        await connect_pair(a, b)

        await wait_for(lambda: b.store.category("cat") is not None)
        await wait_for(lambda: b.store.comments("tp") != [])
        assert b.store.comments("tp")[0]["body"] == "before connect"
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

        a.publish("category.create", {"id": "cat", "name": "Mesh"})
        await wait_for(lambda: b.store.category("cat") is not None and c.store.category("cat") is not None)

        await b.stop()
        await wait_for(lambda: b.identity.node_id not in a.mesh.sessions)

        a.publish("topic.create", {"id": "tp", "channel_id": "ch", "title": "After drop", "author": "alpha"})
        await wait_for(lambda: c.store.topic("tp") is not None)
        assert c.store.topic("tp")["title"] == "After drop"
    finally:
        await a.stop()
        await c.stop()