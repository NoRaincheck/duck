import asyncio

import pytest
from aiohttp.test_utils import TestClient, TestServer

from duck import node, server


async def wait_for(fn, timeout=3.0):
    async def _poll():
        while not fn():
            await asyncio.sleep(0.02)

    await asyncio.wait_for(_poll(), timeout)


@pytest.mark.asyncio
async def test_api_and_gossip():
    a = await node.Node(bind_host="127.0.0.1", advertise_ip="127.0.0.1", display_name="me").start()
    b = await node.Node(bind_host="127.0.0.1", advertise_ip="127.0.0.1", display_name="other").start()

    if a.identity.node_id < b.identity.node_id:
        await a.mesh.connect(b.identity.node_id, b.advertise_addr)
    else:
        await b.mesh.connect(a.identity.node_id, a.advertise_addr)
    await wait_for(lambda: b.identity.node_id in a.mesh.sessions)

    ts = TestServer(server.create_app(a))
    await ts.start_server()
    client = TestClient(ts)
    await client.start_server()
    try:
        r = await client.get("/api/info")
        assert r.status == 200
        assert (await r.json())["display_name"] == "me"

        r = await client.post("/api/categories", json={"name": "Dev", "about": "eng"})
        assert r.status == 201
        cat = await r.json()
        assert cat["name"] == "Dev"

        r = await client.post("/api/categories", json={"name": ""})
        assert r.status == 400

        r = await client.post("/api/channels", json={"category_id": cat["id"], "name": "bugs", "kind": "issue"})
        assert r.status == 201
        chan = await r.json()

        r = await client.post("/api/channels", json={"category_id": cat["id"], "name": "x", "kind": "nope"})
        assert r.status == 400

        r = await client.post("/api/topics", json={"channel_id": chan["id"], "title": "Bug here"})
        assert r.status == 201
        topic = await r.json()

        r = await client.post("/api/comments", json={"topic_id": topic["id"], "body": "fixed"})
        assert r.status == 201

        r = await client.post(f"/api/topics/{topic['id']}/status", json={"status": "closed"})
        assert r.status == 200
        assert (await r.json())["status"] == "closed"

        topics = await (await client.get(f"/api/channels/{chan['id']}/topics")).json()
        assert topics[0]["status"] == "closed"

        await wait_for(lambda: b.store.topic(topic["id"]) is not None)
        assert b.store.topic(topic["id"])["title"] == "Bug here"
        await wait_for(lambda: b.store.comments(topic["id"]) != [])
    finally:
        await client.close()
        await ts.close()
        await a.stop()
        await b.stop()