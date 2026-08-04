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
    a = await node.Node(
        bind_host="127.0.0.1", advertise_ip="127.0.0.1", display_name="me"
    ).start()
    b = await node.Node(
        bind_host="127.0.0.1", advertise_ip="127.0.0.1", display_name="other"
    ).start()

    assert a.mesh is not None
    assert b.mesh is not None
    a_mesh = a.mesh
    b_mesh = b.mesh
    if a.identity.node_id < b.identity.node_id:
        await a_mesh.connect(b.identity.node_id, b.advertise_addr)
    else:
        await b_mesh.connect(a.identity.node_id, a.advertise_addr)
    await wait_for(lambda: b.identity.node_id in a_mesh.sessions)

    ts = TestServer(server.create_app(a))
    await ts.start_server()
    client = TestClient(ts)
    await client.start_server()
    try:
        r = await client.get("/api/info")
        assert r.status == 200
        assert (await r.json())["display_name"] == "me"

        r = await client.post("/api/boards", json={"name": "Dev", "about": "eng"})
        assert r.status == 201
        board = await r.json()
        assert board["name"] == "Dev"

        r = await client.post("/api/boards", json={"name": ""})
        assert r.status == 400

        r = await client.post(
            "/api/threads",
            json={"board_id": board["id"], "title": "Hello", "body": "first thread"},
        )
        assert r.status == 201
        thread = await r.json()

        r = await client.post("/api/threads", json={"board_id": "nope", "title": "x"})
        assert r.status == 400

        r = await client.post(
            "/api/threads", json={"board_id": board["id"], "body": "no title here"}
        )
        assert r.status == 201
        derived = await r.json()
        assert derived["title"] == "no title here"

        r = await client.post("/api/threads", json={"board_id": board["id"]})
        assert r.status == 400

        r = await client.post(
            "/api/posts", json={"thread_id": thread["id"], "body": "first"}
        )
        assert r.status == 201

        r = await client.get(f"/api/threads/{thread['id']}")
        assert r.status == 200
        assert (await r.json())["title"] == "Hello"

        thread_r = await (await client.get(f"/api/boards/{board['id']}/threads")).json()
        assert {t["title"] for t in thread_r} == {"Hello", "no title here"}

        await wait_for(lambda: b.store.thread(thread["id"]) is not None)
        thread_data = b.store.thread(thread["id"])
        assert thread_data is not None
        assert thread_data["title"] == "Hello"
        await wait_for(lambda: b.store.posts(thread["id"]) != [])
    finally:
        await client.close()
        await ts.close()
        await a.stop()
        await b.stop()
