import asyncio
import importlib.resources
import json

from aiohttp import web

from duck import service

INDEX_HTML = (importlib.resources.files("duck") / "assets" / "index.html").read_text()

SVC_KEY = web.AppKey("duck.service", service.Service)
NODE_KEY = web.AppKey("duck.node", object)


def create_app(node) -> web.Application:
    svc = service.Service(node)
    app = web.Application()
    app[SVC_KEY] = svc
    app[NODE_KEY] = node
    add_routes(app.router)
    return app


def add_routes(routes) -> None:
    routes.add_get("/api/info", info)
    routes.add_get("/api/events", sse)
    routes.add_get("/api/categories", categories)
    routes.add_post("/api/categories", create_category)
    routes.add_get("/api/categories/{cid}/channels", channels)
    routes.add_post("/api/channels", create_channel)
    routes.add_get("/api/channels/{cid}/topics", topics)
    routes.add_post("/api/topics", create_topic)
    routes.add_post("/api/topics/{tid}/status", set_topic_status)
    routes.add_get("/api/topics/{tid}/comments", comments)
    routes.add_post("/api/comments", create_comment)
    routes.add_get("/api/topics/{tid}", topic_detail)
    routes.add_get("/api/peers", peers)
    routes.add_get("/", index)


def _json(data, status: int = 200) -> web.Response:
    return web.json_response(data, status=status)


def _svc(request) -> service.Service:
    return request.app[SVC_KEY]


async def _body(request) -> dict:
    try:
        return await request.json()
    except Exception:
        raise web.HTTPBadRequest(text='{"error": "invalid JSON"}', content_type="application/json")


async def info(request):
    return _json(_svc(request).info())


async def index(request):
    return web.Response(text=INDEX_HTML, content_type="text/html")


async def categories(request):
    return _json(_svc(request).list_categories())


async def create_category(request):
    body = await _body(request)
    try:
        row = _svc(request).create_category(body.get("name"), body.get("about", ""))
    except ValueError as exc:
        return _json({"error": str(exc)}, status=400)
    return _json(row, status=201)


async def channels(request):
    return _json(_svc(request).list_channels(request.match_info["cid"]))


async def create_channel(request):
    body = await _body(request)
    try:
        row = _svc(request).create_channel(
            body.get("category_id"), body.get("name"), body.get("kind"), body.get("about", "")
        )
    except ValueError as exc:
        return _json({"error": str(exc)}, status=400)
    return _json(row, status=201)


async def topics(request):
    return _json(_svc(request).list_topics(request.match_info["cid"]))


async def create_topic(request):
    body = await _body(request)
    try:
        row = _svc(request).create_topic(body.get("channel_id"), body.get("title"), body.get("body"))
    except ValueError as exc:
        return _json({"error": str(exc)}, status=400)
    return _json(row, status=201)


async def set_topic_status(request):
    body = await _body(request)
    try:
        row = _svc(request).set_topic_status(request.match_info["tid"], body.get("status"))
    except ValueError as exc:
        return _json({"error": str(exc)}, status=400)
    return _json(row)


async def comments(request):
    return _json(_svc(request).list_comments(request.match_info["tid"]))


async def topic_detail(request):
    try:
        return _json(_svc(request).topic(request.match_info["tid"]))
    except ValueError as exc:
        return _json({"error": str(exc)}, status=404)


async def create_comment(request):
    body = await _body(request)
    try:
        row = _svc(request).create_comment(body.get("topic_id"), body.get("body"))
    except ValueError as exc:
        return _json({"error": str(exc)}, status=400)
    return _json(row, status=201)


async def peers(request):
    return _json(_svc(request).peers())


async def sse(request):
    node = request.app[NODE_KEY]
    queue: asyncio.Queue = asyncio.Queue()

    def on_event(event: dict) -> None:
        queue.put_nowait(event)

    unsubscribe = node.subscribe(on_event)
    response = web.StreamResponse()
    response.headers["Content-Type"] = "text/event-stream"
    response.headers["Cache-Control"] = "no-cache"
    response.headers["Connection"] = "keep-alive"
    await response.prepare(request)
    try:
        while True:
            event = await queue.get()
            await response.write(f"data: {json.dumps(event)}\n\n".encode())
    except (asyncio.CancelledError, ConnectionError):
        pass
    finally:
        unsubscribe()
    return response