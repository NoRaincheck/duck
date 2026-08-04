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
    routes.add_get("/api/boards", boards)
    routes.add_post("/api/boards", create_board)
    routes.add_get("/api/boards/{bid}/threads", threads)
    routes.add_post("/api/threads", create_thread)
    routes.add_get("/api/threads/{tid}", thread_detail)
    routes.add_get("/api/threads/{tid}/posts", posts)
    routes.add_post("/api/posts", create_post)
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
        raise web.HTTPBadRequest(
            text='{"error": "invalid JSON"}', content_type="application/json"
        )


async def info(request):
    return _json(_svc(request).info())


async def index(request):
    return web.Response(text=INDEX_HTML, content_type="text/html")


async def boards(request):
    return _json(_svc(request).list_boards())


async def create_board(request):
    body = await _body(request)
    try:
        row = _svc(request).create_board(body.get("name"), body.get("about", ""))
    except ValueError as exc:
        return _json({"error": str(exc)}, status=400)
    return _json(row, status=201)


async def threads(request):
    try:
        return _json(_svc(request).list_threads(request.match_info["bid"]))
    except ValueError as exc:
        return _json({"error": str(exc)}, status=404)


async def create_thread(request):
    body = await _body(request)
    try:
        row = _svc(request).create_thread(
            body.get("board_id"), body.get("title"), body.get("body")
        )
    except ValueError as exc:
        return _json({"error": str(exc)}, status=400)
    return _json(row, status=201)


async def posts(request):
    return _json(_svc(request).list_posts(request.match_info["tid"]))


async def thread_detail(request):
    try:
        return _json(_svc(request).thread(request.match_info["tid"]))
    except ValueError as exc:
        return _json({"error": str(exc)}, status=404)


async def create_post(request):
    body = await _body(request)
    try:
        row = _svc(request).create_post(body.get("thread_id"), body.get("body"))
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
    except asyncio.CancelledError, ConnectionError:
        pass
    finally:
        unsubscribe()
    return response
