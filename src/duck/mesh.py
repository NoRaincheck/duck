import asyncio
import logging
import time

from duck import config, peer

log = logging.getLogger("duck.mesh")


class Mesh:
    def __init__(self, node):
        self.node = node
        self.store = node.store
        self.identity = node.identity
        self.sessions: dict[str, peer.PeerSession] = {}
        self.server = None
        self.relay_port = 0
        self._tasks: list[asyncio.Task] = []

    def hello_message(self) -> dict:
        return {
            "type": "hello",
            "node_id": self.identity.node_id,
            "display_name": self.identity.display_name,
            "addr": self.node.advertise_addr,
        }

    async def start_relay(self, host: str, port: int = 0) -> None:
        self.server = await asyncio.start_server(self._handle, host, port)
        sock = self.server.sockets[0]
        self.relay_port = sock.getsockname()[1]
        self._tasks.append(asyncio.get_running_loop().create_task(self._run()))

    async def _handle(self, reader, writer) -> None:
        addr = writer.get_extra_info("peername")
        session = peer.PeerSession(self, reader, writer, addr)
        await session.run()

    async def _run(self) -> None:
        while True:
            await asyncio.sleep(config.HEARTBEAT_INTERVAL)
            await self._reconcile()
            await self._maintain_connections()

    async def _reconcile(self) -> None:
        ids = self.store.event_ids()
        for session in list(self.sessions.values()):
            await session.send_sync(ids)

    async def _maintain_connections(self) -> None:
        for p in self.store.peers(time.time() - config.PEER_TTL):
            await self.connect(p["node_id"], p["addr"])

    async def connect(self, node_id: str, addr: str) -> None:
        if node_id == self.identity.node_id:
            return
        if node_id in self.sessions:
            return
        if self.identity.node_id >= node_id:
            return
        try:
            host, port = _split_addr(addr)
            reader, writer = await asyncio.open_connection(host, port)
        except OSError:
            return
        session = peer.PeerSession(self, reader, writer, addr)
        loop = asyncio.get_running_loop()
        loop.create_task(session.run())

    async def connect_addr(self, addr: str) -> bool:
        try:
            host, port = _split_addr(addr)
            reader, writer = await asyncio.open_connection(host, port)
        except OSError:
            return False
        session = peer.PeerSession(self, reader, writer, addr)
        asyncio.get_running_loop().create_task(session.run())
        return True

    def on_peer_announce(self, msg: dict) -> None:
        self.store.upsert_peer(
            msg["node_id"], msg["display_name"], msg["addr"], time.time()
        )

    async def on_message(self, session: peer.PeerSession, msg: dict) -> None:
        kind = msg.get("type")
        if kind == "hello":
            await self._on_hello(session, msg)
        elif kind == "sync":
            missing = self.store.event_ids() - set(msg.get("ids", []))
            if missing:
                await session.send_events(self.store.events_by_id(missing))
        elif kind == "events":
            for event in msg.get("events", []):
                self.node.ingest(event, origin=session.peer_id())

    async def _on_hello(self, session: peer.PeerSession, msg: dict) -> None:
        node_id = msg.get("node_id")
        if not node_id or node_id == self.identity.node_id:
            await session.close()
            return
        self.store.upsert_peer(
            node_id, msg.get("display_name", ""), msg.get("addr", ""), time.time()
        )
        session.peer = msg
        existing = self.sessions.get(node_id)
        if existing and existing is not session:
            await session.close()
            return
        self.sessions[node_id] = session

    def broadcast(self, event: dict, exclude: str | None = None) -> None:
        for session in list(self.sessions.values()):
            if exclude and session.peer_id() == exclude:
                continue
            try:
                asyncio.create_task(session.send_events([event]))
            except RuntimeError:
                pass

    async def on_disconnect(self, session: peer.PeerSession) -> None:
        pid = session.peer_id()
        if pid and self.sessions.get(pid) is session:
            del self.sessions[pid]

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            try:
                await task
            except asyncio.CancelledError:
                pass
        for session in list(self.sessions.values()):
            await session.close()
        if self.server:
            self.server.close()
            await self.server.wait_closed()


def _split_addr(addr: str) -> tuple[str, int]:
    host, _, port = addr.rpartition(":")
    return host, int(port)
