import asyncio
import logging

from duck import wire

log = logging.getLogger("duck.peer")


class PeerSession:
    def __init__(self, mesh, reader, writer, addr):
        self.mesh = mesh
        self.reader = reader
        self.writer = writer
        self.addr = addr
        self.peer = None
        self._lock = asyncio.Lock()

    def peer_id(self) -> str | None:
        return self.peer.get("node_id") if self.peer else None

    async def send(self, msg: dict) -> None:
        async with self._lock:
            await wire.write_msg(self.writer, msg)

    async def send_events(self, event_list: list[dict]) -> None:
        await self.send({"type": "events", "events": event_list})

    async def send_sync(self, ids: set[str]) -> None:
        await self.send({"type": "sync", "ids": sorted(ids)})

    async def run(self) -> None:
        hello = self.mesh.hello_message()
        sync = {"type": "sync", "ids": sorted(self.mesh.store.event_ids())}
        try:
            await self.send(hello)
            await self.send(sync)
            while True:
                msg = await wire.read_msg(self.reader)
                await self.mesh.on_message(self, msg)
        except (asyncio.IncompleteReadError, ConnectionError, OSError):
            pass
        except wire.ProtocolError:
            pass
        finally:
            await self.close()

    async def close(self) -> None:
        await self.mesh.on_disconnect(self)
        self.writer.close()
        try:
            await self.writer.wait_closed()
        except (ConnectionError, OSError):
            pass