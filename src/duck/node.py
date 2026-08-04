import logging
import socket
import time
from typing import Self

from duck import (
    config,
    discovery,
    events,
    identity as identity_mod,
    mesh,
    store as store_mod,
)

log = logging.getLogger("duck.node")


def local_ip() -> str:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.connect(("8.8.8.8", 80))
        return sock.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        sock.close()


class Node:
    def __init__(
        self,
        *,
        store_path: str = ":memory:",
        display_name: str | None = None,
        bind_host: str = "0.0.0.0",
        relay_port: int = 0,
        advertise_ip: str | None = None,
    ):
        self.store = store_mod.Store(store_path)
        self.identity = identity_mod.Identity(self.store, display_name)
        self.bind_host = bind_host
        self.relay_port = relay_port
        self.advertise_ip = advertise_ip
        self.advertise_addr = ""
        self.mesh: mesh.Mesh | None = None
        self.disco: discovery.Discovery | None = None
        self._subscribers: list = []

    def subscribe(self, fn):
        self._subscribers.append(fn)
        return lambda: self._subscribers.remove(fn)

    def _notify(self, event: dict) -> None:
        for fn in self._subscribers:
            fn(event)

    def ingest(self, event: dict, origin: str | None = None) -> bool:
        if not self.store.ingest(event):
            return False
        if self.mesh:
            self.mesh.broadcast(event, exclude=origin)
        self._notify(event)
        return True

    def publish(self, kind: str, payload: dict) -> dict:
        event = events.make_event(kind, self.identity.node_id, payload)
        self.ingest(event, origin=None)
        return event

    async def start(self) -> Self:
        self.advertise_ip = self.advertise_ip or local_ip()
        self.mesh = mesh.Mesh(self)
        await self.mesh.start_relay(self.bind_host, self.relay_port)
        self.advertise_addr = f"{self.advertise_ip}:{self.mesh.relay_port}"
        self.disco = discovery.Discovery(self.identity, self.advertise_addr)
        self.disco.on_peer = self.mesh.on_peer_announce
        await self.disco.start()
        return self

    def peers(self) -> list[dict]:
        return self.store.peers(time.time() - config.PEER_TTL)

    async def stop(self) -> None:
        if self.disco:
            await self.disco.stop()
        if self.mesh:
            await self.mesh.stop()
        self.store.close()
