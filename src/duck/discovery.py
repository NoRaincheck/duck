import asyncio
import logging
import socket
import struct

from duck import config, events

log = logging.getLogger("duck.discovery")


def _join_membership(sock: socket.socket) -> None:
    mreq = struct.pack("4sl", socket.inet_aton(config.MCAST_GROUP), socket.INADDR_ANY)
    sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)


class Discovery:
    def __init__(self, identity, advertise_addr: str):
        self.identity = identity
        self.advertise_addr = advertise_addr
        self.on_peer = None
        self._send: socket.socket | None = None
        self._recv: socket.socket | None = None
        self._tasks: list[asyncio.Task] = []

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        self._send = socket.socket(
            socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP
        )
        self._send.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)
        self._send.setblocking(False)

        self._recv = socket.socket(
            socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP
        )
        self._recv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._recv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        self._recv.bind(("", config.MCAST_PORT))
        _join_membership(self._recv)
        self._recv.setblocking(False)

        self._tasks.append(loop.create_task(self._receive_loop(loop)))
        self._tasks.append(loop.create_task(self._announce_loop(loop)))

    async def _receive_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        assert self._recv is not None
        while True:
            data, _addr = await loop.sock_recvfrom(self._recv, 2048)
            try:
                msg = events.decode(data)
            except ValueError:
                continue
            if msg.get("type") != "announce":
                continue
            if msg.get("node_id") == self.identity.node_id:
                continue
            if self.on_peer:
                self.on_peer(msg)

    async def _announce_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        while True:
            msg = {
                "type": "announce",
                "node_id": self.identity.node_id,
                "display_name": self.identity.display_name,
                "addr": self.advertise_addr,
            }
            assert self._send is not None
            await loop.sock_sendto(
                self._send, events.encode(msg), (config.MCAST_GROUP, config.MCAST_PORT)
            )
            await asyncio.sleep(config.LAUNCH_INTERVAL)

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            try:
                await task
            except asyncio.CancelledError:
                pass
        if self._send:
            self._send.close()
        if self._recv:
            self._recv.close()
