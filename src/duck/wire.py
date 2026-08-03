import json
import struct

from duck import events

HEADER = struct.Struct(">I")


class ProtocolError(Exception):
    pass


async def read_msg(reader) -> dict:
    header = await reader.readexactly(HEADER.size)
    (length,) = HEADER.unpack(header)
    payload = await reader.readexactly(length)
    try:
        return json.loads(payload)
    except json.JSONDecodeError as exc:
        raise ProtocolError(f"malformed message: {exc}") from exc


async def write_msg(writer, msg: dict) -> None:
    data = json.dumps(msg, separators=(",", ":")).encode()
    writer.write(HEADER.pack(len(data)))
    writer.write(data)
    await writer.drain()