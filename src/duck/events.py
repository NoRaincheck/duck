import hashlib
import json
import time

KINDS = (
    "category.create",
    "channel.create",
    "topic.create",
    "topic.status",
    "comment.create",
)


def now() -> float:
    return time.time()


def canonical(kind: str, node_id: str, created_at: float, payload: dict) -> bytes:
    doc = {
        "kind": kind,
        "node_id": node_id,
        "created_at": created_at,
        "payload": payload,
    }
    return json.dumps(doc, sort_keys=True, separators=(",", ":"), default=str).encode()


def event_id(kind: str, node_id: str, created_at: float, payload: dict) -> str:
    return hashlib.sha256(canonical(kind, node_id, created_at, payload)).hexdigest()


def make_event(kind: str, node_id: str, payload: dict, created_at: float | None = None) -> dict:
    created_at = now() if created_at is None else created_at
    return {
        "id": event_id(kind, node_id, created_at, payload),
        "kind": kind,
        "node_id": node_id,
        "created_at": created_at,
        "payload": payload,
    }


def encode(event: dict) -> bytes:
    return json.dumps(event, separators=(",", ":"), default=str).encode()


def decode(raw: bytes) -> dict:
    return json.loads(raw.decode())