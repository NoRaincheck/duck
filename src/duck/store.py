import json
import sqlite3
import threading

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS events (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    node_id TEXT NOT NULL,
    created_at REAL NOT NULL,
    payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS categories (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    about TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    event_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS channels (
    id TEXT PRIMARY KEY,
    category_id TEXT NOT NULL,
    name TEXT NOT NULL,
    kind TEXT NOT NULL,
    about TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    event_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS topics (
    id TEXT PRIMARY KEY,
    channel_id TEXT NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL DEFAULT '',
    author TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'open',
    created_at REAL NOT NULL,
    event_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS comments (
    id TEXT PRIMARY KEY,
    topic_id TEXT NOT NULL,
    body TEXT NOT NULL,
    author TEXT NOT NULL,
    created_at REAL NOT NULL,
    event_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS peers (
    node_id TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    addr TEXT NOT NULL,
    last_seen REAL NOT NULL
);
"""


class Store:
    def __init__(self, path: str = ":memory:"):
        self._conn = sqlite3.connect(path)
        self._conn.row_factory = sqlite3.Row
        self._conn.executescript(SCHEMA)
        self._lock = threading.Lock()

    def close(self) -> None:
        self._conn.close()

    def _rows(self, sql: str, params: tuple = ()) -> list[dict]:
        with self._lock:
            return [dict(r) for r in self._conn.execute(sql, params).fetchall()]

    def _row(self, sql: str, params: tuple = ()) -> dict | None:
        rows = self._rows(sql, params)
        return rows[0] if rows else None

    def meta_get(self, key: str) -> str | None:
        row = self._row("SELECT value FROM meta WHERE key = ?", (key,))
        return row["value"] if row else None

    def meta_set(self, key: str, value: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO meta (key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, value),
            )
            self._conn.commit()

    def add_event(self, event: dict) -> bool:
        with self._lock:
            try:
                self._conn.execute(
                    "INSERT INTO events (id, kind, node_id, created_at, payload) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (
                        event["id"],
                        event["kind"],
                        event["node_id"],
                        event["created_at"],
                        json.dumps(event["payload"], separators=(",", ":")),
                    ),
                )
                self._conn.commit()
                return True
            except sqlite3.IntegrityError:
                return False

    def events_since(self, after: float) -> list[dict]:
        rows = self._rows(
            "SELECT * FROM events WHERE created_at > ? ORDER BY created_at, id", (after,)
        )
        return [self.event_payload(r) for r in rows]

    def event_payload(self, event: dict) -> dict:
        if isinstance(event.get("payload"), str):
            event["payload"] = json.loads(event["payload"])
        return event

    def event_ids(self, limit: int = 1000) -> set[str]:
        rows = self._rows("SELECT id FROM events ORDER BY created_at DESC LIMIT ?", (limit,))
        return {r["id"] for r in rows}

    def has_event(self, event_id: str) -> bool:
        return self._row("SELECT 1 AS x FROM events WHERE id = ?", (event_id,)) is not None

    def events_by_id(self, ids: set[str]) -> list[dict]:
        ids = list(ids)
        if not ids:
            return []
        placeholders = ",".join("?" * len(ids))
        rows = self._rows(f"SELECT * FROM events WHERE id IN ({placeholders})", tuple(ids))
        return [self.event_payload(r) for r in rows]

    def apply(self, event: dict) -> None:
        kind = event["kind"]
        payload = event["payload"]
        created_at = event["created_at"]
        event_id = event["id"]
        if kind == "category.create":
            self._create_category(payload, created_at, event_id)
        elif kind == "channel.create":
            self._create_channel(payload, created_at, event_id)
        elif kind == "topic.create":
            self._create_topic(payload, created_at, event_id)
        elif kind == "topic.status":
            self._set_topic_status(payload, created_at)
        elif kind == "comment.create":
            self._create_comment(payload, created_at, event_id)
        else:
            raise ValueError(f"unknown event kind: {kind}")

    def ingest(self, event: dict) -> bool:
        if not self.add_event(event):
            return False
        self.apply(event)
        return True

    def _create_category(self, p: dict, created_at: float, event_id: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO categories (id, name, about, created_at, event_id) "
                "VALUES (?, ?, ?, ?, ?)",
                (p["id"], p["name"], p.get("about", ""), created_at, event_id),
            )
            self._conn.commit()

    def _create_channel(self, p: dict, created_at: float, event_id: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO channels (id, category_id, name, kind, about, created_at, event_id) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (p["id"], p["category_id"], p["name"], p["kind"], p.get("about", ""), created_at, event_id),
            )
            self._conn.commit()

    def _create_topic(self, p: dict, created_at: float, event_id: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO topics (id, channel_id, title, body, author, status, created_at, event_id) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (p["id"], p["channel_id"], p["title"], p.get("body", ""), p.get("author", ""), "open", created_at, event_id),
            )
            self._conn.commit()

    def _set_topic_status(self, p: dict, created_at: float) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE topics SET status = ? WHERE id = ?",
                (p["status"], p["id"]),
            )
            self._conn.commit()

    def _create_comment(self, p: dict, created_at: float, event_id: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO comments (id, topic_id, body, author, created_at, event_id) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (p["id"], p["topic_id"], p["body"], p.get("author", ""), created_at, event_id),
            )
            self._conn.commit()

    def categories(self) -> list[dict]:
        return self._rows("SELECT * FROM categories ORDER BY created_at, id")

    def category(self, category_id: str) -> dict | None:
        return self._row("SELECT * FROM categories WHERE id = ?", (category_id,))

    def channels(self, category_id: str) -> list[dict]:
        return self._rows("SELECT * FROM channels WHERE category_id = ? ORDER BY created_at, id", (category_id,))

    def channel(self, channel_id: str) -> dict | None:
        return self._row("SELECT * FROM channels WHERE id = ?", (channel_id,))

    def topics(self, channel_id: str) -> list[dict]:
        return self._rows(
            "SELECT * FROM topics WHERE channel_id = ? ORDER BY created_at DESC, id", (channel_id,)
        )

    def topic(self, topic_id: str) -> dict | None:
        return self._row("SELECT * FROM topics WHERE id = ?", (topic_id,))

    def comments(self, topic_id: str) -> list[dict]:
        return self._rows(
            "SELECT * FROM comments WHERE topic_id = ? ORDER BY created_at, id", (topic_id,)
        )

    def upsert_peer(self, node_id: str, display_name: str, addr: str, last_seen: float) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO peers (node_id, display_name, addr, last_seen) VALUES (?, ?, ?, ?) "
                "ON CONFLICT(node_id) DO UPDATE SET "
                "display_name = excluded.display_name, addr = excluded.addr, last_seen = excluded.last_seen",
                (node_id, display_name, addr, last_seen),
            )
            self._conn.commit()

    def peers(self, cutoff: float = 0.0) -> list[dict]:
        if cutoff:
            return self._rows("SELECT * FROM peers WHERE last_seen >= ? ORDER BY last_seen DESC", (cutoff,))
        return self._rows("SELECT * FROM peers ORDER BY last_seen DESC")

    def prune_peers(self, cutoff: float) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM peers WHERE last_seen < ?", (cutoff,))
            self._conn.commit()