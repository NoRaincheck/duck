import json
import sqlite3
import threading
import time

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS events (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    node_id TEXT NOT NULL,
    created_at REAL NOT NULL,
    payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS boards (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    about TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    event_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS threads (
    id TEXT PRIMARY KEY,
    board_id TEXT NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL DEFAULT '',
    author TEXT NOT NULL,
    created_at REAL NOT NULL,
    event_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS posts (
    id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL,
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
        self._seed_defaults()

    def close(self) -> None:
        self._conn.close()

    def _seed_defaults(self) -> None:
        now = time.time()
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO boards (id, name, about, created_at, event_id) "
                "VALUES (?, ?, ?, ?, ?)",
                ("global", "global", "Global announcements and discussion", now, ""),
            )
            self._conn.execute(
                "INSERT OR IGNORE INTO threads (id, board_id, title, body, author, created_at, event_id) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    "global/announcements",
                    "global",
                    "announcements",
                    "Welcome to the global announcements board.",
                    "system",
                    now,
                    "",
                ),
            )
            self._conn.commit()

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
            "SELECT * FROM events WHERE created_at > ? ORDER BY created_at, id",
            (after,),
        )
        return [self.event_payload(r) for r in rows]

    def event_payload(self, event: dict) -> dict:
        if isinstance(event.get("payload"), str):
            event["payload"] = json.loads(event["payload"])
        return event

    def event_ids(self, limit: int = 1000) -> set[str]:
        rows = self._rows(
            "SELECT id FROM events ORDER BY created_at DESC LIMIT ?", (limit,)
        )
        return {r["id"] for r in rows}

    def has_event(self, event_id: str) -> bool:
        return (
            self._row("SELECT 1 AS x FROM events WHERE id = ?", (event_id,)) is not None
        )

    def events_by_id(self, ids: set[str]) -> list[dict]:
        id_list = list(ids)
        if not id_list:
            return []
        placeholders = ",".join("?" * len(id_list))
        rows = self._rows(
            f"SELECT * FROM events WHERE id IN ({placeholders})", tuple(id_list)
        )
        return [self.event_payload(r) for r in rows]

    def apply(self, event: dict) -> None:
        kind = event["kind"]
        payload = event["payload"]
        created_at = event["created_at"]
        event_id = event["id"]
        if kind == "board.create":
            self._create_board(payload, created_at, event_id)
        elif kind == "thread.create":
            self._create_thread(payload, created_at, event_id)
        elif kind == "post.create":
            self._create_post(payload, created_at, event_id)
        else:
            raise ValueError(f"unknown event kind: {kind}")

    def ingest(self, event: dict) -> bool:
        if not self.add_event(event):
            return False
        self.apply(event)
        return True

    def _create_board(self, p: dict, created_at: float, event_id: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO boards (id, name, about, created_at, event_id) "
                "VALUES (?, ?, ?, ?, ?)",
                (p["id"], p["name"], p.get("about", ""), created_at, event_id),
            )
            self._conn.commit()

    def _create_thread(self, p: dict, created_at: float, event_id: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO threads (id, board_id, title, body, author, created_at, event_id) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    p["id"],
                    p["board_id"],
                    p["title"],
                    p.get("body", ""),
                    p.get("author", ""),
                    created_at,
                    event_id,
                ),
            )
            self._conn.commit()

    def _create_post(self, p: dict, created_at: float, event_id: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO posts (id, thread_id, body, author, created_at, event_id) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (
                    p["id"],
                    p["thread_id"],
                    p["body"],
                    p.get("author", ""),
                    created_at,
                    event_id,
                ),
            )
            self._conn.commit()

    def boards(self) -> list[dict]:
        return self._rows("SELECT * FROM boards ORDER BY created_at, id")

    def board(self, board_id: str) -> dict | None:
        return self._row("SELECT * FROM boards WHERE id = ?", (board_id,))

    def threads(self, board_id: str) -> list[dict]:
        return self._rows(
            "SELECT * FROM threads WHERE board_id = ? ORDER BY created_at DESC, id",
            (board_id,),
        )

    def thread(self, thread_id: str) -> dict | None:
        return self._row("SELECT * FROM threads WHERE id = ?", (thread_id,))

    def posts(self, thread_id: str) -> list[dict]:
        return self._rows(
            "SELECT * FROM posts WHERE thread_id = ? ORDER BY created_at, id",
            (thread_id,),
        )

    def post(self, post_id: str) -> dict | None:
        return self._row("SELECT * FROM posts WHERE id = ?", (post_id,))

    def upsert_peer(
        self, node_id: str, display_name: str, addr: str, last_seen: float
    ) -> None:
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
            return self._rows(
                "SELECT * FROM peers WHERE last_seen >= ? ORDER BY last_seen DESC",
                (cutoff,),
            )
        return self._rows("SELECT * FROM peers ORDER BY last_seen DESC")

    def prune_peers(self, cutoff: float) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM peers WHERE last_seen < ?", (cutoff,))
            self._conn.commit()
