import secrets
import socket

from duck import store as _store


class Identity:
    def __init__(self, store: _store.Store, display_name: str | None = None):
        self._store = store
        node_id = store.meta_get("node_id")
        if node_id is None:
            node_id = secrets.token_hex(16)
            store.meta_set("node_id", node_id)
        self.node_id = node_id
        self.display_name = (
            display_name or store.meta_get("display_name") or socket.gethostname()
        )

    def save_display_name(self) -> None:
        self._store.meta_set("display_name", self.display_name)
