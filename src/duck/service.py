import uuid

VERSION = "0.1.0"

TITLE_PREFIX = 50

KINDS = {
    "board": "board.create",
    "thread": "thread.create",
    "post": "post.create",
}


def _id() -> str:
    return uuid.uuid4().hex


def _require_str(name, value) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} is required")
    return value.strip()


class Service:
    def __init__(self, node):
        self.node = node
        self.store = node.store

    def info(self) -> dict:
        return {
            "node_id": self.node.identity.node_id,
            "display_name": self.node.identity.display_name,
            "relay_addr": self.node.advertise_addr,
            "version": VERSION,
        }

    def create_board(self, name, about="") -> dict:
        name = _require_str("name", name)
        payload = {"id": _id(), "name": name, "about": about or ""}
        self.node.publish(KINDS["board"], payload)
        return self.store.board(payload["id"])

    def list_boards(self) -> list[dict]:
        return self.store.boards()

    def board(self, board_id) -> dict:
        board = self.store.board(board_id)
        if board is None:
            raise ValueError("board not found")
        return board

    def create_thread(self, board_id, title=None, body=None) -> dict:
        if self.store.board(board_id) is None:
            raise ValueError("board not found")
        body = _require_str("body", body)
        title = (title or "").strip() or body[:TITLE_PREFIX]
        payload = {
            "id": _id(),
            "board_id": board_id,
            "title": title,
            "body": body,
            "author": self.node.identity.display_name,
        }
        self.node.publish(KINDS["thread"], payload)
        return self.store.thread(payload["id"])

    def list_threads(self, board_id) -> list[dict]:
        self.board(board_id)
        return self.store.threads(board_id)

    def thread(self, thread_id) -> dict:
        thread = self.store.thread(thread_id)
        if thread is None:
            raise ValueError("thread not found")
        return thread

    def create_post(self, thread_id, body) -> dict:
        if self.store.thread(thread_id) is None:
            raise ValueError("thread not found")
        payload = {
            "id": _id(),
            "thread_id": thread_id,
            "body": _require_str("body", body),
            "author": self.node.identity.display_name,
        }
        self.node.publish(KINDS["post"], payload)
        return self.store.post(payload["id"])

    def list_posts(self, thread_id) -> list[dict]:
        return self.store.posts(thread_id)

    def peers(self) -> list[dict]:
        return self.node.peers()
