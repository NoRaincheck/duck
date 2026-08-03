import uuid

VERSION = "0.1.0"

CHANNEL_KINDS = ("announcement", "issue", "pull_request")
TOPIC_STATUSES = ("open", "closed", "merged")

KINDS = {
    "category": "category.create",
    "channel": "channel.create",
    "topic": "topic.create",
    "comment": "comment.create",
    "status": "topic.status",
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

    def create_category(self, name, about="") -> dict:
        name = _require_str("name", name)
        payload = {"id": _id(), "name": name, "about": about or ""}
        self.node.publish(KINDS["category"], payload)
        return self.store.category(payload["id"])

    def list_categories(self) -> list[dict]:
        return self.store.categories()

    def create_channel(self, category_id, name, kind, about="") -> dict:
        if self.store.category(category_id) is None:
            raise ValueError("category not found")
        kind = _require_str("kind", kind)
        if kind not in CHANNEL_KINDS:
            raise ValueError(f"kind must be one of {', '.join(CHANNEL_KINDS)}")
        payload = {"id": _id(), "category_id": category_id, "name": _require_str("name", name), "kind": kind, "about": about or ""}
        self.node.publish(KINDS["channel"], payload)
        return self.store.channel(payload["id"])

    def list_channels(self, category_id) -> list[dict]:
        return self.store.channels(category_id)

    def create_topic(self, channel_id, title, body="") -> dict:
        if self.store.channel(channel_id) is None:
            raise ValueError("channel not found")
        payload = {
            "id": _id(),
            "channel_id": channel_id,
            "title": _require_str("title", title),
            "body": body or "",
            "author": self.node.identity.display_name,
        }
        self.node.publish(KINDS["topic"], payload)
        return self.store.topic(payload["id"])

    def list_topics(self, channel_id) -> list[dict]:
        return self.store.topics(channel_id)

    def topic(self, topic_id) -> dict:
        topic = self.store.topic(topic_id)
        if topic is None:
            raise ValueError("topic not found")
        return topic

    def set_topic_status(self, topic_id, status) -> dict:
        topic = self.store.topic(topic_id)
        if topic is None:
            raise ValueError("topic not found")
        status = _require_str("status", status)
        if status not in TOPIC_STATUSES:
            raise ValueError(f"status must be one of {', '.join(TOPIC_STATUSES)}")
        payload = {"id": topic_id, "status": status}
        self.node.publish(KINDS["status"], payload)
        return self.store.topic(topic_id)

    def create_comment(self, topic_id, body) -> dict:
        if self.store.topic(topic_id) is None:
            raise ValueError("topic not found")
        payload = {
            "id": _id(),
            "topic_id": topic_id,
            "body": _require_str("body", body),
            "author": self.node.identity.display_name,
        }
        self.node.publish(KINDS["comment"], payload)
        return self.store.comments(topic_id)[-1]

    def list_comments(self, topic_id) -> list[dict]:
        return self.store.comments(topic_id)

    def peers(self) -> list[dict]:
        return self.node.peers()