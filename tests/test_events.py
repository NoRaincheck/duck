from duck import events


def test_event_id_deterministic():
    a = events.make_event("thread.create", "node", {"id": "t1"}, created_at=1.0)
    b = events.make_event("thread.create", "node", {"id": "t1"}, created_at=1.0)
    assert a["id"] == b["id"]


def test_event_id_distinct_payload():
    a = events.make_event("thread.create", "node", {"id": "t1"}, created_at=1.0)
    b = events.make_event("thread.create", "node", {"id": "t2"}, created_at=1.0)
    assert a["id"] != b["id"]


def test_event_id_ignores_key_order():
    e1 = events.event_id("thread.create", "node", 1.0, {"a": 1, "b": 2})
    e2 = events.event_id("thread.create", "node", 1.0, {"b": 2, "a": 1})
    assert e1 == e2


def test_roundtrip_encode_decode():
    e = events.make_event("post.create", "node", {"id": "c1"})
    assert events.decode(events.encode(e)) == e
