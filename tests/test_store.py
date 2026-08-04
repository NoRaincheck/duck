from duck import events, store


def make_store():
    return store.Store(":memory:")


def test_dedup_by_event_id():
    s = make_store()
    e = events.make_event(
        "board.create", "node", {"id": "b1", "name": "Dev"}, created_at=1.0
    )
    assert s.ingest(e) is True
    assert s.has_event(e["id"]) is True
    assert s.ingest(e) is False
    assert {b["id"] for b in s.boards()} == {"b1", "global"}
    assert s.threads("global")[0]["title"] == "announcements"


def test_full_ingest_flow():
    s = make_store()
    first = events.make_event(
        "board.create", "node", {"id": "b", "name": "Dev"}, created_at=1.0
    )
    s.ingest(first)
    th = events.make_event(
        "thread.create",
        "node",
        {"id": "th", "board_id": "b", "title": "Hello", "author": "alice"},
        created_at=2.0,
    )
    s.ingest(th)
    po = events.make_event(
        "post.create",
        "node",
        {"id": "po", "thread_id": "th", "body": "hi", "author": "bob"},
        created_at=3.0,
    )
    s.ingest(po)

    assert s.boards()[0]["name"] == "Dev"
    thread = s.threads("b")[0]
    assert thread["title"] == "Hello"
    assert s.posts("th")[0]["body"] == "hi"


def test_meta_and_peers():
    s = make_store()
    s.meta_set("k", "v")
    assert s.meta_get("k") == "v"
    s.upsert_peer("n1", "x", "127.0.0.1:9000", 1.0)
    s.upsert_peer("n1", "x", "127.0.0.1:9000", 2.0)
    assert len(s.peers()) == 1
    assert s.peers()[0]["last_seen"] == 2.0
    s.prune_peers(3.0)
    assert s.peers() == []
