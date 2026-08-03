from duck import events, store


def make_store():
    return store.Store(":memory:")


def test_dedup_by_event_id():
    s = make_store()
    e = events.make_event("category.create", "node", {"id": "c1", "name": "Dev"}, created_at=1.0)
    assert s.ingest(e) is True
    assert s.has_event(e["id"]) is True
    assert s.ingest(e) is False
    assert len(s.categories()) == 1


def test_full_ingest_flow():
    s = make_store()
    first = events.make_event("category.create", "node", {"id": "cat", "name": "Dev"}, created_at=1.0)
    s.ingest(first)
    ch = events.make_event(
        "channel.create",
        "node",
        {"id": "ch", "category_id": "cat", "name": "issues", "kind": "issue"},
        created_at=2.0,
    )
    s.ingest(ch)
    tp = events.make_event(
        "topic.create",
        "node",
        {"id": "tp", "channel_id": "ch", "title": "Hello", "author": "alice"},
        created_at=3.0,
    )
    s.ingest(tp)
    cm = events.make_event(
        "comment.create",
        "node",
        {"id": "cm", "topic_id": "tp", "body": "hi", "author": "bob"},
        created_at=4.0,
    )
    s.ingest(cm)

    assert s.categories()[0]["name"] == "Dev"
    assert s.channels("cat")[0]["kind"] == "issue"
    topic = s.topics("ch")[0]
    assert topic["title"] == "Hello"
    assert s.comments("tp")[0]["body"] == "hi"

    st = events.make_event("topic.status", "node", {"id": "tp", "status": "closed"}, created_at=5.0)
    s.ingest(st)
    assert s.topic("tp")["status"] == "closed"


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