# Duck

A basic LAN messenger that is forum based.

It is broken down hierarchically by:

1. Category
2. Channel (Announcement, Issue, Pull Request)
3. Topic - with comments (like GitHub)

It is a host/client, supports SQLite persistence, and discovers peers via UDP
multicast, gossiping events into a self-healing mesh. No accounts, no cloud —
just a LAN.

## How it works

Every Duck node is both a host and a client (inspired by
[wanwan](https://github.com/NoRaincheck/wanwan)):

- **Discovery** — nodes announce themselves over UDP multicast
  (`239.255.77.77:45454`).
- **Relay** — each node runs a TCP relay on a random free port.
- **Gossip** — nodes connect to every peer, exchange events (categories,
  channels, topics, comments), and deduplicate by event id, so the mesh
  converges on the same history and heals itself when nodes come and go.
- **Identity** — a random node id is generated once and persisted, so a node is
  recognizably the same author across restarts. No accounts.
- **Persistence** — all events and forum data live in a SQLite database.

## Install

```
uv sync
```

## Run

Serve the web UI (also exposes a JSON/SSE API):

```
uv run duck run --http 127.0.0.1:9080
```

Start another instance on a second machine (or the same one) and they discover
each other within a few seconds. The same UI also runs in a browser on any
machine on the LAN that can reach the HTTP port.

## CLI

```
duck list                      # print the forum hierarchy
duck create-category Dev
duck create-channel <cat_id> Dev-bugs --kind issue
duck post <channel_id> "title" --body "..."
duck comment <topic_id> "body"
duck status <topic_id> closed
duck peers                     # discovered nodes
```

Flags: `--name <display name>`, `--store <sqlite file>` (default `duck.db`),
`--relay-port <p>`, `--iface <iface>`, `--peer host:port` (manual peers),
`--wait <seconds>` (dwell after an action so gossip can flush).

## API

```
GET  /api/info                        node name, id, relay addr, version
GET/POST /api/categories
GET/POST /api/categories/{id}/channels
GET/POST /api/channels/{id}/topics
GET/POST /api/topics/{id}/comments
POST /api/topics/{id}/status          {"status":"open|closed|merged"}
GET  /api/peers
GET  /api/events                      SSE stream of newly stored events
```

## Tests

```
uv run pytest
```
