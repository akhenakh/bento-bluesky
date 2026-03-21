# bento-bluesky

A [Bento](https://warpstreamlabs.github.io/bento/) distribution that adds a `bluesky_jetstream` input plugin for live-streaming posts and events from [Bluesky](https://bsky.app) into any Bento pipeline.


## How it works

The plugin connects to Bluesky's [Jetstream](https://github.com/bluesky-social/jetstream) WebSocket service, which delivers AT Protocol events as plain JSON — no CBOR decoding or `indigo` dependency required. Each event becomes a Bento message that flows into your pipeline unchanged.

```
Bluesky Jetstream ──WebSocket──► bluesky_jetstream input ──► your pipeline
wss://jetstream2.us-east.bsky.network                         filter · transform · output
```

Compared to the raw AT Protocol firehose (`com.atproto.sync.subscribeRepos`), Jetstream trades cryptographic CID verification for a dramatically simpler integration: one dependency (`gorilla/websocket`), plain JSON messages, and server-side collection filtering. See [Choosing between Jetstream and the native firehose](#choosing-between-jetstream-and-the-native-firehose) for when each is appropriate.

## Build & run

```bash
go mod tidy
go build -o bento-bluesky
./bento-bluesky -c config.yaml
```

Lint a config before running:

```bash
./bento-bluesky lint config.yaml
```

## Plugin reference: `bluesky_jetstream`

```yaml
input:
  bluesky_jetstream:
    endpoint: "wss://jetstream2.us-east.bsky.network/subscribe"
    collections:
      - app.bsky.feed.post
    cursor_file: ""
    max_buffer: 512
```

| Field | Type | Default | Description |
|---|---|---|---|
| `endpoint` | string | `wss://jetstream2.us-east.bsky.network/subscribe` | Jetstream WebSocket URL. Also available: `jetstream1.us-east` and `jetstream1/2.us-west`. |
| `collections` | list of strings | `[app.bsky.feed.post]` | AT Protocol collection NSIDs to subscribe to. Leave empty for all event types. |
| `cursor_file` | string | *(empty)* | Path to a file that persists the stream cursor (`time_us`) between restarts. When set, the plugin resumes from where it left off instead of starting live. |
| `max_buffer` | int | `512` | Size of the internal event buffer channel. Events are dropped with a warning if the downstream pipeline can't keep up. |

### Message format

Each Bento message body is the raw Jetstream JSON event:

```json
{
  "did": "did:plc:abc123",
  "time_us": 1700000000000000,
  "kind": "commit",
  "commit": {
    "rev": "3abc",
    "operation": "create",
    "collection": "app.bsky.feed.post",
    "rkey": "3abc",
    "cid": "bafyrei...",
    "record": {
      "$type": "app.bsky.feed.post",
      "text": "hello world",
      "createdAt": "2024-01-01T00:00:00.000Z",
      "langs": ["en"]
    }
  }
}
```

`kind` is one of `commit`, `identity`, or `account`.
`commit.operation` is one of `create`, `update`, or `delete`.

### Message metadata

The plugin sets the following metadata keys on every message for easy access in Bloblang without needing to parse the JSON body:

| Key | Value |
|---|---|
| `bluesky_did` | The account DID |
| `bluesky_kind` | Event kind (`commit`, `identity`, `account`) |
| `bluesky_time_us` | Unix microsecond timestamp as a string |
| `bluesky_collection` | Collection NSID (only present on `commit` events) |
| `bluesky_operation` | Operation (`create`, `update`, `delete`) — `commit` events only |

### Reconnection & keep-alive

The plugin reconnects automatically after any network error with a 5-second backoff. A WebSocket ping is sent every 30 seconds; if no pong is received within 60 seconds the connection is considered dead and a reconnect is triggered. On shutdown, a clean WebSocket close frame is sent before the connection is dropped.

### Cursor persistence

The Jetstream `cursor` parameter is a Unix microsecond timestamp. When `cursor_file` is set, the plugin writes the `time_us` of every received event to disk asynchronously, and passes the stored value as `?cursor=<value>` on each new connection. This means a restart will replay events from roughly where the process stopped rather than jumping to the live position.



## Available Bluesky collections

Common NSIDs to use in `collections`:

| NSID | Description |
|---|---|
| `app.bsky.feed.post` | Posts |
| `app.bsky.feed.like` | Likes |
| `app.bsky.feed.repost` | Reposts |
| `app.bsky.graph.follow` | Follows |
| `app.bsky.graph.block` | Blocks |
| `app.bsky.actor.profile` | Profile updates |
| `community.lexicon.location.geo` | ATGeo lat/long check-ins *(community, draft)* |
| `community.lexicon.location.venue` | ATGeo venue check-ins *(community, draft)* |

Leave `collections` empty to receive all event types.



## Example configs

### Stream all new posts to stdout

```yaml
input:
  bluesky_jetstream:
    endpoint: "wss://jetstream2.us-east.bsky.network/subscribe"
    collections:
      - app.bsky.feed.post

pipeline:
  processors:
    - mapping: |
        root = if this.commit.operation != "create" { deleted() }

output:
  stdout:
    codec: lines
```

### Filter to English posts only

```yaml
input:
  bluesky_jetstream:
    collections:
      - app.bsky.feed.post
    cursor_file: /var/lib/bento/cursor.txt

pipeline:
  processors:
    - mapping: |
        root = if this.commit.operation != "create" { deleted() }
        root = if (this.commit.record.langs | []).any(l -> l == "en") {
          this
        } else {
          deleted()
        }

output:
  stdout:
    codec: lines
```

### Geo-tagged posts

Filters for posts that mention a location by keyword or tag, and also passes through any formal geo lexicon records. See [Geographic filtering](#geographic-filtering) for context.

```yaml
input:
  bluesky_jetstream:
    collections:
      - app.bsky.feed.post
      - community.lexicon.location.geo
      - community.lexicon.location.venue

pipeline:
  processors:
    - mapping: |
        let collection = this.commit.collection | ""
        let text = (this.commit.record.text | "").lowercase()
        let tags = this.commit.record.tags | []
        let geo_keywords = ["new york","london","paris","tokyo","#nyc","#london","#geo","#location"]

        root = match {
          $collection.contains("community.lexicon.location") => this,
          $collection == "app.bsky.feed.post" && $geo_keywords.any(k -> $text.contains(k) || $tags.any(t -> t.string().lowercase() == k)) => this,
          _ => deleted(),
        }

output:
  stdout:
    codec: lines
```

### Fan out to multiple outputs

```yaml
input:
  bluesky_jetstream:
    collections:
      - app.bsky.feed.post
      - app.bsky.feed.like

output:
  switch:
    cases:
      - check: '@bluesky_collection == "app.bsky.feed.post"'
        output:
          kafka:
            addresses: [localhost:9092]
            topic: bluesky-posts
      - check: '@bluesky_collection == "app.bsky.feed.like"'
        output:
          kafka:
            addresses: [localhost:9092]
            topic: bluesky-likes
```



## Geographic filtering

Bluesky does not currently have an official location field in the `app.bsky.feed.post` lexicon. Geographic data arrives through three channels:

**1. Free-text and tags** — most common today. Filter on `commit.record.text` or `commit.record.tags` using Bloblang string methods as shown in the geo example above.

**2. ATGeo community lexicons** — a working group is developing `community.lexicon.location.geo` (lat/long) and `community.lexicon.location.venue` (Foursquare OS Places venue IDs) as separate record types. Apps like Smoke Signal already write them. Subscribe to these collections alongside posts and join on the `subject` AT-URI if you need to correlate a geo record back to the post that triggered it.

**3. Post `tags` array** — the official post schema has a `tags` field (a string array separate from hashtags embedded in `text`) that some location-aware clients populate with place names.

The ATGeo NSIDs are still draft as of early 2026 — treat them as provisional and monitor [atproto.wiki/en/working-groups/atgeo](https://atproto.wiki/en/working-groups/atgeo) for changes.



## Choosing between Jetstream and the native firehose

| | Jetstream (this plugin) | Native firehose (`com.atproto.sync.subscribeRepos`) |
|---|---|---|
| Wire format | JSON | CBOR-encoded CAR archives |
| Dependencies | `gorilla/websocket` | `bluesky-social/indigo`, CBOR libs, `ipfs/go-log` |
| Collection filtering | Server-side, by NSID | Client-side only |
| CID verification | No | Yes |
| Cursor / resume | Yes (`time_us`) | Yes (`seq`) |
| Full repo access | No | Yes (via `SyncGetRepo`) |
| Operated by | Bluesky (may lag relay by seconds) | Your own relay or `bsky.network` directly |

Use the native firehose if you need cryptographic record verification, block-level repo reconstruction, or on-demand fetching of arbitrary repos (like the like-resolution pattern in `CharlesDardaman/blueskyfirehose`). For everything else — ingestion, analytics, alerting, routing — Jetstream is simpler and sufficient.


