# DP3: Catch the Thieves

A streaming pipeline that reads a day of credit card swipes from a WebSocket, detects fraud while
the stream is running, and reports each case to the grader. The original assignment text is in
[`ASSIGNMENT.md`](ASSIGNMENT.md).

Patterns detected:

1. **Impossible travel**: consecutive in-person swipes on one card faster than 900 km/h, unless a
   cardholder note (read by an LLM) explains a second user in that city.
2. **Card testing**: 5 or more swipes under $2.00 on one card within any 10 minutes of event time.

## Architecture

```
WebSocket ──> producer ──> Kafka "swipes" ──> detector (patterns 1 and 2) <──> Redis
                                    │                    │
                                    └──> note parser ────┘ (LLM: cardholder notes -> Redis)
                                                          │
                                         Kafka "fraud-alerts" ──> alert sender ──> grader
```

| Component | File | What it does |
|---|---|---|
| Producer | `producer/main.py` | Reads the WebSocket and writes every message, losslessly, to topic `swipes` (1 partition, key `card_id`). A reader thread and a Kafka writer thread are joined by an unbounded queue, so a slow Kafka write never stalls the socket. Reconnects immediately on a drop. |
| Detector | `consumer/main.py` | Consumes `swipes` in batches, drops duplicate `txn_id`s, runs patterns 1 and 2 against state in Redis, and writes alerts to topic `fraud-alerts`. At `EOS` it writes an EOS marker after its last alert. |
| Note parser | `consumer/notes.py` | Thread with its own consumer group. Sends each `cardholder_note` to an NVIDIA-hosted LLM (one call per note) and stores travel city and dates in Redis for pattern 1. |
| Alert sender and submitter | `consumer/alerts.py` | Thread with its own consumer group. Reads `fraud-alerts`, POSTs each alert to `/alert` as soon as it is raised, and after the EOS marker POSTs `/submit`. |

The detector, note parser and alert sender run as threads in the `consumer` container and talk
only through Kafka topics and Redis. If any thread crashes, the process exits so the failure is visible.

## Running it

Requirements: Docker Desktop limited to **2 CPUs and 4 GB** of memory (Settings → Resources).

1. Set your secrets in your shell (for example in `~/.zshrc`), then open a new terminal:

   ```
   export WS_TOKEN=<your-token>
   export NVIDIA_API_KEY=<your-nvidia-key>
   ```

   `docker compose up` refuses to start if either is missing. Neither is written to any file or log.

2. Start the whole stack (it rebuilds the producer and consumer images each time):

   ```
   docker compose down -v      # clear the previous round's Kafka and Redis data
   docker compose up
   ```

   The producer waits for the next round (rounds start at :00, :20 and :40 past the hour), runs it
   from `BOS` to `EOS`, and the consumer submits within about a second of `EOS`.

### Configuration (environment variables)

All of these can be set in the shell before `docker compose up`; defaults are in `docker-compose.yml`.

| Variable | Default | Used by |
|---|---|---|
| `WS_HOST` | `ws://8zbjmo41-data.pods.uvarc.io` | producer: WebSocket server |
| `WS_ENDPOINT` | `practice` | producer: `practice` or `production` |
| `GRADER_URL` | `http://8zbjmo41-data.pods.uvarc.io` | alert sender: `/alert` and `/submit` |
| `WS_TOKEN` | (required) | producer and alert sender |
| `NVIDIA_API_KEY` | (required) | note parser |

Examples:

```
WS_ENDPOINT=production docker compose up                                    # the one graded run
WS_HOST=ws://localhost:8000 GRADER_URL=http://localhost:8000 docker compose up  # another server
```

## Logs

Everything is written to `logs/` (mounted from the host, so it survives `docker compose down`):

| File | Contents |
|---|---|
| `producer-<endpoint>-<time>.log` | messages received from the WebSocket, produced and delivered to Kafka, every 10 s |
| `consumer-<time>.log` | messages, swipes, duplicates, suspects and alerts written per pattern, every 10 s; one `SUSPECTED` line per alert; alert sender replies |
| `notes-<time>.jsonl` | each cardholder note, the LLM's parsed result, and timing |
| `submit-<round_id>-<time>.json` | the `/submit` request and the grader's reply |

## State in Redis

All keys have bounded TTLs (30 real minutes; a round lasts about 19), and per-card histories are
also trimmed by event time (12 simulated hours).

| Key | Type | Purpose |
|---|---|---|
| `seen:{txn_id}` | string, `SET NX EX` 10 min | duplicate detection |
| `travel:{card_id}` / `geo:{card_id}` | sorted set / GEO set | pattern 1: in-person swipes by event time, and their positions |
| `notes:{card_id}`, `note_pending:{card_id}` | list / string | pattern 1: parsed travel notes; a card whose note is still being parsed |
| `alerts:{card_id}` | sorted set | pattern 1: alert times, one alert per card per 2 simulated hours |
| `small:{card_id}` | sorted set | pattern 2: swipes under $2.00 by event time |
| `ct_alerts:{card_id}` | sorted set | pattern 2: alert times, one alert per card per simulated hour |
