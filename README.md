# CFO Orchestrator

Multi-modal AI middleware that receives messages (text + media) from Chatwoot and WeChat, debounces them per sender, converts media formats, and orchestrates parallel Dify AI pipelines for replies and profile analysis.

Chatwoot serves as the **unified inbox** — all inbound messages from any source are mirrored to Chatwoot as incoming customer messages (with audio transcribed to text and files attached), and AI replies are sent back as outgoing agent messages.

## Request Flow

```
POST /v1/ingest/raw
  → parse multipart (metadata JSON + file)
  → filter typing events → 200 OK
  → save file to disk
  → if voice .silk → convert to .mp3 (ffmpeg)
  → if voice → transcribe via Dify STT
  → mirror to Chatwoot (incoming, with attachment if file)
  → aggregator.Push(transcribed text + file) → 202 Accepted
        │
        │ (15s debounce timer fires)
        ▼
  → select Dify API keys via WORKFLOW_MAP
  → upload files to Dify
  → run in parallel:
      ├─ "reply" (chat app) → generate conversational reply
      └─ "analyze" (workflow app) → extract/update user profile
  → send reply to origin channel + Chatwoot (outgoing)
```

## Project Structure

```
cmd/server/main.go           Entry point, DI wiring, graceful shutdown
internal/
  config/config.go           Env var parsing
  model/types.go             Shared domain types
  filter/chatwoot.go         Drop typing_on/off events
  storage/media.go           Save files to data/media/{type}/{y}/{m}/{d}/{uuid}.ext
  handler/ingest.go          POST /v1/ingest/raw (silk conversion + STT at ingest)
  aggregator/debounce.go     sync.Map-based 15s debounce per sender
  router/workflow.go         WORKFLOW_MAP → Dify API key selection
  media/convert.go           .silk → .mp3 via ffmpeg
  media/transcribe.go        Audio → text via Dify STT (with correct MIME type)
  dify/client.go             Dify /files/upload + /workflows/run + /chat-messages
  dify/types.go              Dify request/response structs (workflow + chat)
  db/postgres.go             pgx pool init
  db/user_profile.go         user_profiles upsert/get
  egress/chatwoot.go         Send/SendWithAttachment to Chatwoot (account-scoped)
  egress/wechat.go           Send replies to WeChat
  mirror/chatwoot.go         Mirror inbound messages to Chatwoot as incoming
migrations/                  SQL migrations
```

## Prerequisites

- Go 1.22+
- PostgreSQL 15+
- ffmpeg (for silk → mp3 conversion)
- Docker & Docker Compose (optional)

## Quick Start

### With Docker

```bash
cp .env.example .env
# Edit .env with your actual values

make docker-up
```

Migrations run automatically on first start (mounted into postgres `initdb.d`).

### Without Docker

```bash
cp .env.example .env
# Edit .env with your actual values

# Run migration
psql $DATABASE_URL -f migrations/001_create_user_profiles.sql

# Build and run
make build
./bin/server
```

## Configuration

| Variable | Required | Default | Description |
|---|---|---|---|
| `PORT` | No | `8080` | HTTP server port |
| `DATABASE_URL` | Yes | — | PostgreSQL connection string |
| `DIFY_BASE_URL` | No | `https://api.dify.ai/v1` | Dify API base URL |
| `WORKFLOW_MAP` | Yes | — | JSON map of app keys (see below) |
| `CHATWOOT_BASE_URL` | Yes | — | Chatwoot instance URL |
| `CHATWOOT_TOKEN` | Yes | — | Chatwoot API access token |
| `CHATWOOT_ACCOUNT_ID` | No | `1` | Chatwoot account ID |
| `WECHAT_BASE_URL` | No | — | WeChat API base URL |
| `WECHAT_TOKEN` | No | — | WeChat access token |
| `DEBOUNCE_WINDOW` | No | `15s` | Per-sender debounce duration |
| `DATA_DIR` | No | `./data` | Local file storage root |

### WORKFLOW_MAP

JSON object mapping app roles to Dify API keys. Two keys are used:

- **`reply`** — Dify **chat app** key, used for generating conversational replies and STT
- **`analyze`** — Dify **workflow app** key, used for profile analysis and structured data extraction

Both run in parallel after debounce. Falls back through: `workflow_alias` → `msg_type` → key name.

```json
{
  "reply": "app-xxx",
  "analyze": "app-yyy"
}
```

## API

### `GET /healthz`

Returns `200 OK` with `{"status": "ok"}`.

### `POST /v1/ingest/raw`

Accepts multipart form data:

| Field | Type | Description |
|---|---|---|
| `metadata` | JSON string | `IngestMetadata` object (see below) |
| `content` | string | Text content (optional) |
| `file` | file | Attached media file (optional) |

**IngestMetadata:**

```json
{
  "sender_id": "u1",
  "msg_type": "text",
  "workflow_alias": "",
  "origin": "wechat",
  "conversation_id": "123",
  "event": "message_created"
}
```

**Responses:**

- `202 Accepted` — message buffered for processing
- `200 OK` — typing event filtered (no processing)
- `400 Bad Request` — missing or invalid metadata

## Testing

```bash
# Run all tests
make test

# Manual test — text message
curl -X POST http://localhost:8080/v1/ingest/raw \
  -F 'metadata={"sender_id":"u1","msg_type":"text","origin":"wechat","conversation_id":"1","event":"message_created"}' \
  -F 'content=Hello world'

# Manual test — voice message
curl -X POST http://localhost:8080/v1/ingest/raw \
  -F 'metadata={"sender_id":"u1","msg_type":"voice","origin":"wechat","conversation_id":"1","event":"message_created"}' \
  -F 'file=@recording.mp3'

# Manual test — typing event (should return 200, no processing)
curl -X POST http://localhost:8080/v1/ingest/raw \
  -F 'metadata={"sender_id":"u1","event":"conversation_typing_on","origin":"chatwoot"}'
```

## Make Targets

| Target | Description |
|---|---|
| `make build` | Build binary to `bin/server` |
| `make run` | Run with `go run` |
| `make test` | Run tests with race detector |
| `make lint` | Run golangci-lint |
| `make migrate` | Print migration command |
| `make docker-up` | Start services with Docker Compose |
| `make docker-down` | Stop services |

## Design Decisions

- **Real-time audio processing** — silk-to-mp3 conversion and STT happen at ingest, not in the async pipeline
- **Parallel Dify calls** — chat reply and profile analysis run concurrently after debounce
- **Chatwoot message direction** — mirrored messages are `incoming` (customer), replies are `outgoing` (agent)
- **Account-scoped Chatwoot API** — uses `/api/v1/accounts/{id}/conversations/...` format
- **MIME-aware STT** — sets correct Content-Type on audio uploads so Dify accepts them
- **202 Accepted** for buffered messages, **200 OK** for filtered typing events
- **sync.Map** for debounce — no Redis needed at current scale
- **Constructor injection** — no DI framework, all wiring in `main.go`
- **log/slog** with JSON output for structured logging
- **No ORM** — raw SQL via pgx for full control
