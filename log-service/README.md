# NigraniAI log service

Receives a client's application logs in the client's own format, masks personal data, queues them in
**Kafka**, and stores them in **ClickHouse** in the [NigraniAI Log Format](../docs/log-format.md). Java 21.

```
client app ──POST /ingest──► RECEIVER ──► Kafka topic ──► WRITER ──► ClickHouse  nigrani.activity_logs
              (API key)      check key        "nigrani.logs"   batches of 1,000 / 0.5 s
                             map fields       7 days / 1 GB     skips ids already stored
                             validate                           commits to Kafka only after
                             mask personal data                 ClickHouse has it on disk
```

Why this shape scales: Kafka absorbs bursts and lets more writers run side by side; ClickHouse stores logs
compressed (ShopSmart's logs take 1/17 of their size) and counts or searches billions of rows quickly. Many
clients share one table, kept apart by `client_id`. Rows are kept 400 days (DPDP Rules, Rule 8(3) asks for
one year), then removed automatically.

**Nothing is lost and nothing is doubled.** The receiver says "accepted" only after Kafka has stored every
line (`acks=all`, idempotent producer). The writer tells Kafka a batch is done only after ClickHouse has it on
disk. After a crash it re-reads the unfinished batch and skips ids ClickHouse already holds. If ClickHouse is
down, logs wait in Kafka and the writer retries until it is back.

The dashboard reads these logs when its `.env` has `LOG_STORE=clickhouse` (see `dashboard/README.md` §11). For
machines without Docker, `NIGRANI_SINK=file` writes local NDJSON files instead of ClickHouse.

## 1. What you need

| Tool | Version | Check |
|---|---|---|
| Java (JDK) | 21 | `java -version` |
| Maven | 3.9+ | `mvn -v` |
| Docker Desktop | any recent, **running** | `docker info` |
| Python | 3.10+ (only for the test tools) | `python3 --version` (Windows: `py --version`) |

Give Docker Desktop **4 GB** of memory (Settings → Resources). While running: Kafka about 0.5 GB, Kafka UI
0.2 GB, ClickHouse 0.3-1.5 GB (capped at 2 GB; `clickhouse/low-memory*.xml` trim its caches and threads for
small machines; it refuses work below about 1 GB), the log service 0.3 GB. On disk, about 4-5 GB including
Docker itself.

## 2. Run it

From the `log-service/` folder. Windows PowerShell commands are the same unless shown.

```bash
docker compose up -d                 # Kafka, Kafka UI, ClickHouse (first time: downloads ~1.2 GB)
mvn -q package                       # builds target/log-service.jar and runs the tests

java -jar target/log-service.jar keygen shopsmart
#  → prints an API key (nlk_…) and a line for config/clients.json

cp config/clients.example.json config/clients.json      # Windows: copy config\clients.example.json config\clients.json
#  → paste the key_sha256 that keygen printed into config/clients.json

java -jar target/log-service.jar all # receiver + writer → http://localhost:8095
```

| Open | What you see |
|---|---|
| http://localhost:8095/health | `{"ok":true,"kafka":"up",…}` |
| http://localhost:8080 | Kafka UI: topic `nigrani.logs`, its messages, and the `nigrani-writer` group's lag |
| http://localhost:8123/play | ClickHouse query page (user `nigrani`, password `nigrani-local`), e.g. `SELECT service, count() FROM nigrani.activity_logs GROUP BY service` |

All three listen on this computer only (127.0.0.1). The ClickHouse password in `docker-compose.yml` is for a
laptop; set a real one anywhere else.

Stop: Ctrl+C, then `docker compose down` (keeps queued logs) or `docker compose down -v` (deletes them).

The receiver and writer can also run as two processes: `java -jar target/log-service.jar receiver` and
`… writer`.

## 3. Connect a client: the log mapping

Each client has a mapping file in `config/mappings/` that turns its field names into ours.
`config/mappings/shopsmart.json` is the example:

```json
{ "config_version": 1,
  "fields":    { "@timestamp": "logged_at", "log.level": "level", "service.name": "service", "...": "..." },
  "defaults":  { "kind": "system" },
  "level_map": { "warning": "WARN" },
  "value_map": { "actor_type": { "patient": "customer" } },
  "timezone":  "UTC" }
```

- `fields`: their name → our name. A dotted name matches a literal key first (`"log.level"`), then a nested
  path (`{"log": {"level": …}}`).
- Fields that aren't mapped and aren't ours already are kept in `details`.
- `timezone` is used for timestamps written without a zone.

Try a mapping on a log file before going live. It needs no Kafka:

```bash
java -jar target/log-service.jar check config/mappings/shopsmart.json some-logs.ndjson
#  2000 lines: 2000 would be accepted, 0 rejected; 99 with personal data masked {card=27, email=19, …}
```

## 4. Sending logs

```
POST http://localhost:8095/ingest
Authorization: Bearer nlk_…
Content-Type: application/x-ndjson          (or application/json)
Content-Encoding: gzip                      (optional)
```

The body is one JSON object, a JSON array of objects, or NDJSON (one object per line). Limits: 5 MB per
request (20 MB unzipped) and 10,000 lines.

| Reply | Meaning |
|---|---|
| `202 {"accepted": 498, "rejected": [{"index": 7, "reason": "missing required field 'service'"}]}` | Stored in Kafka. Bad lines are listed; the rest is kept. |
| `400` | Not JSON, empty, or every line rejected (reasons listed). |
| `401` | Missing or wrong API key. |
| `413` | Body too large or too many lines. |
| `429` + `Retry-After` | The client's `rate_limit_per_sec` was reached. |
| `503` + `Retry-After` | Kafka unavailable. Send again; if part of the batch had already gone through, those lines are stored twice (with different ids). |

```bash
curl -X POST http://localhost:8095/ingest -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" \
     -d '{"@timestamp":"2026-12-03T10:00:00Z","log.level":"info","service.name":"api-gateway","event.category":"request","message":"GET /health 200"}'
```

## 5. Test with ShopSmart's real logs

```bash
# 1. Read-only export of ShopSmart's newest 2,000 log lines from Supabase (needs the dashboard .env)
python3 tools/export_shopsmart_sample.py --env ../dashboard/.env --rows 2000

# 2. Send them, adding made-up personal data to 100 lines to watch it being masked
python3 tools/send_logs.py data/shopsmart-sample.ndjson --key nlk_… --inject-pii 100

# 3. Compare what ClickHouse holds with the originals
python3 tools/verify_output.py --clickhouse shopsmart
#  missing 0 · duplicate ids 0 · field mismatches 0 · possible unmasked PII 0 · RESULT PASS
```

Tested this way: 2,000 ShopSmart lines with made-up personal data in 100; 20,000 lines with the writer killed
3 times while catching up (2 replays caught, 0 duplicates); and 20,000 lines with ClickHouse switched off for
20 seconds mid-stream (all arrived once it was back). To start clean:
`curl -u nigrani:nigrani-local localhost:8123 --data-binary "TRUNCATE TABLE nigrani.activity_logs"`.

`data/` is git-ignored: the samples can hold the test shop's personal data.

## 6. Move a client's existing logs from Supabase

```bash
python3 tools/import_supabase.py --env ../dashboard/.env --client shopsmart            # once
python3 tools/import_supabase.py --env ../dashboard/.env --client shopsmart --follow   # and keep copying
```

Reads `guardrail.activity_logs` (never writes to Supabase) and copies it into ClickHouse with the same ids,
skipping rows already there; progress is kept in `data/import-<client>.json`. ShopSmart's 44,935 lines took
52 seconds. `--follow` bridges the time until the client's apps send to `/ingest` themselves.

## 7. Settings (environment variables, all optional)

| Variable | Default | |
|---|---|---|
| `NIGRANI_KAFKA` | `localhost:9092` | Kafka bootstrap servers |
| `NIGRANI_TOPIC` | `nigrani.logs` | topic name |
| `NIGRANI_TOPIC_PARTITIONS` | `3` | partitions when the topic is first created |
| `NIGRANI_PORT` | `8095` | receiver HTTP port |
| `NIGRANI_CLIENTS` | `config/clients.json` | client keys and mappings |
| `NIGRANI_SINK` | `clickhouse` | `clickhouse`, or `file` for local NDJSON files |
| `NIGRANI_CLICKHOUSE_URL` | `http://localhost:8123` | ClickHouse HTTP address |
| `NIGRANI_CLICKHOUSE_USER` / `_PASSWORD` | `nigrani` / `nigrani-local` | ClickHouse login |
| `NIGRANI_OUT` | `data/out` | file sink folder; refused rows go to `data/dead-letter/` |

## 8. Code map

| File | Does |
|---|---|
| `Receiver.java` | HTTP: `POST /ingest`, `GET /health` (Javalin, virtual threads) |
| `IngestService.java` | parse body → map → validate → mask → send to Kafka, wait for Kafka's confirmation |
| `ClientRegistry.java` | API keys (SHA-256 only), rate limits, each client's mapping |
| `LogMapper.java` | client fields → NigraniAI fields, times, levels |
| `LogValidator.java` | checks a line, masks it, fills server fields, puts columns in table order |
| `PiiMasker.java` | finds and masks personal data (port of `dashboard/consent_service/pii_engine.py`) |
| `Writer.java` | Kafka → sink in batches; commits offsets only after the sink stored them |
| `Sink.java` | where rows go |
| `ClickHouseSink.java` | batch insert into ClickHouse, skips ids already stored, sets refused rows aside |
| `FileSink.java` | local NDJSON files (no Docker needed) |
| `clickhouse-schema.sql` | the ClickHouse table (created on start) |
| `Topics.java` | creates the topic with its 7-day / 1 GB limit |
| `Check.java` | the `check` dry run |

Tests: `mvn test` (30 tests: masking, mapping, validation, keys, file sink, writer retries, ingest), and with
ClickHouse running `NIGRANI_TEST_CLICKHOUSE=1 mvn test` (2 more against the real ClickHouse).

## Not done yet

- **Archive:** logs older than 90 days exported to compressed files (S3 later).
- **`database_logs`:** database events (`kind: "db"`) are not accepted yet.
- **Load test** (2,000 lines/s for 10 min), a `/metrics` endpoint, and Fluent Bit / OpenTelemetry examples.
- **Production Kafka:** more than one broker, TLS and authentication, before it holds real clients' logs.
