# NigraniAI log service

Receives a client's application logs in the client's own format, masks personal data, queues them in
**Kafka**, and writes them out in the [NigraniAI Log Format](../docs/log-format.md). Java 21.

```
client app ──POST /ingest──► RECEIVER ──► Kafka topic ──► WRITER ──► data/out/<client>/activity-YYYY-MM-DD.ndjson
              (API key)      check key        "nigrani.logs"   batches of 1,000 / 0.5 s
                             map fields       7 days / 1 GB     skips ids already written
                             validate                           commits to Kafka only after
                             mask personal data                 the file is safely on disk
```

**Nothing is lost and nothing is doubled.** The receiver says "accepted" only after Kafka has stored every
line (`acks=all`, idempotent producer). The writer tells Kafka a batch is done only after it is on disk
(`fsync`). After a crash it re-reads the unfinished batch and skips ids it already wrote.

Today the writer saves to **local files**. Saving to Supabase (`guardrail.activity_logs`, which the dashboard
reads) is the next step: a new `Sink` class, with nothing else changing.

## 1. What you need

| Tool | Version | Check |
|---|---|---|
| Java (JDK) | 21 | `java -version` |
| Maven | 3.9+ | `mvn -v` |
| Docker Desktop | any recent, **running** | `docker info` |
| Python | 3.10+ (only for the test tools) | `python3 --version` (Windows: `py --version`) |

Give Docker Desktop at least 3 GB of memory (Settings → Resources). While running, Kafka uses about
0.6 GB, Kafka UI 0.3 GB and the log service 0.3 GB; on disk, 3-4 GB including Docker itself.

## 2. Run it

From the `log-service/` folder. Windows PowerShell commands are the same unless shown.

```bash
docker compose up -d                 # Kafka + Kafka UI (first time: downloads ~0.7 GB)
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
| `data/out/shopsmart/` | the written logs, one file per day |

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

# 3. Compare what was written with the originals
python3 tools/verify_output.py
#  missing 0 · duplicate ids 0 · field mismatches 0 · possible unmasked PII 0 · RESULT PASS
```

To see that a crash loses nothing, press Ctrl+C on the log service while step 2 is running. Start it again,
let `send_logs.py` retry, and run step 3. Delete `data/out/` before a fresh run.

`data/` is git-ignored: the samples can hold the test shop's personal data.

## 6. Settings (environment variables, all optional)

| Variable | Default | |
|---|---|---|
| `NIGRANI_KAFKA` | `localhost:9092` | Kafka bootstrap servers |
| `NIGRANI_TOPIC` | `nigrani.logs` | topic name |
| `NIGRANI_TOPIC_PARTITIONS` | `3` | partitions when the topic is first created |
| `NIGRANI_PORT` | `8095` | receiver HTTP port |
| `NIGRANI_CLIENTS` | `config/clients.json` | client keys and mappings |
| `NIGRANI_OUT` | `data/out` | where the writer saves files |

## 7. Code map

| File | Does |
|---|---|
| `Receiver.java` | HTTP: `POST /ingest`, `GET /health` (Javalin, virtual threads) |
| `IngestService.java` | parse body → map → validate → mask → send to Kafka, wait for Kafka's confirmation |
| `ClientRegistry.java` | API keys (SHA-256 only), rate limits, each client's mapping |
| `LogMapper.java` | client fields → NigraniAI fields, times, levels |
| `LogValidator.java` | checks a line, masks it, fills server fields, puts columns in table order |
| `PiiMasker.java` | finds and masks personal data (port of `dashboard/consent_service/pii_engine.py`) |
| `Writer.java` | Kafka → sink in batches; commits offsets only after the sink stored them |
| `Sink.java`, `FileSink.java` | where rows go; the file sink skips ids it already holds |
| `Topics.java` | creates the topic with its 7-day / 1 GB limit |
| `Check.java` | the `check` dry run |

Tests: `mvn test` (30 tests: masking, mapping, validation, keys, file sink, writer retries, ingest).

## Not done yet

- **Supabase sink:** bulk insert into `guardrail.activity_logs` so the dashboard shows these logs.
- **`database_logs`:** database events (`kind: "db"`) are not accepted yet.
- **Load test** (2,000 lines/s for 10 min), a `/metrics` endpoint, and Fluent Bit / OpenTelemetry examples.
- **Production Kafka:** more than one broker, TLS and authentication, before it holds real clients' logs.
