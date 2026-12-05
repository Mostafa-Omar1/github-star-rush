# GitHub Star Rush and Bot Share

Real-time pipeline over public GitHub events.

```
GitHub events API -> NiFi (dedup + filter) -> Kafka: github-stars -> Spark Structured Streaming -> Console
```

## Files

| File | Purpose |
|---|---|
| `docker-compose.yml` | Runs Kafka and NiFi |
| `nifi/build_flow.py` | Builds the NiFi flow automatically |
| `nifi/flow-definition.json` | Exported flow definition |
| `spark/star_rush.py` | Computes stars per repository and bot share |
| `run_spark.sh` | Runs the Spark job (macOS) |
| `tests/sample_events.json` | Known sample for testing |
| `fallback/sample_events.json` | Same sample, read by NiFi when offline |

## Requirements

Docker Desktop, Python 3 and Java 21.

## Running

1. Start NiFi and Kafka:

```bash
docker compose up -d
```

2. Create the topic:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic github-stars --bootstrap-server localhost:9092
```

3. Wait for http://localhost:8080/nifi to open, then build the flow (once):

```bash
python3 nifi/build_flow.py
```

4. In NiFi, disable `Poll GitHub events` (to test with the sample), then start the process group.

5. Install PySpark (once):

```bash
python3 -m venv .venv && .venv/bin/pip install pyspark==4.0.1
```

6. Run Spark:

```bash
./run_spark.sh
```

`run_spark.sh` assumes Java 21 from Homebrew. If yours is elsewhere, set `JAVA_HOME` before running it.

## Expected result with the sample

`demo/alpha = 2`, `demo/beta = 1` and `bot_share_pct = 40.0`

## Stopping

```bash
docker compose stop
```

## Filtering

- Duplicate events are dropped by `event_id`.
- `DeleteEvent` and events missing `id` or `repo` are dropped.
- `WatchEvent` is flagged as a star, and logins ending in `[bot]` are flagged as bots.
- User logins are never sent to Kafka.
