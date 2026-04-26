# MultiLingo — Module 1: Kafka Ingest

Streaming ingest layer for a multilingual LLM training data pipeline.

## Architecture

```
Web crawl / Wikipedia / GitHub
         │
         ▼
  crawl_producer.py          ← validates + routes by language
         │
    ┌────┴─────────────────┐
    ▼                       ▼
raw.text.en          raw.text.hi          raw.text.multilingual
(4 partitions)       (4 partitions)       (8 partitions)
    │                                         │
    └─────────────────────┬───────────────────┘
                          ▼
               ingest_consumer.py      ← reads, validates, logs metrics
                          │
                    [Module 2: Ray]    ← quality scoring + filtering
```

## Quick start

### 1. Start Kafka

```bash
make up
```

Open Kafka UI at http://localhost:8080 to watch topics live.

### 2. Install Python deps

```bash
make install
```

### 3. Publish documents

```bash
make produce
```

Expected output:
```
Published | topic=raw.text.en          lang=en    words=62   url=https://en.wikipedia.org/...
Published | topic=raw.text.hi          lang=hi    words=35   url=https://hi.wikipedia.org/...
Dead-lettering doc | url=INVALID_URL_NO_SCHEME | reason=Invalid URL
...
Done — published=6 dead_lettered=1 errors=0
```

### 4. Consume and inspect

```bash
make consume
```

### 5. Check consumer lag

```bash
make lag
```

## Key design decisions (for interviews)

| Decision | Why |
|---|---|
| Language-routed topics | Enables downstream consumers to scale per-language independently |
| Dead letter queue | Malformed docs don't block the pipeline; reviewable later |
| Idempotent producer | Prevents duplicates on retry without 2PC overhead |
| Manual offset commit | At-least-once delivery — no message lost on consumer crash |
| Partition key = URL domain | Docs from the same site stay ordered; avoids cross-partition shuffle later |
| Snappy compression | ~40% size reduction on text, minimal CPU overhead |

## What the next module adds (Ray)

The consumer's `process_message()` has a `TODO` comment where Ray slots in:
- Language detection (langdetect / fastText)
- Perplexity scoring (KenLM)
- Quality filtering (remove boilerplate, short/spam docs)
- Results written back to S3 as Parquet

## Files

```
multilingo/
├── docker-compose.yml          Kafka + Zookeeper + Kafka UI
├── Makefile                    Common commands
├── kafka/
│   ├── requirements.txt
│   ├── producer/
│   │   └── crawl_producer.py   Validates + publishes to language topics
│   └── consumer/
│       └── ingest_consumer.py  Reads, deserialises, tracks metrics
└── data/
    └── sample/
        └── crawl_dump.json     8 sample multilingual docs (incl. 1 bad one)
```
