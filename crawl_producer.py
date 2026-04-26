"""
multilingo/kafka/producer/crawl_producer.py

Simulates a multilingual web crawl pipeline publishing raw documents
to Kafka topics, partitioned by language.

Interview talking points:
- Language-based topic routing (raw.text.en / raw.text.hi / raw.text.multilingual)
- Dead letter queue for malformed records
- Idempotent producer config for exactly-once-ish delivery
- Schema enforcement before publish
- Backpressure via delivery callbacks
"""

import json
import logging
import time
import uuid
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from confluent_kafka import Producer, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("crawl_producer")


# ─── Schema ────────────────────────────────────────────────────────────────────

@dataclass
class RawDocument:
    doc_id: str
    url: str
    language: str
    source: str
    text: str
    word_count: int
    crawl_timestamp: str
    producer_timestamp: str = ""

    def __post_init__(self):
        if not self.producer_timestamp:
            self.producer_timestamp = datetime.now(timezone.utc).isoformat()

    def is_valid(self) -> tuple[bool, Optional[str]]:
        """Validate before publishing. Returns (valid, reason)."""
        if not self.url.startswith("http"):
            return False, f"Invalid URL: {self.url}"
        if not self.text or self.word_count < 10:
            return False, f"Text too short: {self.word_count} words"
        if self.language not in ("en", "hi", "multilingual", "unknown"):
            return False, f"Unknown language: {self.language}"
        return True, None

    def to_bytes(self) -> bytes:
        return json.dumps(asdict(self)).encode("utf-8")


# ─── Topic routing ─────────────────────────────────────────────────────────────

LANGUAGE_TOPIC_MAP = {
    "en": "raw.text.en",
    "hi": "raw.text.hi",
}

def route_topic(language: str) -> str:
    """Route doc to language-specific topic; fall back to multilingual."""
    return LANGUAGE_TOPIC_MAP.get(language, "raw.text.multilingual")


# ─── Producer ──────────────────────────────────────────────────────────────────

def build_producer(bootstrap_servers: str = "localhost:9092") -> Producer:
    """
    Key config choices to know for interviews:
    - enable.idempotence: prevents duplicate messages on retry
    - acks=all: waits for all replicas, strongest durability guarantee
    - compression.type=snappy: good for text — fast + decent ratio
    - linger.ms=5: small batch window to improve throughput without much latency hit
    """
    return Producer({
        "bootstrap.servers": bootstrap_servers,
        "enable.idempotence": True,
        "acks": "all",
        "retries": 5,
        "retry.backoff.ms": 300,
        "compression.type": "snappy",
        "linger.ms": 5,
        "batch.size": 65536,          # 64KB batches
        "message.max.bytes": 10485760, # 10MB for large docs
    })


def delivery_callback(err, msg):
    """Called asynchronously when Kafka confirms delivery or fails."""
    if err:
        logger.error(
            "Delivery FAILED | topic=%s partition=%s | %s",
            msg.topic(), msg.partition(), err
        )
    else:
        logger.debug(
            "Delivered | topic=%s partition=%s offset=%s",
            msg.topic(), msg.partition(), msg.offset()
        )


# ─── Main publish flow ─────────────────────────────────────────────────────────

def publish_documents(docs: list[dict], producer: Producer) -> dict:
    """
    Publish a batch of raw crawl documents.
    - Valid docs → language-routed topic
    - Invalid docs → dead.letter topic
    Returns stats dict.
    """
    stats = {"published": 0, "dead_lettered": 0, "errors": 0}

    for raw in docs:
        doc = RawDocument(
            doc_id=str(uuid.uuid4()),
            url=raw.get("url", ""),
            language=raw.get("language", "unknown"),
            source=raw.get("source", "unknown"),
            text=raw.get("text", ""),
            word_count=raw.get("word_count", 0),
            crawl_timestamp=raw.get("crawl_timestamp", ""),
        )

        valid, reason = doc.is_valid()

        if not valid:
            logger.warning("Dead-lettering doc | url=%s | reason=%s", doc.url, reason)
            producer.produce(
                topic="dead.letter",
                key=doc.doc_id.encode(),
                value=json.dumps({"doc": asdict(doc), "reason": reason}).encode(),
                on_delivery=delivery_callback,
            )
            stats["dead_lettered"] += 1
            continue

        topic = route_topic(doc.language)
        try:
            producer.produce(
                topic=topic,
                # Partition key = URL domain so docs from same site stay ordered
                key=doc.url.split("/")[2].encode() if "/" in doc.url else b"unknown",
                value=doc.to_bytes(),
                on_delivery=delivery_callback,
            )
            logger.info(
                "Published | topic=%-25s lang=%-5s words=%-4d url=%s",
                topic, doc.language, doc.word_count, doc.url[:60]
            )
            stats["published"] += 1
        except KafkaException as e:
            logger.error("Produce error | url=%s | %s", doc.url, e)
            stats["errors"] += 1

        # Poll to trigger delivery callbacks (non-blocking)
        producer.poll(0)

    # Wait for all in-flight messages to be acknowledged
    logger.info("Flushing producer...")
    producer.flush(timeout=30)
    return stats


# ─── Entry point ───────────────────────────────────────────────────────────────

def main():
    data_path = Path(__file__).parent.parent.parent / "data" / "sample" / "crawl_dump.json"
    logger.info("Loading crawl dump from %s", data_path)

    with open(data_path) as f:
        documents = json.load(f)

    logger.info("Loaded %d documents", len(documents))

    producer = build_producer()
    stats = publish_documents(documents, producer)

    logger.info(
        "Done — published=%d dead_lettered=%d errors=%d",
        stats["published"], stats["dead_lettered"], stats["errors"]
    )


if __name__ == "__main__":
    main()
