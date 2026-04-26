"""
ingest_consumer.py  (Module 2 — updated)

Changes from Module 1:
  - TODO replaced with real Ray scoring call
  - Added --mode flag: 'log' (Module 1 behaviour) | 'ray' (Module 2)
  - Ray mode hands each doc to score_document() and logs the result
  - MinIO write is handled inside ray/pipeline.py for separation of concerns

Run modes:
  python3 ingest_consumer.py           # default: log mode (Module 1)
  python3 ingest_consumer.py --ray     # Ray scoring mode (Module 2)
"""

import argparse
import json
import logging
import signal
import time
from collections import defaultdict
from dataclasses import dataclass

from confluent_kafka import Consumer, KafkaError, KafkaException

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("ingest_consumer")

TOPICS = ["raw.text.en", "raw.text.hi", "raw.text.multilingual"]


# ── Consumer config ───────────────────────────────────────────────────────────

def build_consumer(
    bootstrap_servers: str = "localhost:9092",
    group_id: str = "multilingo-ingest-v1",
) -> Consumer:
    return Consumer({
        "bootstrap.servers": bootstrap_servers,
        "group.id": group_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "max.poll.interval.ms": 300000,
        "session.timeout.ms": 30000,
        "heartbeat.interval.ms": 10000,
    })


# ── Metrics ───────────────────────────────────────────────────────────────────

@dataclass
class IngestionMetrics:
    total_consumed: int = 0
    total_words: int = 0
    errors: int = 0
    ray_passed: int = 0
    ray_rejected: int = 0
    start_time: float = 0.0

    def __post_init__(self):
        self.by_topic    = defaultdict(int)
        self.by_language = defaultdict(int)
        self.start_time  = time.time()

    def record(self, topic: str, language: str, word_count: int):
        self.total_consumed += 1
        self.by_topic[topic] += 1
        self.by_language[language] += 1
        self.total_words += word_count

    def report(self):
        elapsed = time.time() - self.start_time
        rate    = self.total_consumed / elapsed if elapsed > 0 else 0
        logger.info("── Ingestion stats ────────────────────────────")
        logger.info("  Total consumed : %d  (%.1f docs/sec)", self.total_consumed, rate)
        logger.info("  Total words    : %d", self.total_words)
        logger.info("  Errors         : %d", self.errors)
        if self.ray_passed or self.ray_rejected:
            total_scored = self.ray_passed + self.ray_rejected
            pass_pct = 100 * self.ray_passed / max(total_scored, 1)
            logger.info("  Ray passed     : %d / %d  (%.0f%%)", self.ray_passed, total_scored, pass_pct)
        for topic, count in sorted(self.by_topic.items()):
            logger.info("  %-30s %d", topic, count)
        for lang, count in sorted(self.by_language.items()):
            logger.info("  lang=%-10s %d", lang, count)
        logger.info("───────────────────────────────────────────────")


# ── Message processing ────────────────────────────────────────────────────────

def process_message(msg_value: bytes, topic: str, metrics: IngestionMetrics,
                    ray_scorer=None, lang_detector=None) -> dict | None:
    try:
        doc = json.loads(msg_value.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as e:
        logger.error("Deserialise error | topic=%s | %s", topic, e)
        metrics.errors += 1
        return None

    required = {"doc_id", "url", "language", "text", "word_count"}
    if not required.issubset(doc.keys()):
        logger.warning("Schema mismatch | missing=%s", required - doc.keys())
        metrics.errors += 1
        return None

    metrics.record(topic, doc["language"], doc["word_count"])

    # ── Module 2: Ray scoring ─────────────────────────────────────────────────
    if ray_scorer and lang_detector:
        from dataclasses import asdict
        try:
            result = ray_scorer(doc, lang_detector)
            status = "PASS ✓" if result.passed else "FAIL ✗"
            logger.info(
                "%s | score=%.2f | lang=%-5s | entropy=%.2f | words=%-4d | %s",
                status,
                result.composite_score,
                result.detected_language,
                result.char_entropy,
                result.word_count,
                result.reject_reason or doc.get("url", "")[:50],
            )
            if result.passed:
                metrics.ray_passed += 1
            else:
                metrics.ray_rejected += 1
        except Exception as e:
            logger.error("Ray scoring error | doc_id=%s | %s", doc.get("doc_id", "?"), e)
            metrics.errors += 1
    else:
        # Module 1 behaviour — just log
        logger.info(
            "Consumed | topic=%-25s lang=%-5s words=%-4d doc_id=%s",
            topic, doc["language"], doc["word_count"], doc["doc_id"][:8]
        )

    return doc


# ── Shutdown ──────────────────────────────────────────────────────────────────

_running = True

def handle_shutdown(sig, frame):
    global _running
    logger.info("Shutdown signal received, draining...")
    _running = False


# ── Main ──────────────────────────────────────────────────────────────────────

def consume(use_ray: bool = False, max_messages: int = 0):
    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    ray_scorer    = None
    lang_detector = None

    if use_ray:
        import ray as _ray
        from pipeline.quality_scorer import LanguageDetector, score_document

        if not _ray.is_initialized():
            _ray.init(ignore_reinit_error=True, logging_level=logging.WARNING)
        logger.info("Ray initialized | CPUs=%s", _ray.available_resources().get("CPU", "?"))

        lang_detector = LanguageDetector.remote()
        ray_scorer    = score_document
        logger.info("Ray LanguageDetector actor ready")

    consumer  = build_consumer()
    consumer.subscribe(TOPICS)
    logger.info("Subscribed to topics: %s", TOPICS)

    metrics     = IngestionMetrics()
    processed   = 0
    empty_polls = 0

    try:
        while _running:
            msg = consumer.poll(timeout=2.0)

            if msg is None:
                empty_polls += 1
                if empty_polls >= 5:
                    logger.info("No new messages (5 empty polls). Exiting.")
                    break
                continue

            empty_polls = 0

            if msg.error():
                code = msg.error().code()
                if code == KafkaError._PARTITION_EOF:
                    continue
                elif code == KafkaError.UNKNOWN_TOPIC_OR_PART:
                    logger.warning("Topic not ready: %s", msg.topic())
                    time.sleep(2)
                    continue
                else:
                    raise KafkaException(msg.error())

            doc = process_message(msg.value(), msg.topic(), metrics, ray_scorer, lang_detector)

            if doc is not None:
                consumer.commit(message=msg, asynchronous=False)
                processed += 1

            if processed % 10 == 0 and processed > 0:
                metrics.report()

            if max_messages and processed >= max_messages:
                logger.info("Reached max_messages=%d, stopping.", max_messages)
                break

    finally:
        metrics.report()
        consumer.close()
        if use_ray:
            import ray as _ray
            _ray.shutdown()
        logger.info("Consumer closed cleanly.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--ray", action="store_true", help="Enable Ray quality scoring")
    args = parser.parse_args()
    consume(use_ray=args.ray)
