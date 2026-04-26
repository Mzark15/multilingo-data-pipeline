"""
ray/pipeline.py

Ray pipeline: consumes docs from Kafka, scores them, writes to MinIO.

Flow:
  Kafka topic (raw.text.*) 
    → score_document() [Ray — parallel]
    → passed  → MinIO bucket: multilingo-scored  + Kafka: scored.text.*
    → rejected → MinIO bucket: multilingo-rejected + Kafka: rejected.docs

Interview talking points:
─────────────────────────────────────────────────────────────────
- Object store design: we write Parquet to MinIO partitioned by
  language/date so PySpark (Module 3) can read with partition pruning.
  e.g. s3://multilingo-scored/language=en/date=2024-01-15/part-0.parquet

- Ray init: ray.init() on a laptop starts a local cluster.
  Same code on a 10-node cluster: ray.init("ray://head-node:10001")
  Zero code changes for scale-out. That's the Ray pitch.

- Back-pressure: we process one message at a time here for clarity.
  Production: use ray.util.queue or a Ray streaming pipeline to
  maintain a pool of in-flight scoring futures for higher throughput.
─────────────────────────────────────────────────────────────────
"""

import io
import json
import logging
import os
import signal
import time
from dataclasses import asdict
from datetime import datetime, timezone

import ray

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("ray_pipeline")

# ── Config ────────────────────────────────────────────────────────────────────

KAFKA_BOOTSTRAP   = os.getenv("KAFKA_BOOTSTRAP",   "localhost:9092")
MINIO_ENDPOINT    = os.getenv("MINIO_ENDPOINT",     "http://localhost:9000")
MINIO_ACCESS_KEY  = os.getenv("MINIO_ACCESS_KEY",   "minioadmin")
MINIO_SECRET_KEY  = os.getenv("MINIO_SECRET_KEY",   "minioadmin")
SCORED_BUCKET     = "multilingo-scored"
REJECTED_BUCKET   = "multilingo-rejected"

CONSUME_TOPICS    = ["raw.text.en", "raw.text.hi", "raw.text.multilingual"]
GROUP_ID          = "multilingo-ray-scorer-v1"


# ── MinIO writer ──────────────────────────────────────────────────────────────

class MinIOWriter:
    """
    Writes scored/rejected docs to MinIO (local S3).
    Path pattern: s3://<bucket>/language=<lang>/date=<YYYY-MM-DD>/<doc_id>.json
    Parquet partitioning by language+date enables efficient PySpark reads later.
    """

    def __init__(self):
        import boto3
        from botocore.config import Config
        self.s3 = boto3.client(
            "s3",
            endpoint_url=MINIO_ENDPOINT,
            aws_access_key_id=MINIO_ACCESS_KEY,
            aws_secret_access_key=MINIO_SECRET_KEY,
            config=Config(signature_version="s3v4"),
            region_name="us-east-1",
        )
        logger.info("MinIOWriter connected to %s", MINIO_ENDPOINT)

    def write(self, bucket: str, key: str, data: dict):
        body = json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")
        self.s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")

    def _make_key(self, language: str, doc_id: str) -> str:
        date_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        return f"language={language}/date={date_str}/{doc_id}.json"

    def write_scored(self, doc: dict, result_dict: dict):
        lang = result_dict.get("detected_language", "unknown")
        key  = self._make_key(lang, result_dict["doc_id"])
        payload = {"document": doc, "quality": result_dict}
        self.write(SCORED_BUCKET, key, payload)
        return key

    def write_rejected(self, doc: dict, result_dict: dict):
        lang = result_dict.get("detected_language", "unknown")
        key  = self._make_key(lang, result_dict["doc_id"])
        payload = {"document": doc, "quality": result_dict, "rejected": True}
        self.write(REJECTED_BUCKET, key, payload)
        return key


# ── Pipeline stats ────────────────────────────────────────────────────────────

class PipelineStats:
    def __init__(self):
        self.total     = 0
        self.passed    = 0
        self.rejected  = 0
        self.errors    = 0
        self.total_ms  = 0.0
        self.start     = time.time()

    def record(self, passed: bool, ms: float):
        self.total += 1
        self.total_ms += ms
        if passed:
            self.passed += 1
        else:
            self.rejected += 1

    def report(self):
        elapsed   = time.time() - self.start
        rate      = self.total / elapsed if elapsed > 0 else 0
        avg_ms    = self.total_ms / max(self.total, 1)
        pass_rate = 100 * self.passed / max(self.total, 1)
        logger.info("── Ray pipeline stats ─────────────────────────")
        logger.info("  Total processed : %d  (%.1f docs/sec)", self.total, rate)
        logger.info("  Passed          : %d  (%.1f%%)", self.passed, pass_rate)
        logger.info("  Rejected        : %d", self.rejected)
        logger.info("  Errors          : %d", self.errors)
        logger.info("  Avg score time  : %.1f ms/doc", avg_ms)
        logger.info("───────────────────────────────────────────────")


# ── Main pipeline ─────────────────────────────────────────────────────────────

def run_pipeline(max_docs: int = 0):
    """
    Main pipeline loop.
    1. Init Ray (local cluster on laptop, real cluster in prod)
    2. Start LanguageDetector actor (model loaded once)
    3. For each Kafka message: score → write to MinIO → log
    """
    from confluent_kafka import Consumer, KafkaError, KafkaException
    from ray.quality_scorer import LanguageDetector, score_document

    # ── Init Ray ──────────────────────────────────────────────────────────────
    if not ray.is_initialized():
        ray.init(
            ignore_reinit_error=True,
            logging_level=logging.WARNING,
            # On a real cluster: ray.init("ray://head-node:10001")
        )
    logger.info("Ray initialized | CPUs=%s", ray.available_resources().get("CPU", "?"))

    # ── Start actor (model loaded ONCE here, reused for all docs) ─────────────
    lang_detector = LanguageDetector.remote()
    logger.info("LanguageDetector actor started")

    # ── MinIO writer ──────────────────────────────────────────────────────────
    try:
        writer = MinIOWriter()
        use_minio = True
    except Exception as e:
        logger.warning("MinIO not available (%s) — skipping storage writes", e)
        use_minio = False

    # ── Kafka consumer ────────────────────────────────────────────────────────
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "max.poll.interval.ms": 300000,
    })
    consumer.subscribe(CONSUME_TOPICS)
    logger.info("Subscribed to %s", CONSUME_TOPICS)

    stats    = PipelineStats()
    _running = True
    empty_polls = 0

    def shutdown(sig, frame):
        nonlocal _running
        logger.info("Shutdown signal — draining...")
        _running = False

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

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
                raise KafkaException(msg.error())

            # ── Deserialise ───────────────────────────────────────────────────
            try:
                doc = json.loads(msg.value().decode("utf-8"))
            except Exception as e:
                logger.error("Deserialise error: %s", e)
                stats.errors += 1
                continue

            # ── Score with Ray ────────────────────────────────────────────────
            try:
                result = score_document(doc, lang_detector)
            except Exception as e:
                logger.error("Scoring error | doc_id=%s | %s", doc.get("doc_id", "?"), e)
                stats.errors += 1
                consumer.commit(message=msg, asynchronous=False)
                continue

            result_dict = asdict(result)

            # ── Log result ────────────────────────────────────────────────────
            status = "PASS ✓" if result.passed else "FAIL ✗"
            logger.info(
                "%s | score=%.2f | lang=%-5s(%.2f) | entropy=%.2f | words=%-4d | %s",
                status,
                result.composite_score,
                result.detected_language,
                result.language_confidence,
                result.char_entropy,
                result.word_count,
                result.reject_reason or doc.get("url", "")[:50],
            )

            # ── Write to MinIO ────────────────────────────────────────────────
            if use_minio:
                try:
                    if result.passed:
                        key = writer.write_scored(doc, result_dict)
                        logger.debug("Wrote to scored bucket: %s", key)
                    else:
                        key = writer.write_rejected(doc, result_dict)
                        logger.debug("Wrote to rejected bucket: %s", key)
                except Exception as e:
                    logger.warning("MinIO write failed: %s", e)

            stats.record(result.passed, result.processing_ms)
            consumer.commit(message=msg, asynchronous=False)

            if max_docs and stats.total >= max_docs:
                logger.info("Reached max_docs=%d, stopping.", max_docs)
                break

    finally:
        stats.report()
        consumer.close()
        ray.shutdown()
        logger.info("Pipeline shut down cleanly.")


if __name__ == "__main__":
    run_pipeline()
