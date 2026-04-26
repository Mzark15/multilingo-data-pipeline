"""
governance/emit_pipeline_lineage.py

Registers the full MultiLingo pipeline in Marquez and emits
a complete demo run so you can see the lineage graph immediately.

Run after `make up`:
  python3 governance/emit_pipeline_lineage.py

Then open http://localhost:3000 to see the lineage graph.

What you'll see in Marquez:
  crawl_dump.json
    → [kafka_ingest]
    → kafka://raw.text.en  +  kafka://dead.letter
    → [ray_quality_scoring]
    → s3://multilingo-scored  +  s3://multilingo-rejected
    → [spark_batch_etl]
    → final_dataset (Parquet)
"""

import logging
import sys
import os
import time
import urllib.request
import urllib.error

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from governance.lineage import (
    emit_kafka_ingest,
    emit_ray_scoring,
    emit_spark_etl,
    new_run_id,
    MARQUEZ_URL,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("emit_lineage")


def wait_for_marquez(timeout: int = 60):
    """Wait until Marquez API is ready."""
    url = f"{MARQUEZ_URL}/api/v1/namespaces"
    deadline = time.time() + timeout
    logger.info("Waiting for Marquez at %s ...", MARQUEZ_URL)
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=3) as r:
                if r.status == 200:
                    logger.info("Marquez is ready!")
                    return True
        except Exception:
            pass
        time.sleep(3)
    logger.error("Marquez did not become ready in %ds", timeout)
    return False


def emit_demo_run():
    """
    Emit a complete pipeline run to Marquez showing all stages.
    Uses realistic numbers from our actual pipeline runs.
    """
    run_id = new_run_id()
    logger.info("Emitting demo lineage run | run_id=%s", run_id[:8])

    # Stage 1: Kafka ingest
    ok = emit_kafka_ingest(
        run_id=run_id,
        topic="raw.text.en",
        docs_published=20,
        docs_dead_lettered=4,
    )
    logger.info("Stage 1 Kafka ingest    : %s", "✓ emitted" if ok else "✗ failed")

    # Stage 2: Ray scoring
    ok = emit_ray_scoring(
        run_id=run_id,
        input_topic="raw.text.en",
        docs_consumed=20,
        docs_passed=16,
        docs_rejected=4,
    )
    logger.info("Stage 2 Ray scoring     : %s", "✓ emitted" if ok else "✗ failed")

    # Stage 3: PySpark ETL
    ok = emit_spark_etl(
        run_id=run_id,
        input_docs=24,
        after_filter=20,
        after_dedup=20,
        pii_docs=2,
        final_docs=20,
        lang_distribution={"en": 14, "hi": 6},
        output_path="file:///Desktop/data/output/final_dataset",
    )
    logger.info("Stage 3 PySpark ETL     : %s", "✓ emitted" if ok else "✗ failed")

    logger.info("")
    logger.info("Open Marquez UI → http://localhost:3000")
    logger.info("  Namespace : multilingo")
    logger.info("  Jobs      : kafka_ingest · ray_quality_scoring · spark_batch_etl")
    logger.info("  Datasets  : crawl_dump.json → kafka topics → S3 → final_dataset")


def check_lineage():
    """Verify events were received by querying Marquez API."""
    import json
    url = f"{MARQUEZ_URL}/api/v1/namespaces/{__import__('governance.lineage', fromlist=['NAMESPACE']).NAMESPACE}/jobs"
    try:
        with urllib.request.urlopen(url, timeout=5) as r:
            data = json.loads(r.read())
            jobs = data.get("jobs", [])
            logger.info("Marquez registered %d jobs:", len(jobs))
            for job in jobs:
                logger.info("  %-35s  latest run: %s",
                    job["name"],
                    job.get("latestRun", {}).get("state", "unknown")
                )
    except Exception as e:
        logger.warning("Could not query Marquez jobs: %s", e)


if __name__ == "__main__":
    if not wait_for_marquez(timeout=30):
        logger.error("Start Marquez first: make up")
        sys.exit(1)

    emit_demo_run()
    time.sleep(2)   # give Marquez a moment to process
    check_lineage()
