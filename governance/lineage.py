"""
governance/lineage.py

OpenLineage client for MultiLingo pipeline instrumentation.

Every stage in the pipeline — Kafka ingest, Ray scoring,
PySpark ETL — calls this module to emit lineage events
to Marquez. The result is a visual graph showing exactly
where every document came from and where it went.

Interview talking points:
─────────────────────────────────────────────────────────────────
- What is data lineage?
    A complete audit trail of how data moved and transformed.
    "This Parquet row came from offset 14 of raw.text.en,
    was scored by Ray at 2024-01-15 10:23, had PII scrubbed
    by Spark job run_id=abc123, and written to final_dataset."

- Why OpenLineage?
    Open standard (CNCF project) — vendor neutral.
    Same events work with Marquez (open source), Atlan,
    DataHub, Google Dataplex, AWS Glue Data Catalog.
    Write once, works everywhere.

- OpenLineage event anatomy:
    RunEvent: something happened (START/COMPLETE/FAIL)
      → run: unique ID for this execution
      → job: what ran (e.g. "multilingo.kafka_ingest")
      → inputs: datasets consumed
      → outputs: datasets produced
      → facets: metadata (schema, stats, custom fields)

- Why does this matter in production?
    When data quality drops, you can trace it back.
    "The model degraded on Hindi — lineage shows the Hindi
    partition had 40% rejected docs on Jan 15 vs 5% normally.
    The PII scrubber regex was too aggressive — fixed."
─────────────────────────────────────────────────────────────────
"""

import json
import logging
import os
import uuid
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from typing import Optional
import urllib.request
import urllib.error

logger = logging.getLogger("lineage")

MARQUEZ_URL = os.getenv("MARQUEZ_URL", "http://localhost:5050")
NAMESPACE   = "multilingo"


# ── OpenLineage event builders ────────────────────────────────────────────────

def _now() -> str:
    return datetime.now(timezone.utc).isoformat()

def _dataset(name: str, namespace: str = NAMESPACE, facets: dict = None) -> dict:
    d = {"namespace": namespace, "name": name}
    if facets:
        d["facets"] = facets
    return d

def _schema_facet(fields: list[dict]) -> dict:
    """fields: [{"name": "text", "type": "STRING"}, ...]"""
    return {
        "schema": {
            "_producer": "multilingo-pipeline",
            "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/SchemaDatasetFacet.json",
            "fields": fields,
        }
    }

def _stats_facet(row_count: int, **kwargs) -> dict:
    return {
        "dataQualityMetrics": {
            "_producer": "multilingo-pipeline",
            "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/DataQualityMetricsInputDatasetFacet.json",
            "rowCount": row_count,
            **kwargs,
        }
    }

def _build_run_event(
    event_type: str,      # START | COMPLETE | FAIL
    job_name: str,
    run_id: str,
    inputs: list[dict],
    outputs: list[dict],
    run_facets: dict = None,
) -> dict:
    event = {
        "eventType": event_type,
        "eventTime": _now(),
        "producer": "multilingo-pipeline/1.0",
        "schemaURL": "https://openlineage.io/spec/1-0-5/OpenLineage.json",
        "run": {
            "runId": run_id,
            "facets": run_facets or {},
        },
        "job": {
            "namespace": NAMESPACE,
            "name": job_name,
            "facets": {
                "documentation": {
                    "_producer": "multilingo-pipeline",
                    "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/DocumentationJobFacet.json",
                    "description": f"MultiLingo pipeline job: {job_name}",
                }
            },
        },
        "inputs": inputs,
        "outputs": outputs,
    }
    return event


# ── Emit to Marquez ───────────────────────────────────────────────────────────

def emit_event(event: dict) -> bool:
    """
    POST an OpenLineage event to the Marquez API.
    Returns True on success, False on failure (non-blocking).
    """
    url = f"{MARQUEZ_URL}/api/v1/lineage"
    body = json.dumps(event).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            if resp.status == 201:
                logger.debug("Lineage event emitted | job=%s type=%s",
                             event["job"]["name"], event["eventType"])
                return True
            else:
                logger.warning("Marquez returned %d", resp.status)
                return False
    except urllib.error.URLError as e:
        logger.warning("Marquez not reachable (%s) — lineage event dropped", e)
        return False


# ── High-level helpers for each pipeline stage ────────────────────────────────

def emit_kafka_ingest(
    run_id: str,
    topic: str,
    docs_published: int,
    docs_dead_lettered: int,
    event_type: str = "COMPLETE",
):
    """
    Emit lineage for the Kafka ingest stage.
    Input:  crawl_dump.json  (raw crawl data)
    Output: Kafka topic       (e.g. raw.text.en)
    """
    inputs = [_dataset("crawl_dump.json", facets=_stats_facet(docs_published + docs_dead_lettered))]
    outputs = [
        _dataset(f"kafka://{topic}", facets=_stats_facet(docs_published)),
        _dataset("kafka://dead.letter", facets=_stats_facet(docs_dead_lettered)),
    ]
    run_facets = {
        "processing_engine": {
            "_producer": "multilingo-pipeline",
            "name": "confluent-kafka",
            "version": "2.3.0",
        }
    }
    event = _build_run_event(
        event_type=event_type,
        job_name="kafka_ingest",
        run_id=run_id,
        inputs=inputs,
        outputs=outputs,
        run_facets=run_facets,
    )
    return emit_event(event)


def emit_ray_scoring(
    run_id: str,
    input_topic: str,
    docs_consumed: int,
    docs_passed: int,
    docs_rejected: int,
    event_type: str = "COMPLETE",
):
    """
    Emit lineage for the Ray quality scoring stage.
    Input:  Kafka raw topic
    Output: MinIO scored bucket + rejected bucket
    """
    inputs = [_dataset(f"kafka://{input_topic}", facets=_stats_facet(docs_consumed))]
    outputs = [
        _dataset(
            "s3://multilingo-scored",
            facets={
                **_stats_facet(docs_passed),
                **_schema_facet([
                    {"name": "doc_id",              "type": "STRING"},
                    {"name": "text",                "type": "STRING"},
                    {"name": "language",            "type": "STRING"},
                    {"name": "composite_score",     "type": "DOUBLE"},
                    {"name": "char_entropy",        "type": "DOUBLE"},
                    {"name": "detected_language",   "type": "STRING"},
                ])
            }
        ),
        _dataset("s3://multilingo-rejected", facets=_stats_facet(docs_rejected)),
    ]
    run_facets = {
        "processing_engine": {
            "_producer": "multilingo-pipeline",
            "name": "ray",
            "version": "2.9.3",
        },
        "custom": {
            "_producer": "multilingo-pipeline",
            "pass_rate": round(docs_passed / max(docs_consumed, 1), 3),
            "rejected_rate": round(docs_rejected / max(docs_consumed, 1), 3),
        }
    }
    event = _build_run_event(
        event_type=event_type,
        job_name="ray_quality_scoring",
        run_id=run_id,
        inputs=inputs,
        outputs=outputs,
        run_facets=run_facets,
    )
    return emit_event(event)


def emit_spark_etl(
    run_id: str,
    input_docs: int,
    after_filter: int,
    after_dedup: int,
    pii_docs: int,
    final_docs: int,
    lang_distribution: dict,
    output_path: str,
    event_type: str = "COMPLETE",
):
    """
    Emit lineage for the PySpark batch ETL stage.
    Input:  MinIO scored bucket
    Output: Final Parquet dataset
    """
    inputs = [_dataset("s3://multilingo-scored", facets=_stats_facet(input_docs))]
    outputs = [
        _dataset(
            output_path,
            facets={
                **_stats_facet(final_docs),
                **_schema_facet([
                    {"name": "doc_id",              "type": "STRING"},
                    {"name": "text",                "type": "STRING"},
                    {"name": "language",            "type": "STRING"},
                    {"name": "source",              "type": "STRING"},
                    {"name": "word_count",          "type": "LONG"},
                    {"name": "pii_scrubbed_count",  "type": "INTEGER"},
                    {"name": "batch_date",          "type": "STRING"},
                    {"name": "dataset_version",     "type": "STRING"},
                ])
            }
        )
    ]
    run_facets = {
        "processing_engine": {
            "_producer": "multilingo-pipeline",
            "name": "pyspark",
            "version": "3.5.0",
        },
        "custom": {
            "_producer": "multilingo-pipeline",
            "input_docs": input_docs,
            "after_quality_filter": after_filter,
            "after_deduplication": after_dedup,
            "pii_docs_scrubbed": pii_docs,
            "final_docs": final_docs,
            "lang_distribution": lang_distribution,
        }
    }
    event = _build_run_event(
        event_type=event_type,
        job_name="spark_batch_etl",
        run_id=run_id,
        inputs=inputs,
        outputs=outputs,
        run_facets=run_facets,
    )
    return emit_event(event)


def new_run_id() -> str:
    """Generate a fresh run ID for a pipeline execution."""
    return str(uuid.uuid4())
