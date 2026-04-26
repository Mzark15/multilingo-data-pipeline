"""
spark/batch_etl.py

Module 3 — PySpark Batch ETL pipeline.

Reads scored documents from MinIO (or local JSON),
runs deduplication + PII scrubbing + formatting,
writes final Parquet dataset ready for LLM training.

Run modes:
  python3 spark/batch_etl.py                  # reads from MinIO
  python3 spark/batch_etl.py --local          # reads from local JSON file
  python3 spark/batch_etl.py --local --dry-run # shows plan, doesn't write

Interview talking points:
─────────────────────────────────────────────────────────────────
- SparkSession local vs cluster:
    master("local[*]") = use all CPU cores on this machine.
    master("spark://head:7077") = real cluster, zero code change.

- Why Parquet output?
    Columnar format — PySpark and HuggingFace trainers read
    only the columns they need. A trainer reading just "text"
    skips all other columns entirely. 5-10× faster than JSON.
    Snappy compression built-in. Supports predicate pushdown.

- Partitioning strategy:
    partitionBy("language", "source") means PySpark reads
    only language=en/ when you filter by language == "en".
    For a 1TB dataset this avoids reading 900GB you don't need.

- Lazy evaluation:
    Every transformation (filter, select, join) builds a
    logical plan. Nothing runs until an action (write, count).
    Spark optimises the full plan before executing — reorders
    filters, pushes them down, eliminates unused columns.
─────────────────────────────────────────────────────────────────
"""

import argparse
import logging
import os
import sys
import time
from datetime import datetime, timezone

# Add parent directory to path for relative imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, BooleanType

from spark.minhash_dedup import deduplicate
from spark.pii_scrubber import scrub_pii

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("batch_etl")

# ── Config ────────────────────────────────────────────────────────────────────
MINIO_ENDPOINT   = os.getenv("MINIO_ENDPOINT",   "http://localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")

SCORED_BUCKET  = "multilingo-scored"
OUTPUT_BUCKET  = "multilingo-final"
LOCAL_INPUT    = os.path.expanduser("~/Desktop/data/sample/crawl_dump.json")
LOCAL_OUTPUT   = os.path.expanduser("~/Desktop/data/output/final_dataset")

# ── Spark session ─────────────────────────────────────────────────────────────

def build_spark(use_minio: bool = False) -> SparkSession:
    """
    Build SparkSession.

    local[*] = use all available CPU cores.
    On a real cluster: .master("spark://head-node:7077")
    On AWS EMR:        .master("yarn")
    Zero code changes needed — just change the master URL.
    """
    builder = (
        SparkSession.builder
        .appName("MultiLingo-BatchETL")
        .master("local[*]")
        # Memory settings for local mode
        .config("spark.driver.memory", "2g")
        .config("spark.executor.memory", "2g")
        # Reduce partition count for small local datasets
        .config("spark.sql.shuffle.partitions", "8")
        # Parquet settings
        .config("spark.sql.parquet.compression.codec", "snappy")
        # Log level — suppress noisy Spark output
        .config("spark.ui.showConsoleProgress", "false")
    )

    if use_minio:
        builder = (
            builder
            .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
            .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
            .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.367")
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ── Schema ────────────────────────────────────────────────────────────────────

RAW_SCHEMA = StructType([
    StructField("doc_id",           StringType(),  True),
    StructField("url",              StringType(),  True),
    StructField("language",         StringType(),  True),
    StructField("source",           StringType(),  True),
    StructField("text",             StringType(),  True),
    StructField("word_count",       IntegerType(), True),
    StructField("crawl_timestamp",  StringType(),  True),
])


# ── ETL steps ─────────────────────────────────────────────────────────────────

def step_load(spark: SparkSession, local: bool) -> "DataFrame":
    """Load scored documents."""
    if local:
        logger.info("Loading from local JSON: %s", LOCAL_INPUT)
        df = spark.read.option("multiLine", True).json(LOCAL_INPUT)
    else:
        path = f"s3a://{SCORED_BUCKET}/*/*/*.json"
        logger.info("Loading from MinIO: %s", path)
        df = spark.read.json(path)

    count = df.count()
    logger.info("Loaded %d documents", count)
    return df


def step_filter_quality(df: "DataFrame") -> tuple["DataFrame", dict]:
    """
    Apply quality filters — same thresholds as Ray scorer.
    This catches any docs that bypassed Ray or were loaded
    directly from raw storage.
    """
    before = df.count()

    df_clean = df.filter(
    (F.col("word_count").cast("int") >= 20) &
    (F.col("text").isNotNull()) &
    (F.length(F.col("text")) > 50) &
    (F.col("url").startswith("http"))
)

    after = df_clean.count()
    removed = before - after
    logger.info("Quality filter | %d → %d docs (removed %d)", before, after, removed)

    return df_clean, {"before": before, "after": after, "removed": removed}


def step_deduplicate(df: "DataFrame") -> tuple["DataFrame", dict]:
    """MinHash near-duplicate removal."""
    return deduplicate(df, similarity_threshold=0.8, num_hash_tables=5)


def step_scrub_pii(df: "DataFrame") -> tuple["DataFrame", dict]:
    """Replace PII with placeholders."""
    return scrub_pii(df, text_col="text")


def step_format(df: "DataFrame") -> "DataFrame":
    """
    Format for LLM training output.
    Final schema matches HuggingFace datasets expected format:
      - text: the cleaned document text
      - metadata columns for filtering/analysis
    """
    batch_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    df_final = df.select(
        F.col("doc_id"),
        F.col("text"),
        F.col("language"),
        F.col("source"),
        F.col("url"),
        F.col("word_count"),
        F.coalesce(F.col("pii_found"), F.lit(0)).alias("pii_scrubbed_count"),
        F.lit(batch_date).alias("batch_date"),
        F.lit("multilingo-v1").alias("dataset_version"),
    )

    return df_final


def step_write(df: "DataFrame", local: bool, dry_run: bool) -> dict:
    """
    Write final Parquet dataset.

    Partitioned by language + source for efficient downstream reads.
    A trainer reading only language=en skips all other partitions.
    """
    output_path = LOCAL_OUTPUT if local else f"s3a://{OUTPUT_BUCKET}/v1"

    if dry_run:
        logger.info("DRY RUN — would write to: %s", output_path)
        logger.info("Schema:")
        df.printSchema()
        logger.info("Sample (5 rows):")
        df.show(5, truncate=80)
        count = df.count()
        lang_dist = df.groupBy("language").count().collect()
        return {
            "output_path": output_path,
            "total_docs": count,
            "lang_distribution": {row["language"]: row["count"] for row in lang_dist},
            "dry_run": True,
        }

    os.makedirs(output_path, exist_ok=True)

    logger.info("Writing Parquet to: %s", output_path)
    (
        df.repartition(F.col("language"))   # one partition per language
          .write
          .mode("overwrite")
          .partitionBy("language", "source")
          .parquet(output_path)
    )

    # Collect final stats
    count = df.count()
    lang_dist = df.groupBy("language").count().collect()

    logger.info("Write complete | %d docs → %s", count, output_path)

    return {
        "output_path": output_path,
        "total_docs": count,
        "lang_distribution": {row["language"]: row["count"] for row in lang_dist},
    }


# ── Main ──────────────────────────────────────────────────────────────────────

def run_etl(local: bool = True, dry_run: bool = False):
    t_start = time.time()
    logger.info("═" * 55)
    logger.info("MultiLingo Batch ETL — Module 3")
    logger.info("Mode: %s | Dry run: %s", "local" if local else "MinIO", dry_run)
    logger.info("═" * 55)

    spark = build_spark(use_minio=not local)
    logger.info("Spark initialized | version=%s | cores=%s",
                spark.version, spark.sparkContext.defaultParallelism)

    all_stats = {}

    # Step 1: Load
    df = step_load(spark, local)

    # Step 2: Quality filter
    df, stats = step_filter_quality(df)
    all_stats["quality_filter"] = stats

    # Step 3: Deduplication
    df, stats = step_deduplicate(df)
    all_stats["deduplication"] = stats

    # Step 4: PII scrubbing
    df, stats = step_scrub_pii(df)
    all_stats["pii_scrubbing"] = stats

    # Step 5: Format
    df = step_format(df)

    # Step 6: Write
    stats = step_write(df, local, dry_run)
    all_stats["output"] = stats

    elapsed = round(time.time() - t_start, 1)

    # Final report
    logger.info("═" * 55)
    logger.info("ETL COMPLETE in %.1fs", elapsed)
    logger.info("Quality filter   : %d → %d (removed %d)",
        all_stats["quality_filter"]["before"],
        all_stats["quality_filter"]["after"],
        all_stats["quality_filter"]["removed"])
    logger.info("Deduplication    : %d → %d (removed %d, %.1f%%)",
        all_stats["deduplication"].get("input", 0),
        all_stats["deduplication"].get("output", 0),
        all_stats["deduplication"].get("docs_removed", 0),
        all_stats["deduplication"].get("reduction_pct", 0))
    logger.info("PII scrubbed     : %d docs | %d instances replaced",
        all_stats["pii_scrubbing"]["docs_with_pii"],
        all_stats["pii_scrubbing"]["total_pii_instances"])
    logger.info("Final output     : %d docs → %s",
        all_stats["output"]["total_docs"],
        all_stats["output"]["output_path"])
    logger.info("Lang distribution: %s", all_stats["output"].get("lang_distribution", {}))
    logger.info("═" * 55)

    spark.stop()
    return all_stats


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--local",   action="store_true", help="Read from local JSON (default: MinIO)")
    parser.add_argument("--dry-run", action="store_true", help="Show plan without writing output")
    args = parser.parse_args()

    run_etl(local=args.local, dry_run=args.dry_run)
