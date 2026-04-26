"""
spark/pii_scrubber.py

PII (Personally Identifiable Information) scrubbing using
PySpark UDFs with regex patterns.

Interview talking points:
─────────────────────────────────────────────────────────────────
- Why scrub PII from training data?
    1. Legal: GDPR Article 17 (right to erasure). If personal
       data is in training data, the model may reproduce it.
    2. Safety: Models trained on PII can leak names, emails,
       phone numbers when prompted — a serious risk.
    3. Quality: Personal contact info adds no training signal.

- What we scrub:
    - Email addresses  → [EMAIL]
    - Phone numbers    → [PHONE]
    - IP addresses     → [IP_ADDRESS]

- Why regex and not a full NER model here?
    NER (Named Entity Recognition) is more accurate but needs
    a 400MB model loaded per Spark executor. For structural
    PII (email, phone, IP) regex is 99%+ accurate and 1000×
    faster. In Module 4 (production) we'd add spaCy NER for
    person names which regex can't reliably detect.

- UDF vs native Spark functions:
    We use a Python UDF here for clarity. In production,
    prefer regexp_replace() (native Spark SQL) — it runs
    in the JVM, bypasses Python serialisation overhead,
    and is 5-10× faster for large datasets.
─────────────────────────────────────────────────────────────────
"""

import re
import logging
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

logger = logging.getLogger("pii_scrubber")

# ── PII patterns ──────────────────────────────────────────────────────────────

PII_PATTERNS = [
    # Email addresses — must come before URL pattern
    (r'\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b', "[EMAIL]"),

    # Phone numbers — various formats
    # +1-555-234-5678 / (555) 234-5678 / 555.234.5678 / 5552345678
    (r'(\+?1[\s\-.]?)?\(?\d{3}\)?[\s\-.]?\d{3}[\s\-.]?\d{4}\b', "[PHONE]"),

    # IP addresses (v4)
    (r'\b(?:\d{1,3}\.){3}\d{1,3}\b', "[IP_ADDRESS]"),
]

def _scrub_text(text: str) -> str:
    """Apply all PII patterns to a single text string."""
    if not text:
        return text
    for pattern, replacement in PII_PATTERNS:
        text = re.sub(pattern, replacement, text)
    return text

def _count_pii(text: str) -> int:
    """Count how many PII instances were found in a text."""
    if not text:
        return 0
    count = 0
    for pattern, _ in PII_PATTERNS:
        count += len(re.findall(pattern, text))
    return count


def scrub_pii(df: DataFrame, text_col: str = "text") -> tuple[DataFrame, dict]:
    """
    Scrub PII from the text column of a Spark DataFrame.

    Adds a column 'pii_found' with the count of PII instances
    so you can audit which docs had PII.

    Returns: (scrubbed_df, stats_dict)
    """
    # Register UDFs
    scrub_udf = F.udf(_scrub_text, StringType())
    count_udf = F.udf(_count_pii, "int")

    # Count PII before scrubbing (for stats)
    df = df.withColumn("pii_found", count_udf(F.col(text_col)))

    # Scrub
    df = df.withColumn(text_col, scrub_udf(F.col(text_col)))

    # Collect stats
    stats_row = df.agg(
        F.count("*").alias("total_docs"),
        F.sum(F.when(F.col("pii_found") > 0, 1).otherwise(0)).alias("docs_with_pii"),
        F.sum("pii_found").alias("total_pii_instances"),
    ).collect()[0]

    stats = {
    "total_docs": stats_row["total_docs"] or 0,
    "docs_with_pii": stats_row["docs_with_pii"] or 0,
    "total_pii_instances": stats_row["total_pii_instances"] or 0,
    }

    logger.info(
        "PII scrubbing complete | %d docs with PII | %d total instances replaced",
        stats["docs_with_pii"], stats["total_pii_instances"]
    )

    return df, stats
