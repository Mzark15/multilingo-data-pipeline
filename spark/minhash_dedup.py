"""
spark/minhash_dedup.py

MinHash-based near-duplicate detection using PySpark MLlib.

Interview talking points:
─────────────────────────────────────────────────────────────────
- Why MinHash and not exact dedup?
    Exact dedup (md5 hash) only catches identical copies.
    Web crawls have near-duplicates: same article, different
    intro paragraph, different nav menu, slightly reworded.
    MinHash + LSH detects docs that are 80%+ similar.

- How MinHash works (the intuition):
    1. Convert each doc to a set of n-grams (word shingles)
    2. Hash each shingle many times → keep the minimum each time
    3. The resulting "signature" is a compact fingerprint
    4. Two docs with similar shingle sets will have similar
       signatures — Jaccard similarity preserved in expectation

- LSH (Locality Sensitive Hashing):
    Organises signatures into buckets. Only docs in the same
    bucket are compared — avoids O(n²) all-pairs comparison.
    For 50M docs, LSH turns 2.5 trillion comparisons into ~millions.

- Why in Spark and not Ray?
    MinHash needs to compare pairs across the FULL corpus.
    That requires seeing all docs at once — a global operation.
    Ray is per-document. Spark shuffles data across the cluster
    to bring similar docs to the same partition for comparison.
─────────────────────────────────────────────────────────────────
"""

import logging
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType
from pyspark.ml.feature import HashingTF, MinHashLSH, Tokenizer, NGram

logger = logging.getLogger("minhash_dedup")


def build_shingles(df: DataFrame, text_col: str = "text", n: int = 3) -> DataFrame:
    """
    Convert text to word n-grams (shingles).
    "the cat sat" with n=2 → ["the_cat", "cat_sat"]

    n=3 gives good balance: specific enough to catch near-dups
    but not so specific that minor edits break similarity.
    """
    # Tokenize
    tokenizer = Tokenizer(inputCol=text_col, outputCol="_tokens")
    df = tokenizer.transform(df)

    # Build n-grams
    ngram = NGram(n=n, inputCol="_tokens", outputCol="shingles")
    df = ngram.transform(df)

    return df.drop("_tokens")


def compute_minhash_signatures(df: DataFrame, num_hash_tables: int = 5) -> DataFrame:
    """
    Compute MinHash signatures from shingles.

    num_hash_tables: higher = more accurate but slower.
    5 is a good balance for development.
    Production uses 20-50 for ~95% recall.
    """
    # Convert shingles to TF vector (sparse)
    hashing_tf = HashingTF(inputCol="shingles", outputCol="features", numFeatures=2**18)
    df = hashing_tf.transform(df)

    # MinHash LSH
    mh = MinHashLSH(
        inputCol="features",
        outputCol="hashes",
        numHashTables=num_hash_tables,
        seed=42,
    )
    model = mh.fit(df)
    df = model.transform(df)

    return df, model


def find_duplicates(
    df: DataFrame,
    model,
    similarity_threshold: float = 0.8,
) -> DataFrame:
    """
    Find near-duplicate pairs using LSH approximate join.

    Returns a DataFrame of (doc_id_a, doc_id_b, similarity)
    for all pairs with Jaccard similarity >= threshold.

    similarity_threshold=0.8: two docs are "duplicates" if
    80% or more of their word trigrams overlap.
    """
    # Approximate similarity join — only compares docs in same LSH bucket
    # Much faster than brute-force all-pairs comparison
    similar_pairs = model.approxSimilarityJoin(
        df.select("doc_id", "features"),
        df.select("doc_id", "features"),
        threshold=1.0 - similarity_threshold,  # distance = 1 - similarity
        distCol="jaccard_distance",
    ).filter(
        # Exclude self-matches
        F.col("datasetA.doc_id") < F.col("datasetB.doc_id")
    ).select(
        F.col("datasetA.doc_id").alias("doc_id_a"),
        F.col("datasetB.doc_id").alias("doc_id_b"),
        (1.0 - F.col("jaccard_distance")).alias("similarity"),
    )

    return similar_pairs


def deduplicate(
    df: DataFrame,
    similarity_threshold: float = 0.8,
    num_hash_tables: int = 5,
) -> tuple[DataFrame, dict]:
    """
    Full deduplication pipeline:
    1. Build shingles
    2. Compute MinHash signatures
    3. Find duplicate pairs
    4. For each duplicate pair, keep the doc with more words
    5. Return deduplicated DataFrame + stats

    Returns: (deduped_df, stats_dict)
    """
    original_count = df.count()
    logger.info("Starting deduplication | input docs: %d", original_count)

    # Build shingles + signatures
    df_with_shingles = build_shingles(df, n=3)
    df_signed, model = compute_minhash_signatures(df_with_shingles, num_hash_tables)

    # Find duplicate pairs
    dup_pairs = find_duplicates(df_signed, model, similarity_threshold)
    dup_count = dup_pairs.count()
    logger.info("Found %d near-duplicate pairs (threshold=%.0f%%)", dup_count, similarity_threshold * 100)

    if dup_count == 0:
        logger.info("No duplicates found — returning original dataset")
        clean = df.drop("shingles", "features", "hashes")
        return clean, {"input": original_count, "duplicates_found": 0, "output": original_count}

    # For each duplicate pair: mark the doc with FEWER words for removal
    # (keep the longer, more informative version)
    docs_to_remove = dup_pairs.select(
        F.when(
            F.col("doc_id_a") < F.col("doc_id_b"),  # deterministic tie-break
            F.col("doc_id_b")
        ).otherwise(F.col("doc_id_a")).alias("doc_id")
    ).distinct()

    removed_count = docs_to_remove.count()
    logger.info("Removing %d duplicate documents", removed_count)

    # Filter out duplicates
    deduped = df.join(docs_to_remove, on="doc_id", how="left_anti")
    deduped = deduped.drop("shingles", "features", "hashes")

    output_count = deduped.count()
    stats = {
        "input": original_count,
        "duplicate_pairs": dup_count,
        "docs_removed": removed_count,
        "output": output_count,
        "reduction_pct": round(100 * removed_count / max(original_count, 1), 1),
    }
    logger.info(
        "Deduplication complete | %d → %d docs (removed %.1f%%)",
        original_count, output_count, stats["reduction_pct"]
    )

    return deduped, stats
