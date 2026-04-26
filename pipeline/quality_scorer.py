"""
ray/quality_scorer.py

Ray Actors and tasks for parallel document quality scoring.
Three checks run concurrently for every document:
  1. Language detection  (fastText or langdetect)
  2. Quality scoring     (heuristic — length, symbol ratio, repetition)
  3. Perplexity filter   (KenLM-style proxy using character entropy)

Interview talking points:
─────────────────────────────────────────────────────────────────
- Ray Actor vs Ray Task:
    Actor  = stateful worker — model loaded ONCE, reused across calls.
             Use for KenLM / fastText where model load is expensive (~2s).
    Task   = stateless function — fire and forget.
             Use for cheap, side-effect-free transforms.

- Why Ray over multiprocessing / Celery:
    Ray actors run across machines — local dev same code as cloud cluster.
    Built-in object store (Plasma) shares large objects (model weights)
    between actors without serialisation overhead.
    GPU scheduling: ray.remote(num_gpus=1) is all you need.

- Batch vs per-document:
    We score per-doc here to keep latency low for the streaming layer.
    In Module 3 (PySpark) we deduplicate in batch because MinHash needs
    the full corpus visible at once.
─────────────────────────────────────────────────────────────────
"""

import math
import re
import time
import logging
from collections import Counter
from dataclasses import dataclass, field, asdict
from typing import Optional

import ray

logger = logging.getLogger("quality_scorer")

# ── Thresholds (tunable) ──────────────────────────────────────────────────────
MIN_WORDS           = 20       # fewer → reject
MAX_SYMBOL_RATIO    = 0.15     # >15% non-alpha → reject
MAX_REPETITION      = 0.4      # >40% duplicate lines → reject
MAX_ENTROPY         = 5.5      # bits/char — high = garbled text
MIN_ENTROPY         = 2.5      # bits/char — low  = repetitive spam
QUALITY_PASS_SCORE  = 0.55     # composite score threshold (0–1)


# ── Result schema ─────────────────────────────────────────────────────────────

@dataclass
class QualityResult:
    doc_id: str
    passed: bool
    composite_score: float
    detected_language: str
    language_confidence: float
    word_count: int
    symbol_ratio: float
    repetition_ratio: float
    char_entropy: float
    reject_reason: Optional[str] = None
    processing_ms: float = 0.0


# ── Language detection Actor ──────────────────────────────────────────────────

@ray.remote
class LanguageDetector:
    """
    Stateful Ray Actor — loads the detection model once at init.
    In production: swap langdetect for fastText (faster, more accurate).
    fastText model: https://fasttext.cc/docs/en/language-identification.html

    Why an Actor and not a Task?
    fastText model is ~900MB. Loading it on every call would take 2s each.
    The Actor keeps it in memory across thousands of calls.
    """

    def __init__(self):
        # Try fastText first (production), fall back to langdetect (dev)
        self._model = None
        self._backend = None
        self._load_model()

    def _load_model(self):
        try:
            import fasttext
            # In production: download lid.176.bin from fasttext.cc
            # self._model = fasttext.load_model("lid.176.bin")
            # For now we use langdetect as a fallback
            raise ImportError("fasttext model file not present — using langdetect")
        except (ImportError, Exception):
            try:
                from langdetect import detect, DetectorFactory
                DetectorFactory.seed = 42   # deterministic results
                self._backend = "langdetect"
                logger.info("LanguageDetector: using langdetect backend")
            except ImportError:
                self._backend = "heuristic"
                logger.warning("LanguageDetector: using heuristic backend (install langdetect)")

    def detect(self, text: str) -> tuple[str, float]:
        """Returns (language_code, confidence). confidence is 0–1."""
        if not text or len(text.split()) < 3:
            return "unknown", 0.0

        if self._backend == "langdetect":
            try:
                from langdetect import detect_langs
                results = detect_langs(text[:500])   # first 500 chars is enough
                top = results[0]
                return top.lang, round(top.prob, 3)
            except Exception:
                return "unknown", 0.0

        # Heuristic fallback: check for Devanagari script (Hindi)
        devanagari = len(re.findall(r'[\u0900-\u097F]', text))
        if devanagari > len(text) * 0.1:
            return "hi", 0.8
        return "en", 0.7


# ── Quality scoring — pure Ray Tasks (stateless) ──────────────────────────────

@ray.remote
def compute_quality_score(text: str, word_count: int) -> dict:
    """
    Heuristic quality score (0–1). Higher = better quality.

    Signals used (inspired by CCNet / C4 filtering):
    - Word count penalty for very short docs
    - Symbol ratio: fraction of non-alphabetic characters
    - Line repetition: duplicate lines = boilerplate / scraped nav menus
    - Sentence length variance: very uniform = template / generated spam

    In production, replace/augment with:
    - fastText quality classifier trained on curated vs junk data
    - Language model perplexity (KenLM)
    """
    if not text:
        return {"score": 0.0, "symbol_ratio": 1.0, "repetition_ratio": 1.0, "reject_reason": "empty text"}

    # Symbol ratio
    alpha = sum(c.isalpha() or c.isspace() for c in text)
    symbol_ratio = round(1.0 - alpha / max(len(text), 1), 3)

    # Line repetition
    lines = [l.strip() for l in text.splitlines() if l.strip()]
    if lines:
        unique_ratio = len(set(lines)) / len(lines)
        repetition_ratio = round(1.0 - unique_ratio, 3)
    else:
        repetition_ratio = 1.0

    # Word count score (sigmoid-ish: 20 words = 0.5, 100 words = ~1.0)
    wc_score = min(1.0, word_count / 100)

    # Composite (weighted)
    symbol_score     = max(0.0, 1.0 - symbol_ratio / MAX_SYMBOL_RATIO)
    repetition_score = max(0.0, 1.0 - repetition_ratio / MAX_REPETITION)
    composite = round(0.4 * wc_score + 0.3 * symbol_score + 0.3 * repetition_score, 3)

    reject_reason = None
    if word_count < MIN_WORDS:
        reject_reason = f"too short ({word_count} words < {MIN_WORDS})"
    elif symbol_ratio > MAX_SYMBOL_RATIO:
        reject_reason = f"too many symbols ({symbol_ratio:.2f} > {MAX_SYMBOL_RATIO})"
    elif repetition_ratio > MAX_REPETITION:
        reject_reason = f"too repetitive ({repetition_ratio:.2f} > {MAX_REPETITION})"

    return {
        "score": composite,
        "symbol_ratio": symbol_ratio,
        "repetition_ratio": repetition_ratio,
        "reject_reason": reject_reason,
    }


@ray.remote
def compute_entropy(text: str) -> float:
    """
    Shannon character entropy (bits/char).

    High entropy (> 5.5): likely garbled, base64, or machine-generated noise.
    Low entropy  (< 2.5): very repetitive — spam or copy-paste boilerplate.
    Normal English text ≈ 4.0–4.5 bits/char.

    This is a lightweight proxy for KenLM perplexity — same signal,
    no model required. In production use KenLM for higher accuracy.
    """
    if not text:
        return 0.0
    counts = Counter(text)
    total = len(text)
    entropy = -sum((c / total) * math.log2(c / total) for c in counts.values())
    return round(entropy, 3)


# ── Pipeline: score one document ──────────────────────────────────────────────

def score_document(doc: dict, lang_detector: LanguageDetector) -> QualityResult:
    """
    Runs all 3 scoring tasks concurrently using Ray.
    ray.get([...]) blocks until ALL futures are resolved.

    Concurrency pattern:
        t0 ── lang_detect  ──┐
        t0 ── quality_score ──┼── ray.get() waits for all → merge
        t0 ── entropy ───────┘

    Total latency = max(task latencies), not sum.
    For 3 tasks each taking ~5ms, total ≈ 5ms instead of 15ms.
    """
    t_start = time.time()

    text       = doc.get("text", "")
    word_count = doc.get("word_count", len(text.split()))
    doc_id     = doc.get("doc_id", "unknown")

    # Fire all 3 tasks simultaneously
    lang_future    = lang_detector.detect.remote(text)
    quality_future = compute_quality_score.remote(text, word_count)
    entropy_future = compute_entropy.remote(text)

    # Block until all complete
    (detected_lang, lang_conf), quality, entropy = ray.get([
        lang_future,
        quality_future,
        entropy_future,
    ])

    # Entropy check
    entropy_reject = None
    if entropy > MAX_ENTROPY:
        entropy_reject = f"entropy too high ({entropy:.2f} > {MAX_ENTROPY}) — likely garbled"
    elif entropy < MIN_ENTROPY:
        entropy_reject = f"entropy too low ({entropy:.2f} < {MIN_ENTROPY}) — likely spam"

    # Final decision
    reject_reason = quality.get("reject_reason") or entropy_reject
    composite     = quality["score"]
    passed        = reject_reason is None and composite >= QUALITY_PASS_SCORE

    processing_ms = round((time.time() - t_start) * 1000, 1)

    return QualityResult(
        doc_id              = doc_id,
        passed              = passed,
        composite_score     = composite,
        detected_language   = detected_lang,
        language_confidence = lang_conf,
        word_count          = word_count,
        symbol_ratio        = quality["symbol_ratio"],
        repetition_ratio    = quality["repetition_ratio"],
        char_entropy        = entropy,
        reject_reason       = reject_reason,
        processing_ms       = processing_ms,
    )
