"""Generic NER runner with model registry support.

Replaces the 5 near-identical NER application functions from the legacy codebase
with a single class that accepts a category and dispatches to the correct
pre-trained SpaCy model.

Model registry (Q8 — models are retrained): NERModelMeta tracks version,
path, and description for each model so ner_model_version can be stored
in silver_product for lineage tracking.

Usage:
    runner = NERRunner("notebook")
    enriched_df = runner.run(bronze_df)
    # enriched_df gains columns: model_name, cpu, gpu, ram_gb, storage_gb,
    #   screen_size_inches, resolution, display_technology,
    #   nlp_confidence, ner_model_version
"""
from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from typing import Any

import pandas as pd

logger = logging.getLogger(__name__)


@dataclass
class NERModelMeta:
    """Registry entry for one NER model version."""
    version: str
    model_path: str
    category: str
    description: str


# ---------------------------------------------------------------------------
# Model registry — update version here when a model is retrained (Q8)
# ---------------------------------------------------------------------------
_BASE_PATH = "/opt/airflow/dags/utils/trained_models"

NER_REGISTRY: dict[str, NERModelMeta] = {
    "notebook": NERModelMeta(
        version="1.0.0",
        model_path=f"{_BASE_PATH}/modelo_ner_notebooks",
        category="notebook",
        description="SpaCy NER for notebook specs: MODEL, CPU, GPU, RAM, SSD",
    ),
    "smartphone": NERModelMeta(
        version="1.0.0",
        model_path=f"{_BASE_PATH}/modelo_ner_celulares",
        category="smartphone",
        description="SpaCy NER for smartphone specs: MODEL, RAM, STORAGE",
    ),
    "tv": NERModelMeta(
        version="1.0.0",
        model_path=f"{_BASE_PATH}/modelo_ner_tvs",
        category="tv",
        description="SpaCy NER for TV specs: MODEL, SIZE, RESOLUTION, TECHNOLOGY",
    ),
    "tablet": NERModelMeta(
        version="1.0.0",
        model_path=f"{_BASE_PATH}/modelo_ner_tablets",
        category="tablet",
        description="SpaCy NER for tablet specs: MODEL, RAM, STORAGE",
    ),
    "smartwatch": NERModelMeta(
        version="1.0.0",
        model_path=f"{_BASE_PATH}/modelo_ner_smartwatches",
        category="smartwatch",
        description="SpaCy NER for smartwatch specs: MODEL",
    ),
}

# ---------------------------------------------------------------------------
# Shared regex patterns for fallback extraction
# ---------------------------------------------------------------------------
_RAM_RE = re.compile(r"(\d+)\s*gb\s*(?:de\s*)?ram", re.IGNORECASE)
_STORAGE_RE = re.compile(r"(\d+)\s*(tb|gb)\s*(?:ssd|hd|emmc|ufs)?", re.IGNORECASE)
_SIZE_RE = re.compile(r'(\d{2}(?:[.,]\d)?)\s*"?(?:polegadas|pol\.?|inches?)?', re.IGNORECASE)
_RAM_GENERIC_RE = re.compile(r"(\d+)\s*GB", re.IGNORECASE)


def _parse_ram_gb(text: str | None) -> int | None:
    """Extract RAM in GB as integer from a raw entity string."""
    if not text:
        return None
    m = re.search(r"(\d+)", str(text))
    return int(m.group(1)) if m else None


def _parse_storage_gb(text: str | None) -> int | None:
    """Extract storage in GB as integer (1 TB → 1024)."""
    if not text:
        return None
    m = re.search(r"(\d+)\s*(tb|gb)", str(text), re.IGNORECASE)
    if not m:
        return None
    value = int(m.group(1))
    unit = m.group(2).lower()
    return value * 1024 if unit == "tb" else value


def _parse_screen_size(text: str | None) -> float | None:
    """Extract screen size in inches as float."""
    if not text:
        return None
    m = re.search(r"(\d{2}(?:[.,]\d)?)", str(text))
    if not m:
        return None
    try:
        return float(m.group(1).replace(",", "."))
    except ValueError:
        return None


class NERRunner:
    """Generic NER runner. One instance per category per task execution.

    The SpaCy model is loaded once in __init__ — never per row.
    """

    def __init__(self, category: str) -> None:
        """Load the NER model for *category*.

        Args:
            category: Lowercase category name matching a key in NER_REGISTRY.

        Raises:
            KeyError: If category is not in NER_REGISTRY.
        """
        import spacy

        if category not in NER_REGISTRY:
            raise KeyError(
                f"Category {category!r} not in NER_REGISTRY. "
                f"Valid: {list(NER_REGISTRY)}"
            )
        self._meta = NER_REGISTRY[category]
        self._nlp = spacy.load(self._meta.model_path)
        self._category = category
        logger.info(
            "NERRunner loaded: category=%s model_version=%s path=%s",
            category, self._meta.version, self._meta.model_path,
        )

    def run(self, df: pd.DataFrame) -> pd.DataFrame:
        """Apply NER to df['title_normalized'] and return enriched DataFrame.

        Output columns added (all optional, None when NER cannot extract):
            model_name, cpu, gpu, ram_gb, storage_gb,
            screen_size_inches, resolution, display_technology,
            nlp_confidence, ner_model_version

        Args:
            df: DataFrame with at minimum 'id' and 'title_normalized' columns.

        Returns:
            Input DataFrame with NLP columns added.
        """
        df = df.copy()

        # Initialise output columns
        for col in ["model_name", "cpu", "gpu", "resolution", "display_technology"]:
            df[col] = None
        for col in ["ram_gb", "storage_gb"]:
            df[col] = pd.NA
        df["screen_size_inches"] = pd.NA
        df["nlp_confidence"] = pd.NA
        df["ner_model_version"] = self._meta.version

        titles = df["title_normalized"].fillna("").tolist()
        docs = list(self._nlp.pipe(titles, batch_size=32))

        for idx, doc in enumerate(docs):
            entities: dict[str, Any] = {}
            confidence_scores: list[float] = []

            for ent in doc.ents:
                label = ent.label_.upper()
                text = ent.text.strip()
                if text:
                    entities[label] = text
                    # SpaCy doesn't expose per-entity confidence in the standard pipeline;
                    # use 1.0 as default — override when a scorer is available
                    confidence_scores.append(1.0)

            avg_confidence = (
                sum(confidence_scores) / len(confidence_scores)
                if confidence_scores else None
            )

            row_idx = df.index[idx]
            title = titles[idx]

            # --- Category-specific field mapping ---
            if self._category == "notebook":
                df.at[row_idx, "model_name"] = entities.get("MODEL")
                df.at[row_idx, "cpu"] = entities.get("CPU")
                df.at[row_idx, "gpu"] = entities.get("GPU")
                df.at[row_idx, "ram_gb"] = _parse_ram_gb(entities.get("RAM")) or _fallback_ram_gb(title)
                df.at[row_idx, "storage_gb"] = _parse_storage_gb(entities.get("SSD")) or _fallback_storage_gb(title)

            elif self._category in ("smartphone", "tablet"):
                df.at[row_idx, "model_name"] = entities.get("MODEL")
                df.at[row_idx, "ram_gb"] = _parse_ram_gb(entities.get("RAM")) or _fallback_ram_gb(title)
                df.at[row_idx, "storage_gb"] = _parse_storage_gb(entities.get("STORAGE")) or _fallback_storage_gb(title)

            elif self._category == "tv":
                df.at[row_idx, "model_name"] = entities.get("MODEL")
                df.at[row_idx, "screen_size_inches"] = _parse_screen_size(entities.get("SIZE")) or _fallback_screen_size(title)
                df.at[row_idx, "resolution"] = entities.get("RESOLUTION")
                df.at[row_idx, "display_technology"] = entities.get("TECHNOLOGY")

            elif self._category == "smartwatch":
                df.at[row_idx, "model_name"] = entities.get("MODEL")

            df.at[row_idx, "nlp_confidence"] = avg_confidence

        logger.info(
            "NERRunner complete: category=%s rows=%d",
            self._category, len(df),
        )
        return df


# ---------------------------------------------------------------------------
# Fallback extractors (regex-based, used when NER misses a field)
# ---------------------------------------------------------------------------

def _fallback_ram_gb(title: str) -> int | None:
    m = _RAM_RE.search(title) or _RAM_GENERIC_RE.search(title)
    if m:
        val = int(m.group(1))
        return val if val in (2, 4, 6, 8, 12, 16, 24, 32, 64) else None
    return None


def _fallback_storage_gb(title: str) -> int | None:
    m = _STORAGE_RE.search(title)
    if not m:
        return None
    value = int(m.group(1))
    unit = m.group(2).lower()
    result = value * 1024 if unit == "tb" else value
    return result if result >= 16 else None  # reject implausibly small storage


def _fallback_screen_size(title: str) -> float | None:
    m = _SIZE_RE.search(title)
    if not m:
        return None
    try:
        return float(m.group(1).replace(",", "."))
    except ValueError:
        return None
