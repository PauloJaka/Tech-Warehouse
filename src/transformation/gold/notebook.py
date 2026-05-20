"""Notebook gold classification — re-exports classify_row for explicit imports."""
from src.transformation.gold.classifier import _classify_notebook as classify_notebook

__all__ = ["classify_notebook"]
