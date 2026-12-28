"""Locations inside the repository."""

from pathlib import Path

QUEUE_ROOT = Path(__file__).resolve().parents[3]
LIBS_DIR = QUEUE_ROOT / "libs"
RESULTS_DIR = QUEUE_ROOT.parent / "results"
