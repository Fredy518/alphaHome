"""Package-local configuration; no dependency on the former research project."""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
CONFIG_ROOT = Path(__file__).resolve().parent / "config"


def load_json_config(relative_path: str) -> dict:
    return json.loads((CONFIG_ROOT / relative_path).read_text(encoding="utf-8"))
