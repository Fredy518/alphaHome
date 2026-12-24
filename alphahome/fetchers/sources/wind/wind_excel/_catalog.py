"""Search the local probe index without launching Excel or contacting Wind."""

import json
from pathlib import Path

import pandas as pd


def search(query="", *, api=None, include_unverified=False):
    """Match all whitespace-separated terms against descriptions, codes and field IDs."""
    rows = json.loads(
        Path(__file__).with_name("catalog.json").read_text(encoding="utf-8")
    )
    terms = query.casefold().split()

    def matches(row):
        if not include_unverified and row["status"] != "样本可取":
            return False
        if api and row["api"].casefold() != api.casefold():
            return False
        haystack = " ".join(
            row[key]
            for key in (
                "category",
                "title",
                "api",
                "field",
                "code",
                "batch",
                "index_name",
            )
        ).casefold()
        return all(term in haystack for term in terms)

    return pd.DataFrame([row for row in rows if matches(row)], columns=list(rows[0]))
