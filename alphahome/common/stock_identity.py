"""Reviewed stock code changes missing from the vendor mapping."""

# These are identity repairs, not extra constituents.  They were independently
# checked in the original research and are absent from rawdata.stock_code_mapping.
MANUAL_ALIAS_ROWS = (
    ("000022.SZ", "001872.SZ", "2018-12-26"),
    ("000043.SZ", "001914.SZ", "2019-12-16"),
    ("300114.SZ", "302132.SZ", "2025-02-17"),
    ("430489.BJ", "920489.BJ", "2025-05-06"),
    ("830799.BJ", "920799.BJ", "2025-05-06"),
    ("831445.BJ", "920445.BJ", "2025-05-06"),
    ("833819.BJ", "920819.BJ", "2025-05-06"),
    ("834682.BJ", "920682.BJ", "2025-05-06"),
    ("839167.BJ", "920167.BJ", "2025-05-06"),
)
