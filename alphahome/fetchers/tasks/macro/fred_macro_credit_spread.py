#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""穆迪 Baa 企业债收益率减有效联邦基金利率（FRED BAAFF，百分点）。

这一利差同时反映企业债定价和长短端利率变化。历史字段名供既有研究继续读取。
"""

from __future__ import annotations

from ...sources.fred.fred_task import FredTask
from ....common.task_system.task_decorator import task_register


@task_register()
class FredMacroCreditSpreadTask(FredTask):
    """获取 FRED BAAFF 日度观测。"""

    smart_lookback_days = 15
    domain = "macro"
    name = "fred_macro_credit_spread"
    table_name = "macro_credit_spread"
    description = "穆迪 Baa 企业债收益率减有效联邦基金利率（BAAFF，百分点）"

    primary_keys = ["date"]
    date_column = "date"
    default_start_date = "19860101"

    series_ids = ["BAAFF"]
    column_mapping = {"BAAFF": "credit_spread"}

    transformations = {"credit_spread": float}

    schema_def = {
        "date": {"type": "DATE", "constraints": "NOT NULL", "comment": "交易日"},
        "credit_spread": {"type": "NUMERIC(10,4)", "comment": description},
    }

    indexes = [
        {"name": "idx_macro_credit_spread_date", "columns": "date"},
    ]

    validations = [
        (lambda df: df["date"].notna(), "date 不能为空"),
        (lambda df: df["credit_spread"].dropna().between(-2, 15).all(), "credit_spread 应在合理区间 [-2, 15]"),
    ]
