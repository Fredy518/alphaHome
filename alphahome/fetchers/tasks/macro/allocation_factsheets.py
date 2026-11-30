"""Dated fund-portfolio characteristics as printed in the issuer's fact sheets."""
import asyncio
import os
import re
import subprocess

import pandas as pd
from alphahome.common.task_system.task_decorator import task_register
from .allocation_markets import CODE, DATE, OPTIONAL_NUMBER, KeyedSeriesTask
from .allocation_sources import download


@task_register()
class ISharesPortfolioFacts(KeyedSeriesTask):
    name = "ishares_global_portfolio_facts"
    table_name = "global_portfolio_facts"
    data_source = "ishares"
    default_start_date = "20000101"
    description = "iShares季度产品单张，持仓市盈率、市净率及债券有效久期，按披露截止日保存"
    products = {"ACWI":"msci-acwi","IVV":"core-s-p-500","EFA":"msci-eafe","EEM":"msci-emerging-markets",
                "AGG":"core-u-s-aggregate-bond","IAGG":"core-international-aggregate-bond",
                "HYG":"iboxx-high-yield-corporate-bond","TLT":"20-year-treasury-bond"}
    symbols = tuple(products)
    schema_def = {"series_id":CODE,"date":DATE,"pe":OPTIONAL_NUMBER,"pb":OPTIONAL_NUMBER,
                  "effective_duration_years":OPTIONAL_NUMBER}

    async def fetch_batch(self, params, stop_event=None):
        code = params["symbol"]
        slug = f"{code.lower()}-ishares-{self.products[code]}-etf-fund-fact-sheet-en-us.pdf"
        pdf = await download("https://www.ishares.com/us/literature/fact-sheet/"+slug)
        if not pdf.startswith(b"%PDF"):
            raise ValueError(f"Missing issuer PDF for {code}")
        output = await asyncio.to_thread(subprocess.run, ["pdftotext","-f","1","-l","1","-layout","-","-"],
                                         input=pdf, capture_output=True, check=True, timeout=20,
                                         creationflags=subprocess.CREATE_NO_WINDOW if os.name=="nt" else 0)
        text = output.stdout.decode("utf8")
        cutoff = re.search(r"Fact Sheet as of ([A-Z][a-z]+ \d{1,2}, \d{4})",text)
        if not cutoff or not re.search(rf"\b{code}\b",text[:400]):
            raise ValueError(f"Unidentified iShares fact sheet for {code}")
        date = pd.to_datetime(cutoff.group(1),format="%B %d, %Y")
        if not pd.Timestamp(params["start_date"]) <= date <= pd.Timestamp(params["end_date"]):
            return pd.DataFrame()
        result = dict(series_id=code,date=date.date(),pe=None,pb=None,effective_duration_years=None)
        fields = ({"pe":r"P/E Ratio\s*:\s*([\d,.]+)x","pb":r"P/B Ratio\s*:\s*([\d,.]+)x"}
                  if code in ("ACWI","IVV","EFA","EEM") else
                  {"effective_duration_years":r"Effective Duration\s*:\s*([\d,.]+)\s*yrs?"})
        for key, pattern in fields.items():
            m = re.search(pattern,text,re.IGNORECASE)
            if not m:
                raise ValueError(f"Missing {key} in iShares {code} fact sheet")
            result[key] = float(m.group(1).replace(",",""))
        return pd.DataFrame([result])
