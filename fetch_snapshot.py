"""Save a Yahoo Finance download that Bronze can load when Databricks cannot reach Yahoo.

python fetch_snapshot.py [symbols=AAPL,MSFT,NVDA] [start=2023-01-01] [end=2026-12-31]
"""

import json
import sys
from datetime import date
from pathlib import Path

import yfinance

NOTEBOOKS = Path(__file__).resolve().parent / "src/pipelines/finance_bars"
sys.path.insert(0, str(NOTEBOOKS))
from fetch_yahoo import fetch_complete_pages  # noqa: E402

options = {"symbols": "AAPL,MSFT,NVDA", "start": "2023-01-01", "end": "2026-12-31",
           **dict(arg.split("=", 1) for arg in sys.argv[1:])}
symbols = sorted({s.strip().upper() for s in options["symbols"].split(",") if s.strip()})
pages = fetch_complete_pages(yfinance, symbols, date.fromisoformat(options["start"]),
                             date.fromisoformat(options["end"]))
target = NOTEBOOKS / "yahoo_snapshot.json"
target.write_text(json.dumps(pages, indent=1) + "\n", encoding="utf-8")
print(f"Wrote {target.name}: {symbols}, batch {pages[0]['batch_id']}")
