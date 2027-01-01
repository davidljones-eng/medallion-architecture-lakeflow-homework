"""Fetch daily Yahoo Finance snapshots for the Bronze notebook."""

import hashlib
import json
import logging
import math
import time
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

LOGGER = logging.getLogger(__name__)
MARKET_TZ = ZoneInfo("America/New_York")
FIELDS = ("Open", "High", "Low", "Close", "Volume")


def number_or_null(value):
    value = float(value)
    return value if math.isfinite(value) else None


def fetch_records(client, symbol, start, end):
    # Ticker.history keeps each symbol's own session dates and error boundary.
    frame = client.Ticker(symbol).history(
        start=start.isoformat(), end=end.isoformat(), interval="1d",
        auto_adjust=False, actions=False, timeout=30,
    )
    records = []
    for stamp, values in zip(frame.index, frame.reindex(columns=FIELDS).itertuples(index=False, name=None)):
        day = stamp.tz_convert(MARKET_TZ).date() if stamp.tzinfo else stamp.date()
        numbers = [number_or_null(value) for value in values]
        records.append(dict(zip(("date", *[name.lower() for name in FIELDS]),
                                (day.isoformat(), *numbers))))
    if not records:
        raise RuntimeError(f"Yahoo returned no daily bars for {symbol}. Check the dates or try again later.")
    return records


def batch_hash(pages, start, end):
    """Hash (symbol, records) pairs and the date range into the batch ID."""
    digest_input = ["yahoo", "1d", start.isoformat(), end.isoformat(), sorted(pages)]
    return hashlib.sha256(json.dumps(digest_input, sort_keys=True, allow_nan=False).encode()).hexdigest()


def fetch_pages(client, symbols, start, end):
    """Return one page per downloadable symbol; fail only if none can be downloaded."""
    client.config.debug.hide_exceptions = False
    pages, failures = [], []
    for symbol in symbols:
        try:
            pages.append((symbol, fetch_records(client, symbol, start, end)))
        except Exception as exc:
            reason = f"{type(exc).__name__}: {exc}"
            LOGGER.warning("Skipping %s: %s", symbol, reason)
            failures.append(f"{symbol} ({reason})")
    if not pages:
        raise RuntimeError(f"No ticker could be downloaded: {'; '.join(failures)}")

    # Identical snapshots get the same batch ID even when downloaded at different times.
    batch_id = batch_hash(pages, start, end)
    fetched_at = datetime.now(timezone.utc).isoformat()
    return [
        dict(batch_id=batch_id, source="yahoo", symbol=symbol, bar_interval="1d",
             requested_from=start.isoformat(), requested_to_exclusive=end.isoformat(),
             fetched_at=fetched_at, payload=json.dumps(records, allow_nan=False))
        for symbol, records in pages
    ]


def fetch_complete_pages(client, symbols, start, end, attempts=3, wait_seconds=5):
    """Return pages for every symbol, or raise so Bronze writes nothing.

    fetch_pages skips tickers it cannot download. Each retry refetches all symbols, because
    the batch ID is a hash of every page in the batch.
    """
    for attempt in range(1, attempts + 1):
        try:
            pages = fetch_pages(client, symbols, start, end)
            missing = sorted(set(symbols) - {page["symbol"] for page in pages})
            if not missing:
                return pages
            problem = f"No data for {', '.join(missing)}"
        except RuntimeError as exc:
            problem = str(exc)
        if attempt < attempts:
            LOGGER.warning("Attempt %d of %d was incomplete. %s", attempt, attempts, problem)
            time.sleep(wait_seconds * 2 ** (attempt - 1))
    raise RuntimeError(f"Incomplete download after {attempts} attempts. {problem}")


def load_snapshot(name, symbols, start, end):
    """Load pages saved by fetch_snapshot.py, for workspaces that cannot reach Yahoo.

    The file sits next to this module. It must match the requested tickers and dates, and its
    contents must still produce the batch ID recorded at download time.
    """
    if Path(name).name != name:
        raise ValueError("snapshot_file must be a file name in the notebook folder, not a path.")
    pages = json.loads((Path(__file__).resolve().parent / name).read_text(encoding="utf-8"))
    found = sorted((p["symbol"], p["requested_from"], p["requested_to_exclusive"]) for p in pages)
    if found != sorted((s, start.isoformat(), end.isoformat()) for s in symbols):
        raise ValueError(f"{name} does not match the requested symbols, start, and end. It holds {found}.")
    digest = batch_hash([(p["symbol"], json.loads(p["payload"])) for p in pages], start, end)
    if {p["batch_id"] for p in pages} != {digest}:
        raise ValueError(f"{name} was changed after it was downloaded: its batch ID does not match.")
    return pages
