#!/usr/bin/env python3
"""
Market data updater - runs inside GitHub Actions (or on your own machine).

Downloads four datasets and writes them to the OUT_DIR folder (default: out/):

    nse_companies.csv   NSE EQUITY_L.csv, cleaned (Symbol, Company Name, Series, ...)
    amfi_nav.txt        AMFI NAVAll.txt, unchanged
    sectors.json        Screener sector / industry per NSE symbol (incremental)
    v200.json           Screener "V200 companies" screen, all pages
    meta.json           When each dataset was last updated, row counts, errors

Rules it follows:
  * A dataset that fails keeps its PREVIOUS file (restored by the workflow before
    this script runs) and meta.json records the error + the last good time.
  * Sector scraping is incremental: only new symbols, previous errors and very old
    entries are fetched, within a time budget, so daily runs are short.
  * Exit code is 1 if any dataset failed, so the Actions run turns red.
"""
from __future__ import annotations

import csv
import io
import json
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote

import requests
from bs4 import BeautifulSoup, SoupStrainer
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# ----------------------------------------------------------------------------
# Settings (all can be overridden with environment variables)
# ----------------------------------------------------------------------------
OUT = Path(os.environ.get("OUT_DIR", "out"))

NSE_URL = "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv"
AMFI_URL = "https://www.amfiindia.com/spages/NAVAll.txt"
V200_URL = (
    "https://www.screener.in/screens/2864172/"
    "v200-companies-without-bank-and-nbfc/"
)
SCREENER_COMPANY_URL = "https://www.screener.in/company/{symbol}/{suffix}"

V200_MAX_PAGES = 30
V200_MIN_ROWS = 20

SCRAPE_BUDGET_MIN = float(os.environ.get("SCRAPE_BUDGET_MIN", "90"))
SCRAPE_DELAY_SEC = float(os.environ.get("SCRAPE_DELAY_SEC", "1.2"))
REFRESH_OK_DAYS = int(os.environ.get("REFRESH_OK_DAYS", "90"))       # re-check good entries
RETRY_ERROR_HOURS = int(os.environ.get("RETRY_ERROR_HOURS", "12"))   # retry failed fetches
RETRY_MISSING_DAYS = int(os.environ.get("RETRY_MISSING_DAYS", "30")) # not found / no sector
MAX_CONSECUTIVE_ERRORS = 10                                          # stop = probably blocked

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

# SECTOR_KEYS = ("broad_sector", "sector", "broad_industry", "industry")
SECTOR_KEYS = ("Broad Industry", "Industry")


# ----------------------------------------------------------------------------
# Small helpers
# ----------------------------------------------------------------------------
def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso(text: str) -> datetime:
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def log(message: str) -> None:
    print(f"[{iso(utcnow())}] {message}", flush=True)


def clean(text: str) -> str:
    return re.sub(r"\s+", " ", text or "").strip()


def load_json(path: Path, default):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return default


def save_json(path: Path, data) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    tmp.replace(path)


def make_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=4,
        backoff_factor=2,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
        respect_retry_after_header=True,
    )
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update({"User-Agent": UA, "Accept-Language": "en-US,en;q=0.9"})
    return session


# ----------------------------------------------------------------------------
# 1. NSE company list
# ----------------------------------------------------------------------------
NSE_COLUMNS = [
    ("Symbol", "SYMBOL"),
    ("Company Name", "NAME OF COMPANY"),
    ("Series", "SERIES"),
    ("Date of Listing", "DATE OF LISTING"),
    ("Paid Up Value", "PAID UP VALUE"),
    ("Market Lot", "MARKET LOT"),
    ("ISIN Number", "ISIN NUMBER"),
    ("Face Value", "FACE VALUE"),
]


def update_nse(session, info: dict, state: dict) -> None:
    response = session.get(
        NSE_URL,
        headers={"Accept": "text/csv,*/*", "Referer": "https://www.nseindia.com/"},
        timeout=(15, 90),
    )
    response.raise_for_status()

    text = response.content.decode("utf-8-sig", errors="replace")
    reader = csv.reader(io.StringIO(text))

    header = [h.strip().upper() for h in next(reader, [])]
    index = {name: i for i, name in enumerate(header)}

    if "SYMBOL" not in index or "NAME OF COMPANY" not in index:
        raise RuntimeError(f"Unexpected NSE CSV header: {header}")

    def cell(row, key):
        i = index.get(key)
        return row[i].strip() if i is not None and i < len(row) else ""

    seen = set()
    rows = []
    for row in reader:
        symbol = cell(row, "SYMBOL").upper()
        if not symbol or symbol in seen:
            continue
        seen.add(symbol)
        rows.append([symbol] + [cell(row, src) for _, src in NSE_COLUMNS[1:]])

    if len(rows) < 1000:
        raise RuntimeError(f"NSE file looks incomplete: only {len(rows)} symbols")

    with open(OUT / "nse_companies.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([name for name, _ in NSE_COLUMNS])
        writer.writerows(rows)

    state["symbols"] = [r[0] for r in rows]
    info["rows"] = len(rows)
    log(f"NSE: {len(rows)} symbols")


# ----------------------------------------------------------------------------
# 2. AMFI NAV file
# ----------------------------------------------------------------------------
AMFI_DATE = re.compile(r"^\d{2}-[A-Za-z]{3}-\d{4}$")


def update_amfi(session, info: dict) -> None:
    response = session.get(AMFI_URL, timeout=(15, 120))
    response.raise_for_status()

    text = response.content.decode("utf-8", errors="replace")

    if "Scheme Code" not in text[:1000]:
        raise RuntimeError("AMFI file does not start with the expected header")

    rows = 0
    dates = set()
    for line in text.splitlines():
        parts = line.split(";")
        if len(parts) <= 1:
            continue
        rows += 1
        if len(parts) >= 6 and AMFI_DATE.match(parts[5].strip()):
            dates.add(parts[5].strip())

    if rows < 5000:
        raise RuntimeError(f"AMFI file looks incomplete: only {rows} rows")

    nav_date = None
    if dates:
        nav_date = max(datetime.strptime(d, "%d-%b-%Y") for d in dates).strftime("%Y-%m-%d")

    (OUT / "amfi_nav.txt").write_bytes(response.content)

    info["rows"] = rows
    info["nav_date"] = nav_date
    log(f"AMFI: {rows} rows, NAV date {nav_date}")


# ----------------------------------------------------------------------------
# 3. Screener V200 screen
# ----------------------------------------------------------------------------
def update_v200(session, info: dict) -> None:
    header_row = None
    data_rows = []
    previous_first = None

    for page in range(1, V200_MAX_PAGES + 1):
        url = V200_URL if page == 1 else f"{V200_URL}?page={page}"

        response = session.get(url, timeout=(15, 60))
        response.raise_for_status()

        soup = BeautifulSoup(response.text, "html.parser")
        table = soup.select_one("table.data-table")

        if table is None:
            if page == 1:
                raise RuntimeError("No data table found on page 1 of the V200 screen")
            break

        page_rows = []
        for tr in table.find_all("tr"):
            cells = [clean(c.get_text(" ")) for c in tr.find_all(["td", "th"])]
            if not cells:
                continue
            if cells[0] == "S.No.":
                if header_row is None:
                    header_row = cells
                continue
            page_rows.append(cells)

        if not page_rows or page_rows[0] == previous_first:
            break

        previous_first = page_rows[0]
        data_rows.extend(page_rows)

        time.sleep(1.5)

    if header_row is None or len(data_rows) < V200_MIN_ROWS:
        raise RuntimeError(f"V200 screen looks incomplete: {len(data_rows)} rows")

    save_json(
        OUT / "v200.json",
        {"source": V200_URL, "rows": [header_row] + data_rows},
    )

    info["rows"] = len(data_rows)
    log(f"V200: {len(data_rows)} rows")


# ----------------------------------------------------------------------------
# 4. Screener sector / industry (incremental)
# ----------------------------------------------------------------------------


def scrape_company(session, symbol: str):
    """Returns (status, data). status: ok | not_found | no_sector | error"""

    last_status = "not_found"

    for suffix in ("consolidated/", ""):

        url = SCREENER_COMPANY_URL.format(
            symbol=quote(symbol, safe=""),
            suffix=suffix,
        )

        try:
            response = session.get(url, timeout=(15, 45))
        except requests.RequestException as exc:
            log(f"Screener request error for {symbol}: {exc}")
            return "error", None

        if response.status_code == 404:
            last_status = "not_found"
            continue

        if response.status_code != 200:
            log(
                f"Screener HTTP {response.status_code} "
                f"for {symbol}: {response.url}"
            )
            return "error", None

        # Parse the complete HTML.
        soup = BeautifulSoup(response.text, "html.parser")

        broad_industry = ""
        industry_name = ""

        # Inspect market breadcrumb links.
        for a in soup.find_all("a", href=True):

            href = a.get("href", "")
            title = clean(a.get("title", "")).lower()
            name = clean(a.get_text(" ", strip=True))

            if not href.startswith("/market/"):
                continue

            if title == "broad industry":
                broad_industry = name

            elif title == "industry":
                industry_name = name

        if broad_industry and industry_name:

            return "ok", {
                "Broad Industry": broad_industry,
                "Industry": industry_name,
            }

        # Useful diagnostic when expected breadcrumbs are missing.
        market_links = [
            {
                "title": clean(a.get("title", "")),
                "text": clean(a.get_text(" ", strip=True)),
                "href": a.get("href", "")
            }
            for a in soup.find_all("a", href=True)
            if a.get("href", "").startswith("/market/")
        ]

        log(
            f"Screener breadcrumbs missing for {symbol}. "
            f"URL: {response.url} | "
            f"Market links found: {len(market_links)} | "
            f"Links: {market_links[:6]}"
        )

        last_status = "no_sector"

    return last_status, None

# def build_queue(symbols, companies, now):
#     due = []

#     for symbol in symbols:
#         record = companies.get(symbol)

#         if record is None:
#             due.append((0, symbol))            # never fetched
#             continue

#         try:
#             age = now - parse_iso(record.get("checked_at", ""))
#         except ValueError:
#             due.append((1, symbol))
#             continue

#         status = record.get("status")

#         if status == "ok":
#             if age >= timedelta(days=REFRESH_OK_DAYS):
#                 due.append((3, symbol))        # periodic refresh
#         elif status == "error":
#             if age >= timedelta(hours=RETRY_ERROR_HOURS):
#                 due.append((1, symbol))        # retry failures
#         else:
#             if age >= timedelta(days=RETRY_MISSING_DAYS):
#                 due.append((2, symbol))        # not found / no sector, rarely retry

#     due.sort()
#     return [symbol for _, symbol in due]


def build_queue(symbols, companies, now):
    due = []

    for symbol in symbols:

        record = companies.get(symbol)

        if record is None:
            due.append((0, symbol))
            continue

        status = record.get("status")

        # Force refresh records from the old JSON format.
        if status == "ok":

            has_new_schema = (
                bool(record.get("Broad Industry")) and
                bool(record.get("Industry"))
            )

            if not has_new_schema:
                due.append((0, symbol))
                continue

        try:
            age = now - parse_iso(record.get("checked_at", ""))
        except (ValueError, TypeError):
            due.append((1, symbol))
            continue

        if status == "ok":

            if age >= timedelta(days=REFRESH_OK_DAYS):
                due.append((3, symbol))

        elif status == "error":

            if age >= timedelta(hours=RETRY_ERROR_HOURS):
                due.append((1, symbol))

        else:

            if age >= timedelta(days=RETRY_MISSING_DAYS):
                due.append((2, symbol))

    due.sort()

    return [symbol for _, symbol in due]


def read_symbols_from_csv(path: Path):
    with open(path, newline="", encoding="utf-8") as f:
        return [row["Symbol"] for row in csv.DictReader(f) if row.get("Symbol")]


def update_sectors(session, info: dict, state: dict) -> None:
    symbols = state.get("symbols")

    if not symbols:
        csv_path = OUT / "nse_companies.csv"
        if not csv_path.exists():
            raise RuntimeError("No NSE symbol list available to look up sectors for")
        symbols = read_symbols_from_csv(csv_path)

    path = OUT / "sectors.json"
    store = load_json(path, {})
    companies = store.setdefault("companies", {})

    now = utcnow()
    queue = build_queue(symbols, companies, now)
    log(f"Sectors: {len(queue)} symbols due (budget {SCRAPE_BUDGET_MIN:g} min)")

    deadline = time.monotonic() + SCRAPE_BUDGET_MIN * 60
    counts = {"ok": 0, "not_found": 0, "no_sector": 0, "error": 0}
    consecutive_errors = 0
    stopped = None
    attempted = 0

    for symbol in queue:
        if time.monotonic() > deadline:
            stopped = "time budget reached"
            break

        status, data = scrape_company(session, symbol)
        attempted += 1
        counts[status] += 1

        old = companies.get(symbol)
        stamp = iso(utcnow())

        if status == "ok":
            companies[symbol] = {**data, "status": "ok", "checked_at": stamp}
        elif old and old.get("status") == "ok":
            # Keep the good values we already have. Only push the next check out
            # when the company page is gone; transient errors are simply retried.
            if status != "error":
                old["checked_at"] = stamp
        else:
            companies[symbol] = {"status": status, "checked_at": stamp}

        if status == "error":
            consecutive_errors += 1
            if consecutive_errors >= MAX_CONSECUTIVE_ERRORS:
                stopped = "too many consecutive errors (Screener may be blocking this IP)"
                break
        else:
            consecutive_errors = 0

        if attempted % 100 == 0:
            log(f"Sectors: {attempted}/{len(queue)} done {counts}")
            store["updated_at"] = iso(utcnow())
            save_json(path, store)

        time.sleep(SCRAPE_DELAY_SEC)

    store["updated_at"] = iso(utcnow())
    save_json(path, store)

    ok_total = sum(1 for s in symbols if companies.get(s, {}).get("status") == "ok")
    info["rows"] = ok_total
    info["pending"] = len(symbols) - ok_total
    info["attempted_this_run"] = attempted
    info["results_this_run"] = counts
    info["note"] = stopped

    log(f"Sectors: attempted {attempted}, results {counts}, with data {ok_total}/{len(symbols)}")

    if stopped and stopped.startswith("too many"):
        raise RuntimeError(stopped)

    if stopped:
        log(f"Sectors: stopped early ({stopped}); the next run continues from here")


# ----------------------------------------------------------------------------
# Runner
# ----------------------------------------------------------------------------
def run_step(meta: dict, name: str, fn, failures: list) -> None:
    info: dict = {}
    entry = meta["datasets"].setdefault(name, {})
    started = utcnow()

    try:
        fn(info)
        entry.update(info)
        entry.update(
            status="ok",
            last_attempt=iso(started),
            last_success=iso(utcnow()),
            error=None,
        )
        log(f"{name}: OK")
    except Exception as exc:  # noqa: BLE001 - one dataset failing must not stop the others
        entry.update(info)
        entry.update(
            status="error",
            last_attempt=iso(started),
            error=f"{type(exc).__name__}: {exc}"[:300],
        )
        failures.append(name)
        log(f"{name}: FAILED - {entry['error']}")


def write_summary(meta: dict) -> None:
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not path:
        return

    lines = [
        "| Dataset | Status | Rows | Last success (UTC) | Error |",
        "|---|---|---|---|---|",
    ]
    for name, d in meta["datasets"].items():
        lines.append(
            f"| {name} | {d.get('status')} | {d.get('rows', '')} | "
            f"{d.get('last_success', 'never')} | {d.get('error') or ''} |"
        )

    with open(path, "a", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)

    meta = load_json(OUT / "meta.json", {})
    meta.setdefault("datasets", {})

    session = make_session()
    failures: list = []
    state: dict = {}

    run_step(meta, "nse_companies", lambda info: update_nse(session, info, state), failures)
    run_step(meta, "amfi", lambda info: update_amfi(session, info), failures)
    run_step(meta, "v200", lambda info: update_v200(session, info), failures)
    run_step(meta, "sectors", lambda info: update_sectors(session, info, state), failures)

    meta["generated_at"] = iso(utcnow())
    meta["failed_datasets"] = failures
    save_json(OUT / "meta.json", meta)
    write_summary(meta)

    if failures:
        log(f"Finished with failures: {', '.join(failures)}")
        return 1

    log("Finished OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
