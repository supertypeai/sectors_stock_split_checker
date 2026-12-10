import argparse
import json
import logging
import os
import re
import time
from datetime import date, datetime, timedelta
from fractions import Fraction

import holidays
import pandas as pd
import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from supabase import create_client
from urllib3.util.retry import Retry

load_dotenv()

LOGGER = logging.getLogger(__name__)

KSEI_API = "https://www.ksei.co.id/api"
KSEI_HEADERS = {"User-Agent": "Mozilla/5.0", "Accept": "application/json"}
KSEI_SESSION = requests.Session()
KSEI_SESSION.mount("https://", HTTPAdapter(max_retries=Retry(
    total=4, backoff_factor=5, status_forcelist=[429, 500, 502, 503, 504], allowed_methods=["GET"],
)))
SAHAMIDX_URL = "https://www.new.sahamidx.com/?/stock-split/page/1"
HORIZON_DAYS = 60
IDX_HOLIDAYS = holidays.financial_holidays("XIDX")
DB_COLUMNS = ("symbol", "date", "split_ratio", "cum_date", "recording_date", "ratio")

# KSEI files bonus shares under RIGHT DISTRIBUTION (next to rights issues) and splits / reverse splits under
# MANDATORY CONVERSION (next to bond amortisations and mergers); MIXED DIVIDEND is cash plus a stock dividend or bonus.
DIVIDEND_TYPES = {"STOCK DIVIDEND", "MIXED DIVIDEND"}
SPLIT_TEXT = re.compile(r"stock split|nilai nominal", re.IGNORECASE)
NUMBER = r"(\d[\d.,]*)\s*(?:\([^)]*\)\s*)?"
PER_OLD_SHARE = re.compile(
    rf"setiap {NUMBER}saham lama akan (?:memperoleh|mendapatkan) {NUMBER}saham (?:bonus|baru)", re.IGNORECASE
)
UNIT_RATIO = re.compile(r"unit saham\s*=?\s*(\d[\d.]*)\s*:\s*(\d[\d.]*)", re.IGNORECASE)
NOMINAL = re.compile(r"Nominal Lama Rp\s*([\d.,]+).*?Nominal baru Rp\s*([\d.,]+)", re.IGNORECASE)


def to_number(text):
    """Indonesian number: dots group thousands, a comma is the decimal mark."""
    return Fraction(text.rstrip(",.").replace(".", "").replace(",", "."))


def share_factor(row):
    """New shares per old share for one KSEI corporate action row, None if it does not change share counts."""
    text = re.sub(r"\s+", " ", re.sub(r"[\r\n]+", "", row["description"] or ""))
    kind = row["type_of_ca"]

    if kind == "MANDATORY CONVERSION":
        if not SPLIT_TEXT.search(text):
            return None
        unit, nominal = UNIT_RATIO.search(text), NOMINAL.search(text)
        from_unit = to_number(unit.group(2)) / to_number(unit.group(1)) if unit else None
        from_nominal = to_number(nominal.group(1)) / to_number(nominal.group(2)) if nominal else None
        if from_unit and from_nominal and from_unit != from_nominal:
            raise ValueError(f"unit ratio {from_unit} disagrees with nominal ratio {from_nominal}: {text}")
        factor = from_unit or from_nominal
    elif kind in DIVIDEND_TYPES or (kind == "RIGHT DISTRIBUTION" and "saham bonus" in text.lower()):
        match = PER_OLD_SHARE.search(text)
        factor = 1 + to_number(match.group(2)) / to_number(match.group(1)) if match else None
    else:
        return None

    if not factor:
        raise ValueError(f"no ratio found in {kind} row for {row['security_code']}: {text}")
    return factor


def previous_trading_day(day, count=1):
    for _ in range(count):
        day -= timedelta(days=1)
        while day.weekday() >= 5 or day in IDX_HOLIDAYS:
            day -= timedelta(days=1)
    return day


def build_records(ksei_rows):
    """One row per (symbol, ex-date). Different ratios on one day compound (KLAS 2024: bonus 5:3 then
    stock dividend 12:1); the same ratio filed under two types is one event (MEJA and MEGA 2026: IDX listed one issue).

    Ex-date is the trading day before the recording date. KSEI's own cum_date is always three trading days before
    the recording date, so a mismatch means the holiday calendar is stale and the ex-date cannot be trusted.
    Returns (records, errors): a row that cannot be read is reported, never guessed.
    """
    events, errors = {}, []
    for row in ksei_rows:
        try:
            factor = share_factor(row)
        except ValueError as e:
            errors.append(str(e))
            continue
        if factor is None:
            continue
        code, record_date = row["security_code"].strip(), date.fromisoformat(row["record_date"][:10])
        if row["cum_date"] and previous_trading_day(record_date, 3).isoformat() != row["cum_date"][:10]:
            errors.append(f"{code} {record_date}: KSEI cum date {row['cum_date'][:10]} does not fit the IDX holiday "
                          f"calendar, update the holidays package")
            continue
        events.setdefault((code, record_date), {}).setdefault(factor, set()).add(row["type_of_ca"])

    records = []
    for (code, record_date), parts in sorted(events.items()):
        factor = Fraction(1)
        for part, kinds in parts.items():
            factor *= part
            if len(kinds) > 1:
                LOGGER.warning(f"{code} {record_date}: {sorted(kinds)} share the ratio {part}, counted once")
        kinds = set().union(*parts.values())
        ex_date = previous_trading_day(record_date)
        records.append({
            "symbol": f"{code}.JK",
            "date": ex_date.isoformat(),
            "split_ratio": round(float(factor), 5),
            "cum_date": previous_trading_day(ex_date).isoformat(),
            "recording_date": record_date.isoformat(),
            "ratio": f"{factor.denominator}:{factor.numerator}",
            "is_split": kinds == {"MANDATORY CONVERSION"},
        })
    return records, errors


def parse_sahamidx(html):
    """Stock splits from the SahamIDX list; it often has them weeks before KSEI publishes the schedule."""
    records = []
    for row in BeautifulSoup(html, "lxml").find_all("tr"):
        cells = {cell.get("data-header"): cell.text.strip() for cell in row.find_all("td")}
        symbol = re.search(r"\(\s*([A-Z0-9-]+)\s*\)", cells.get("Nama", ""))
        ratio = re.fullmatch(r"(\d+)\s*:\s*(\d+)", cells.get("Ratio", ""))
        if not (symbol and ratio and cells.get("Ex Date")):
            continue
        dates = {
            column: datetime.strptime(cells[header], "%d-%b-%Y").date().isoformat()
            for column, header in (("date", "Ex Date"), ("cum_date", "Cum Date"), ("recording_date", "Recording Date"))
        }
        records.append({
            "symbol": f"{symbol.group(1)}.JK",
            **dates,
            "split_ratio": round(int(ratio.group(2)) / int(ratio.group(1)), 5),
            "ratio": cells["Ratio"],
            "is_split": True,
        })
    return records


def new_records(records, db_rows):
    """Records to insert, earlier sources first. A key already in the table is skipped. Anything that conflicts
    (another ratio for the same day, or another pending date for the same symbol) is an error for a human instead:
    nothing is ever deleted, so inserting a rescheduled event next to the old one would adjust prices twice.

    Returns (records, errors).
    """
    known = {(row["symbol"], str(row["date"])): round(float(row["split_ratio"]), 5) for row in db_rows}
    candidates, disputed, errors = {}, set(), []
    for record in records:
        key = (record["symbol"], record["date"])
        first = candidates.setdefault(key, record)
        if first["split_ratio"] != record["split_ratio"]:
            disputed.add(key)
            errors.append(f"{key[0]} {key[1]}: sources disagree on the ratio ({first['ratio']} vs {record['ratio']})")

    pending = {}
    for symbol, day in [*known, *candidates]:
        pending.setdefault(symbol, set()).add(day)

    fresh = []
    for (symbol, day), record in candidates.items():
        if (symbol, day) in known:
            if known[(symbol, day)] != record["split_ratio"]:
                errors.append(f"{symbol} {day}: table has {known[(symbol, day)]}, source says {record['split_ratio']}")
        elif len(pending[symbol]) > 1:
            errors.append(f"{symbol}: {day} not inserted, other dates pending {sorted(pending[symbol] - {day})}")
        elif (symbol, day) not in disputed:
            fresh.append(record)
    return fresh, errors


def ksei_get(path, params):
    response = KSEI_SESSION.get(f"{KSEI_API}/{path}", params=params, headers=KSEI_HEADERS, timeout=30)
    response.raise_for_status()
    return response.json()["data"]


def fetch_ksei_rows(today):
    """Every KSEI corporate action whose recording date falls in the next HORIZON_DAYS days."""
    last = today + timedelta(days=HORIZON_DAYS)
    months = {(today + timedelta(days=offset)).month for offset in range(HORIZON_DAYS + 1)}
    record_dates = sorted(
        entry["date"]
        for month in months
        for entry in ksei_get("corporate_action_calendars", {"locale": "id", "month": month})
        if today.isoformat() < entry["date"] <= last.isoformat() and int(entry["record_date_count"]) > 0
    )
    rows = []
    for record_date in record_dates:
        rows += ksei_get("corporate_actions", {"locale": "id", "filter[ca_date]": f"{record_date},record"})
        time.sleep(0.5)
    LOGGER.info(f"Read {len(rows)} KSEI corporate actions over {len(record_dates)} recording dates")
    return rows


class StockSplitChecker:
    def __init__(self, supabase_client):
        self.supabase_client = supabase_client
        self.today = pd.Timestamp.now("Asia/Bangkok").date()
        table = self.supabase_client.table("idx_stock_split")
        self.db_records_future = table.select("*").gt("date", self.today.isoformat()).execute().data
        self.retrieved_records = []
        self.errors = []

    def get_stock_split_records(self):
        try:
            records, self.errors = build_records(fetch_ksei_rows(self.today))
        except (requests.RequestException, ValueError, KeyError) as e:
            records, self.errors = [], [f"KSEI unavailable, SahamIDX only this run: {e}"]
        try:
            response = requests.get(SAHAMIDX_URL, timeout=30)
            response.raise_for_status()
            records += parse_sahamidx(response.text)
        except (requests.RequestException, ValueError) as e:
            self.errors.append(f"SahamIDX unavailable, KSEI only this run: {e}")

        records = [record for record in records if record["date"] > self.today.isoformat()]
        LOGGER.info(f"Extracted data: {json.dumps(records, indent=2, default=str)}")
        self.retrieved_records, conflicts = new_records(records, self.db_records_future)
        self.errors += conflicts
        for error in self.errors:
            LOGGER.error(error)

    def upsert_to_db(self):
        if not self.retrieved_records:
            LOGGER.warning("No records to upsert to database. All data is up to date")
            return

        rows = [{column: record[column] for column in DB_COLUMNS} for record in self.retrieved_records]
        self.supabase_client.table("idx_stock_split").upsert(rows).execute()
        LOGGER.info(f"Successfully upserted {len(rows)} data to database")

        # Insert news, only for splits: the endpoint writes stock split articles
        splits = [row for row, record in zip(rows, self.retrieved_records) if record["is_split"]]
        if not splits:
            return
        LOGGER.info("Sending data to external endpoint")
        api_key = os.getenv("API_KEY")
        headers = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}
        response = requests.post(
            "https://sectors-news-endpoint.fly.dev/stock-split",
            headers=headers,
            data=json.dumps(splits)
        )
        if response.status_code == 200:
            LOGGER.info("Successfully sent data to external endpoint")
        else:
            LOGGER.info(f"Failed to send data to external endpoint. Status code: {response.status_code}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true", help="print the rows that would be inserted, write nothing")
    args = parser.parse_args()

    handler = logging.StreamHandler() if args.dry_run else logging.FileHandler('scrapper.log')
    handler.setFormatter(logging.Formatter('%(asctime)s [%(levelname)s] - %(message)s', datefmt='%Y-%m-%d %H:%M:%S'))
    LOGGER.addHandler(handler)
    LOGGER.setLevel(logging.INFO)

    url, key = os.getenv("SUPABASE_URL"), os.getenv("SUPABASE_KEY")
    supabase_client = create_client(url, key)

    stock_split_checker = StockSplitChecker(supabase_client)
    stock_split_checker.get_stock_split_records()
    if args.dry_run:
        print(json.dumps(stock_split_checker.retrieved_records, indent=2, default=str))
    else:
        stock_split_checker.upsert_to_db()

    LOGGER.info("Finish update stock split data")
    if stock_split_checker.errors:
        raise SystemExit(f"{len(stock_split_checker.errors)} problems need a look, see the log")
