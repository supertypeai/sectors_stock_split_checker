import json
from datetime import date
from fractions import Fraction
from pathlib import Path

import pytest

from stock_split_checker import (
    build_records,
    new_records,
    parse_sahamidx,
    previous_trading_day,
    share_factor,
)

FIXTURES = Path(__file__).parent / "fixtures"
ROWS = json.loads((FIXTURES / "ksei_rows.json").read_text(encoding="utf-8"))


def rows_for(code):
    return [row for row in ROWS if row["security_code"] == code]


def by_symbol(records):
    return {record["symbol"]: record for record in records}


@pytest.mark.parametrize("code, kind, factor", [
    ("RDTX", "MANDATORY CONVERSION", Fraction(20)),
    ("CYBR", "MANDATORY CONVERSION", Fraction(2)),
    ("NETV", "MANDATORY CONVERSION", Fraction(1, 2)),
    ("PPGL", "RIGHT DISTRIBUTION", Fraction(5, 3)),
    ("UFOE", "RIGHT DISTRIBUTION", Fraction(1267, 1000)),
    ("MEJA", "STOCK DIVIDEND", Fraction(7, 6)),
    ("MFIN", "RIGHT DISTRIBUTION", 1 + Fraction("867.840656") / 1000),
    ("KKGI", "MIXED DIVIDEND", Fraction(10053, 10000)),
])
def test_share_factor(code, kind, factor):
    row = next(row for row in rows_for(code) if row["type_of_ca"] == kind)
    assert share_factor(row) == factor


@pytest.mark.parametrize("code", ["MEGA", "MEJA", "ADRO", "GMFI", "TSLA03XXSCFS"])
def test_share_factor_ignores_cash_rights_tender_and_bond_rows(code):
    others = [
        row for row in rows_for(code)
        if row["type_of_ca"] in {"CASH DIVIDEND", "VOLUNTARY CONVERSION", "RIGHT DISTRIBUTION", "MANDATORY CONVERSION"}
        and "saham bonus" not in row["description"].lower()
    ]
    assert others
    assert all(share_factor(row) is None for row in others)


def test_split_with_conflicting_nominal_is_an_error():
    row = dict(rows_for("RDTX")[0], description=rows_for("RDTX")[0]["description"].replace("1:20", "1:10"))
    records, errors = build_records([row])
    assert records == [] and len(errors) == 1


def test_cum_date_off_the_holiday_calendar_is_an_error():
    row = dict(rows_for("RDTX")[0], cum_date="2026-11-19 00:00:00")
    records, errors = build_records([row])
    assert records == [] and "holiday" in errors[0]


def test_records_match_known_events():
    records, errors = build_records(ROWS)
    expected = {
        "KLAS.JK": ("2024-11-11", 1.73333, "15:26"),
        "CLEO.JK": ("2025-06-10", 2.0, "1:2"),
        "MMIX.JK": ("2025-10-24", 2.0, "1:2"),
        "RISE.JK": ("2026-01-20", 1.48, "25:37"),
        "WGSH.JK": ("2026-04-06", 2.0, "1:2"),
        "MEGA.JK": ("2026-04-10", 2.0, "1:2"),
        "MEJA.JK": ("2026-04-17", 1.16667, "6:7"),
        "PPGL.JK": ("2026-11-03", 1.66667, "3:5"),
        "RDTX.JK": ("2026-11-24", 20.0, "1:20"),
        "CYBR.JK": ("2026-05-13", 2.0, "1:2"),
        "NETV.JK": ("2024-10-22", 0.5, "2:1"),
        "KKGI.JK": ("2025-01-02", 1.0053, "10000:10053"),
    }
    records = by_symbol(records)
    assert errors == []
    assert {s: (r["date"], r["split_ratio"], r["ratio"]) for s, r in records.items() if s in expected} == expected
    assert records["CYBR.JK"]["cum_date"] == "2026-05-12"
    assert records["CYBR.JK"]["recording_date"] == "2026-05-18"
    assert records["RDTX.JK"]["is_split"] and not records["KLAS.JK"]["is_split"]


def test_previous_trading_day_skips_weekends_and_idx_holidays():
    assert previous_trading_day(date(2026, 5, 18)) == date(2026, 5, 13)
    assert previous_trading_day(date(2025, 1, 2)) == date(2024, 12, 30)
    assert previous_trading_day(date(2026, 11, 25), 3) == date(2026, 11, 20)


def test_parse_sahamidx():
    records = parse_sahamidx((FIXTURES / "sahamidx_split.html").read_text(encoding="utf-8"))
    assert records[0] == {
        "symbol": "ADES.JK", "date": "2027-01-15", "cum_date": "2027-01-14", "recording_date": "2027-01-18",
        "split_ratio": 10.0, "ratio": "1 : 10", "is_split": True,
    }
    assert [(r["symbol"], r["split_ratio"]) for r in records] == [("ADES.JK", 10.0), ("RDTX.JK", 20.0)]


def record(symbol, day, split_ratio, ratio="1:2"):
    return {"symbol": symbol, "date": day, "split_ratio": split_ratio, "ratio": ratio}


def test_new_records_skips_keys_already_in_the_table():
    db_rows = [{"symbol": "PRDA.JK", "date": "2026-12-18", "split_ratio": 5, "updated_on": "x", "applied_on": None}]
    fresh, errors = new_records([record("PRDA.JK", "2026-12-18", 5.0), record("MMIX.JK", "2027-01-05", 2.0)], db_rows)
    assert fresh == [record("MMIX.JK", "2027-01-05", 2.0)] and errors == []


def test_new_records_same_event_from_two_sources_is_inserted_once():
    fresh, errors = new_records([record("ADES.JK", "2027-01-15", 10.0, "1:10"),
                                 record("ADES.JK", "2027-01-15", 10.0, "1 : 10")], [])
    assert fresh == [record("ADES.JK", "2027-01-15", 10.0, "1:10")] and errors == []


def test_new_records_never_inserts_a_second_date_for_a_symbol():
    db_rows = [{"symbol": "ADES.JK", "date": "2027-01-15", "split_ratio": "10"}]
    fresh, errors = new_records([record("ADES.JK", "2027-01-18", 10.0)], db_rows)
    assert fresh == [] and "other dates pending ['2027-01-15']" in errors[0]


def test_new_records_reports_ratio_conflicts():
    db_rows = [{"symbol": "ADES.JK", "date": "2027-01-15", "split_ratio": "4"}]
    fresh, errors = new_records([record("ADES.JK", "2027-01-15", 10.0),
                                 record("WGSH.JK", "2027-02-01", 2.0), record("WGSH.JK", "2027-02-01", 3.0)], db_rows)
    assert fresh == [] and len(errors) == 2
