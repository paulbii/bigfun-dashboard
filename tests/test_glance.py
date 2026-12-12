"""Tests for the sales-year glance transforms (top of the dashboard).

Run from the repo root:
    python -m pytest tests/
"""
import os
import sys
from datetime import date

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dashboard import (  # noqa: E402
    booked_as_of,
    booking_pace_series,
    couples_asking,
    peak_saturdays,
    sales_year,
    turnaways_as_of,
)


# -- sales_year ---------------------------------------------------------------

def test_sales_year_is_next_year_from_september():
    assert sales_year(date(2026, 8, 31)) == 2026
    assert sales_year(date(2026, 9, 1)) == 2027
    assert sales_year(date(2026, 12, 12)) == 2027
    assert sales_year(date(2027, 1, 2)) == 2027


# -- booked_as_of -------------------------------------------------------------

def _tab(rows, years):
    return pd.DataFrame(rows, columns=["Day"] + [str(y) for y in years])


YEAR_AHEAD = _tab([["Dec 11", "91", "79", "89"], ["Dec 12", "91", "79", ""]], [2025, 2026, 2027])
YEAR_COMPARISON = _tab([["Jan 5", "100", "95", "90"], ["Feb 29", "", "147", ""]], [2025, 2026, 2027])


def test_booked_before_the_year_reads_year_ahead():
    assert booked_as_of(2027, date(2026, 12, 11), YEAR_AHEAD, YEAR_COMPARISON) == 89
    assert booked_as_of(2026, date(2025, 12, 11), YEAR_AHEAD, YEAR_COMPARISON) == 79


def test_booked_during_the_year_reads_year_comparison():
    assert booked_as_of(2027, date(2027, 1, 5), YEAR_AHEAD, YEAR_COMPARISON) == 90


def test_booked_blank_cell_is_none():
    assert booked_as_of(2027, date(2026, 12, 12), YEAR_AHEAD, YEAR_COMPARISON) is None


def test_booked_out_of_range_is_none():
    assert booked_as_of(2027, date(2025, 6, 1), YEAR_AHEAD, YEAR_COMPARISON) is None
    assert booked_as_of(2030, date(2029, 12, 11), YEAR_AHEAD, YEAR_COMPARISON) is None


def test_booked_leap_day_falls_back_to_feb_28_row_when_missing():
    tab = _tab([["Feb 28", "140"]], [2028])
    assert booked_as_of(2028, date(2028, 2, 29), YEAR_AHEAD, tab) == 140


# -- booking_pace_series --------------------------------------------------------

def test_pace_series_joins_year_ahead_and_year_comparison_in_focus_frame():
    pts = booking_pace_series(2026, YEAR_AHEAD, YEAR_COMPARISON, focus_year=2027)
    # Year Ahead row Dec 11 (as of 2025) and Year Comparison Jan 5 (as of 2026),
    # both shifted one year forward into the 2027 frame; Feb 29 has no 2027 date.
    assert pts == [(date(2026, 12, 11), 79), (date(2026, 12, 12), 79), (date(2027, 1, 5), 95)]


# -- couples_asking -------------------------------------------------------------

def _inq(event_date, inquiry_date, resolution="Booked", event_type="", initial="Client direct"):
    return {
        "Event Date": event_date,
        "Inquiry Date": inquiry_date,
        "Resolution": resolution,
        "Event Type": event_type,
        "Initial Contact": initial,
        "Level of interaction": "Email exchange",
        "Venue (if known)": "Kohl Mansion",
    }


def test_couples_asking_counts_by_cutoff_and_splits_days():
    df = pd.DataFrame([
        _inq("5/15/27", "2026-08-01"),            # Sat, April-July
        _inq("10/1/27", "2026-08-02"),            # Fri
        _inq("10/3/27", "2026-08-03"),            # Sun
        _inq("10/5/27", "2026-08-04"),            # Tue
        _inq("5/22/27", "2026-10-01"),            # after the cutoff
        _inq("6/5/26", "2025-08-01"),             # other event year
    ])
    out = couples_asking(df, 2027, pd.Timestamp("2026-09-13"))
    assert out == {"total": 4, "saturday": 1, "fri_sun": 2, "other_days": 1, "april_july": 1}


def test_couples_asking_skips_handoffs_non_weddings_and_undated():
    df = pd.DataFrame([
        _inq("5/15/27", "2026-08-01"),
        _inq("5/15/27", "2026-08-01", initial="Venue - handoff"),
        _inq("5/15/27", "2026-08-01", event_type="Corporate"),
        _inq("5/15/27", ""),
        _inq("5/15/27", "2026-08-01", event_type="Wedding"),
    ])
    assert couples_asking(df, 2027, pd.Timestamp("2026-09-13"))["total"] == 2


# -- turnaways_as_of ------------------------------------------------------------

def test_turnaways_count_full_and_we_turn_down_by_cutoff():
    df = pd.DataFrame([
        _inq("5/15/27", "2026-08-01", resolution="Full"),
        _inq("5/16/27", "2026-08-01", resolution="We turn down"),
        _inq("5/17/27", "2026-08-01", resolution="Booked"),
        _inq("5/18/27", "2026-12-01", resolution="Full"),   # after the cutoff
    ])
    assert turnaways_as_of(df, 2027, pd.Timestamp("2026-11-01")) == 2


# -- peak_saturdays -------------------------------------------------------------

MATRIX = [
    ["DATE", "NO SPOTS", "1 SPOT", "Henry"],
    ["Sat 4/17", "", "(1 SPOT)", "BOOKED"],
    ["Sat 5/1", "((NO SPOTS))", "", "BOOKED"],
    ["Sun 5/2", "NO SPOTS", "", "BOOKED"],     # not a Saturday
    ["Sat 3/27", "NO SPOTS", "", "BOOKED"],    # before April
    ["Sat 6/5", "", "", "BOOKED"],
]


def test_peak_saturdays_counts_april_to_october_only():
    out = peak_saturdays(MATRIX, 2027)
    # 2027 has 31 Saturdays from April 3 to October 30
    assert out == {"total": 31, "full": 1, "one_spot": 1}


def test_peak_saturdays_empty_matrix():
    assert peak_saturdays([], 2027) == {"total": 31, "full": 0, "one_spot": 0}
