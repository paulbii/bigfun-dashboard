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
    booking_rate_as_of,
    venue_demand,
    venue_key,
    booking_pace_series,
    couples_asking,
    fill_blank_decision_dates,
    mail_couples_asking,
    mail_inquiries_frame,
    mail_is_fresh,
    peak_saturdays,
    sales_year,
    turnaway_breakdown,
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


# -- peak_saturdays: the checker's count, never the Matrix's NO SPOTS / 1 SPOT columns ----

SATURDAYS = pd.DataFrame([
    {"event_date": "2027-03-27", "peak": "no", "spots": "0", "aag_reserved": "no", "spots_without_hold": "0"},
    {"event_date": "2027-04-17", "peak": "yes", "spots": "0", "aag_reserved": "no", "spots_without_hold": "0"},
    {"event_date": "2027-05-01", "peak": "yes", "spots": "0", "aag_reserved": "yes", "spots_without_hold": "1"},
    {"event_date": "2027-05-08", "peak": "yes", "spots": "0", "aag_reserved": "yes", "spots_without_hold": "0"},
    {"event_date": "2027-05-15", "peak": "yes", "spots": "1", "aag_reserved": "yes", "spots_without_hold": "2"},
    {"event_date": "2027-05-22", "peak": "yes", "spots": "1", "aag_reserved": "no", "spots_without_hold": "1"},
    {"event_date": "2027-06-05", "peak": "yes", "spots": "2", "aag_reserved": "no", "spots_without_hold": "2"},
])


def test_peak_saturdays_counts_the_checkers_full_and_one_spot_dates():
    # 2027 has 31 Saturdays from April 3 to October 30
    assert peak_saturdays(SATURDAYS, 2027) == {"total": 31, "full": 3, "one_spot": 2,
                                               "full_for_aag": 1, "one_spot_for_aag": 1}


def test_peak_saturdays_before_the_hold_column_existed():
    old = SATURDAYS.drop(columns=["aag_reserved", "spots_without_hold"])
    assert peak_saturdays(old, 2027) == {"total": 31, "full": 3, "one_spot": 2, "full_for_aag": 0, "one_spot_for_aag": 0}


def test_peak_saturdays_without_the_checker_tab_is_none():
    assert peak_saturdays(pd.DataFrame(), 2027) is None
    assert peak_saturdays(None, 2027) is None


# -- couples asking, from the mail tab -----------------------------------------

MAIL_VALUES = [
    ["event_date", "asked_date", "kind", "status", "venue", "date_source", "key", "", "Last run", "2026-12-12 05:30:04"],
    ["2027-05-01", "2026-12-02", "wedding", "decided", "Kohl", "text", "a"],       # Saturday, April-July
    ["2027-06-18", "2026-11-01", "wedding", "open", "Nestldown", "subject/folder", "b"],  # Friday
    ["2027-03-10", "2026-12-12", "wedding", "decided", "", "text", "c"],           # Wednesday, asked today
    ["2027-08-07", "2026-12-13", "wedding", "decided", "", "text", "d"],           # asked after the cutoff
    ["2027-07-10", "2026-10-01", "other", "decided", "", "text", "e"],             # a party
    ["2026-05-02", "2025-12-01", "wedding", "decided", "", "text", "f"],           # last year's
    ["2027-09-14", "2026-11-15", "unknown", "decided", "", "text", "g"],           # Tuesday, kind unknown: a wedding
]


def test_mail_frame_reads_rows_and_last_run():
    df, last_run = mail_inquiries_frame(MAIL_VALUES)
    assert len(df) == 7
    assert last_run == pd.Timestamp("2026-12-12 05:30:04")
    assert list(df.columns[:4]) == ["event_date", "asked_date", "kind", "status"]


def test_mail_frame_empty_or_headerless():
    assert mail_inquiries_frame([])[0].empty
    assert mail_inquiries_frame([])[1] is None


def test_mail_couples_asking_counts_weddings_by_cutoff_and_splits_days():
    df, _ = mail_inquiries_frame(MAIL_VALUES)
    got = mail_couples_asking(df, 2027, pd.Timestamp("2026-12-12"))
    assert got == {"total": 4, "saturday": 1, "fri_sun": 1, "other_days": 2, "april_july": 2, "open": 1}
    assert mail_couples_asking(df, 2026, pd.Timestamp("2025-12-12"))["total"] == 1


def test_mail_couples_asking_empty_frame():
    assert mail_couples_asking(pd.DataFrame(), 2027, pd.Timestamp("2026-12-12"))["total"] == 0


def test_mail_is_fresh_within_three_days():
    assert mail_is_fresh(pd.Timestamp("2026-12-09 05:30"), date(2026, 12, 12))
    assert not mail_is_fresh(pd.Timestamp("2026-12-08 05:30"), date(2026, 12, 12))
    assert not mail_is_fresh(None, date(2026, 12, 12))


# -- turn-away breakdown --------------------------------------------------------

def test_turnaway_breakdown_splits_true_capacity_from_our_limits():
    df = pd.DataFrame({
        "Event Date": ["5/1/2027"] * 6 + ["5/8/2027"],
        "Inquiry Date": ["9/1/2026"] * 6 + ["12/20/2026"],
        "Resolution": ["Full", "Full", "Full", "Full", "We turn down", "Booked", "Full"],
        "Capacity Status (if Full)": ["True Capacity", "Artificial Cap (capacity unknown)",
                                      "Artificial Cap (holding for AAG)", "Artificial Cap (capacity known)",
                                      "", "", "True Capacity"],
        "Event Type": [""] * 7,
        "Venue (if known)": ["Kohl"] * 7,
    })
    got = turnaway_breakdown(df, 2027, pd.Timestamp("2026-12-12"))
    assert got == {"true": 1, "unknown": 1, "aag": 1, "known": 1, "unmarked": 1}


def test_turnaway_breakdown_without_the_column():
    df = pd.DataFrame({"Event Date": ["5/1/2027"], "Inquiry Date": ["9/1/2026"], "Resolution": ["Full"],
                       "Event Type": [""], "Venue (if known)": ["Kohl"]})
    assert turnaway_breakdown(df, 2027, pd.Timestamp("2026-12-12"))["unmarked"] == 1


# -- booking rate so far ---------------------------------------------------------

def test_booking_rate_counts_decided_couples_by_cutoff_leaving_out_turnaways_and_cancels():
    df = pd.DataFrame({
        "Event Date": ["5/1/2027"] * 7,
        "Inquiry Date": ["9/1/2026"] * 7,
        "Decision Date": ["10/1/2026", "10/2/2026", "10/3/2026", "10/4/2026", "10/5/2026", "12/20/2026", ""],
        "Resolution": ["Booked", "Booked", "Didn't Book", "Full", "Canceled", "Booked", "Booked"],
        "Event Type": [""] * 7,
        "Venue (if known)": ["Kohl"] * 7,
    })
    got = booking_rate_as_of(df, 2027, pd.Timestamp("2026-12-12"))
    assert got == {"booked": 2, "decided": 3, "rate": 2 / 3, "undated": 1}


def test_booking_rate_places_a_blank_decision_date_by_when_the_row_was_logged():
    df = pd.DataFrame({
        "Timestamp": ["10/1/2026 9:00:00", "11/8/2026 19:21:14", "12/20/2026 8:00:00"],
        "Event Date": ["5/1/2027"] * 3,
        "Inquiry Date": ["9/1/2026"] * 3,
        "Decision Date": ["10/1/2026", "", ""],
        "Resolution": ["Booked", "Cold", "Cold"],
        "Event Type": [""] * 3,
        "Venue (if known)": ["Kohl"] * 3,
    })
    got = booking_rate_as_of(df, 2027, pd.Timestamp("2026-12-12"))
    assert got == {"booked": 1, "decided": 2, "rate": 0.5, "undated": 0}


def test_booking_rate_none_when_nobody_decided():
    df = pd.DataFrame({"Event Date": ["5/1/2027"], "Inquiry Date": ["9/1/2026"], "Decision Date": [""],
                       "Resolution": ["Booked"], "Event Type": [""], "Venue (if known)": ["Kohl"]})
    assert booking_rate_as_of(df, 2027, pd.Timestamp("2026-12-12"))["rate"] is None


# -- where couples are asking ----------------------------------------------------

def test_venue_key_merges_spellings():
    assert venue_key("Kohl") == venue_key("Kohl Mansion")
    assert venue_key("Hakone") == venue_key("Hakone Gardens")
    assert venue_key("or 05-24-27 Nestldown") == venue_key("Nestldown")
    assert venue_key("The Oceano Hotel") == venue_key("Oceano")
    assert venue_key("Thomas Fogarty Winery") == venue_key("Fogarty")
    assert venue_key("Clos LaChance") == venue_key("CordeValle Winery")
    assert venue_key("Villa Montalvo") == venue_key("Montalvo")
    assert venue_key("") == ""


def _venue_mail():
    values = [
        ["event_date", "asked_date", "kind", "status", "venue", "date_source", "key", "", "Last run", "2026-12-12 05:30"],
        ["2027-05-01", "2026-11-01", "wedding", "decided", "Kohl", "subject/folder", "a"],       # peak Saturday
        ["2027-05-09", "2026-11-02", "wedding", "open", "Kohl Mansion", "subject/folder", "b"],  # Sunday
        ["2027-05-15", "2026-11-03", "wedding", "decided", "Nestldown", "subject/folder", "c"],  # peak Saturday
        ["2027-05-22", "2026-12-20", "wedding", "decided", "Nestldown", "subject/folder", "d"],  # after the cutoff
        ["2027-05-29", "2026-11-04", "wedding", "decided", "", "text", "e"],
        ["2027-06-05", "2026-11-05", "other", "decided", "Kohl", "text", "f"],
        ["2026-05-02", "2025-11-01", "wedding", "decided", "Kohl Mansion", "subject/folder", "g"],
        ["2026-05-09", "2025-11-01", "wedding", "decided", "Hakone", "subject/folder", "h"],
    ]
    return mail_inquiries_frame(values)[0]


def _venue_clean():
    cols = ["event_year", "event_date", "decision_date", "resolution", "aag", "wedding", "canceled_later", "venue"]
    rows = [
        ("2027", "2027-05-01", "2026-11-10", "Booked", "no", "yes", "", "Kohl Mansion"),
        ("2027", "2027-05-09", "2026-11-10", "Booked", "no", "unknown", "", "Kohl"),
        ("2027", "2027-05-15", "2026-11-10", "Didn't Book", "no", "yes", "", "Nestldown"),   # not booked
        ("2027", "2027-07-10", "2026-11-10", "Booked", "yes", "yes", "", "Allied Arts Guild"),  # AAG
        ("2027", "2027-08-07", "2026-11-10", "Booked", "no", "yes", "yes", "Nestldown"),     # cancelled later
        ("2027", "2027-08-14", "2026-12-20", "Booked", "no", "yes", "", "Nestldown"),        # after the cutoff
        ("2026", "2026-05-09", "2025-11-10", "Booked", "no", "yes", "", "Hakone Gardens"),
    ]
    return pd.DataFrame([dict(zip(cols, r)) for r in rows])


def test_venue_demand_counts_asked_and_booked_this_year_and_last():
    got = venue_demand(_venue_mail(), 2027, pd.Timestamp("2026-12-12"), pd.Timestamp("2025-12-12"),
                       clean_df=_venue_clean(), top=5)
    assert list(got.columns) == ["Venue", "asked", "asked_prev", "booked", "booked_prev"]
    rows = {r["Venue"]: tuple(r[1:]) for _, r in got.iterrows()}
    assert rows["Kohl Mansion"] == (2, 1, 2, 0)
    assert rows["Nestldown"] == (1, 0, 0, 0)
    assert rows["Hakone"] == (0, 1, 0, 1)
    assert rows["No venue named"] == (1, 0, 0, 0)


def test_venue_demand_day_filter_applies_to_asked_and_booked():
    args = (_venue_mail(), 2027, pd.Timestamp("2026-12-12"), pd.Timestamp("2025-12-12"))
    peak = {r["Venue"]: tuple(r[1:]) for _, r in venue_demand(*args, clean_df=_venue_clean(), days="peak_sat").iterrows()}
    assert peak["Kohl Mansion"] == (1, 1, 1, 0)       # 05-01 Saturday; last year's 05-02 was a Saturday too
    assert peak["Nestldown"] == (1, 0, 0, 0)
    other = {r["Venue"]: tuple(r[1:]) for _, r in venue_demand(*args, clean_df=_venue_clean(), days="other").iterrows()}
    assert peak["Hakone"] == (0, 1, 0, 1)            # 05-09-26 was a Saturday
    assert peak["No venue named"] == (1, 0, 0, 0)
    other = {r["Venue"]: tuple(r[1:]) for _, r in venue_demand(*args, clean_df=_venue_clean(), days="other").iterrows()}
    assert other["Kohl Mansion"] == (1, 0, 1, 0)      # the Sunday
    assert "Hakone" not in other

def test_venue_demand_without_the_clean_tab_has_zero_booked():
    got = venue_demand(_venue_mail(), 2027, pd.Timestamp("2026-12-12"), pd.Timestamp("2025-12-12"))
    assert got["booked"].sum() == 0 and got["asked"].sum() == 4


# -- where the couples went, by wedding day ----------------------------------------
from dashboard import day_group, outcomes_by_day  # noqa: E402


def test_day_group_splits_peak_saturdays_from_the_rest():
    days = pd.to_datetime(pd.Series(["2027-04-03", "2027-10-30", "2027-03-27", "2027-11-06",
                                     "2027-05-07", "2027-05-09", "2027-05-05"]))
    assert list(day_group(days)) == ["peak_sat", "peak_sat", "offpeak_sat", "offpeak_sat",
                                     "fri_sun", "fri_sun", "mon_thu"]


def _outcome_clean(rows):
    cols = ["event_year", "event_date", "decision_date", "resolution", "aag", "wedding", "canceled_later",
            "capacity_status", "replaced_on"]
    return pd.DataFrame([dict(zip(cols, r)) for r in rows])


def test_outcomes_by_day_counts_each_outcome_apart_by_cutoff():
    mail = _venue_mail()
    clean = _outcome_clean([
        ("2027", "2027-05-01", "2026-11-01", "Booked", "no", "yes", "", "", ""),          # peak Sat
        ("2027", "2027-05-08", "2026-11-01", "Didn't Book", "no", "yes", "", "", ""),     # peak Sat
        ("2027", "2027-05-08", "2026-11-01", "Cold", "no", "unknown", "", "", ""),        # peak Sat
        ("2027", "2027-05-08", "2026-11-01", "Full", "no", "yes", "", "True Capacity", ""),
        ("2027", "2027-05-09", "2026-11-01", "We turn down", "no", "yes", "", "", ""),    # Sunday
        ("2027", "2027-05-09", "2026-11-01", "Booked", "yes", "yes", "", "", ""),         # AAG: not booked here
        ("2027", "2027-05-09", "2026-11-01", "Booked", "no", "yes", "yes", "", ""),       # cancelled later
        ("2027", "2027-05-09", "2026-11-01", "Booked", "no", "no", "", "", ""),           # not a wedding
        ("2027", "2027-05-09", "2026-12-20", "Booked", "no", "yes", "", "", ""),          # after the cutoff
        ("2027", "2027-05-09", "2026-11-01", "Cold", "no", "yes", "", "", "2026-11-20"),  # replaced by a newer row
        ("2027", "2027-03-27", "2026-11-01", "Booked", "no", "yes", "", "", ""),          # off-peak Sat
    ])
    got = outcomes_by_day(mail, clean, 2027, pd.Timestamp("2026-12-12"))
    assert got["peak_sat"] == {"asked": 3, "open": 0, "booked": 1, "said_no": 1, "went_quiet": 1, "turned_away": 1}
    assert got["fri_sun"] == {"asked": 1, "open": 1, "booked": 0, "said_no": 0, "went_quiet": 0, "turned_away": 1}
    assert got["offpeak_sat"]["booked"] == 1
    assert got["april_july"]["asked"] == 4 and got["april_july"]["booked"] == 1


def test_outcomes_by_day_without_mail_leaves_asked_blank_and_keeps_outcomes():
    clean = _outcome_clean([("2027", "2027-05-01", "2026-11-01", "Booked", "no", "yes", "", "", "")])
    got = outcomes_by_day(None, clean, 2027, pd.Timestamp("2026-12-12"))
    assert got["peak_sat"]["asked"] is None and got["peak_sat"]["open"] is None
    assert got["peak_sat"]["booked"] == 1
    got = outcomes_by_day(_venue_mail(), None, 2027, pd.Timestamp("2026-12-12"))
    assert got["peak_sat"]["asked"] == 3 and got["peak_sat"]["booked"] is None


# -- a blank Decision Date means the day the row was logged ----------------------

def test_blank_decision_date_takes_the_timestamp_day():
    df = pd.DataFrame({"Timestamp": ["11/8/2026 19:21:14", "10/1/2026 9:00:00", ""],
                       "Decision Date": ["", "9/30/2026", ""]})
    out = fill_blank_decision_dates(df)
    assert list(out["Decision Date"]) == ["11/8/2026", "9/30/2026", ""]
    assert list(df["Decision Date"]) == ["", "9/30/2026", ""], "the input is not changed"


# ---- "Tracker (clean)" tab: the shared reading rules already applied ----
from dashboard import clean_booking_rate, clean_turnaways  # noqa: E402


def _clean(rows):
    cols = ["event_year", "decision_date", "resolution", "aag", "wedding", "canceled_later", "capacity_status"]
    return pd.DataFrame([dict(zip(cols, r)) for r in rows])


def test_clean_booking_rate_follows_the_agreed_rules():
    df = _clean([
        ("2027", "2026-11-01", "Booked", "no", "yes", "", ""),
        ("2027", "2026-11-02", "Cold", "no", "unknown", "", ""),        # unknown counts as a wedding
        ("2027", "2026-11-03", "Didn't Book", "no", "no", "", ""),     # not a wedding
        ("2027", "2026-11-04", "Booked", "yes", "yes", "", ""),        # Allied Arts Guild
        ("2027", "2026-11-05", "Booked", "no", "yes", "yes", ""),      # cancelled later
        ("2027", "2026-11-06", "Full", "no", "yes", "", "True Capacity"),
        ("2027", "2026-12-20", "Booked", "no", "yes", "", ""),         # after the cutoff
        ("2026", "2025-11-01", "Booked", "no", "yes", "", ""),         # other year
    ])
    r = clean_booking_rate(df, 2027, pd.Timestamp("2026-12-12"))
    assert (r["booked"], r["decided"], r["rate"]) == (1, 2, 0.5)


def test_couples_who_never_replied_are_left_out_of_the_booking_rate_and_counted():
    df = _clean([
        ("2027", "2026-11-01", "Booked", "no", "yes", "", ""),
        ("2027", "2026-11-02", "Cold", "no", "yes", "", ""),
        ("2027", "2026-11-03", "Cold", "no", "yes", "", ""),
        ("2027", "2026-11-04", "Didn't Book", "no", "yes", "", ""),
    ])
    df["level"] = ["Phone call", "Never acknowledged", "Emailed back", "Never acknowledged"]
    r = clean_booking_rate(df, 2027, pd.Timestamp("2026-12-12"))
    # only a Cold couple who never acknowledged us is left out; a Didn't Book answer is an answer
    assert (r["booked"], r["decided"], r["never_replied"]) == (1, 3, 1)


def test_clean_turnaways_count_full_and_turn_downs_by_decision_date():
    df = _clean([
        ("2027", "2026-11-01", "Full", "no", "yes", "", "True Capacity"),
        ("2027", "2026-11-01", "Full", "no", "yes", "", "True Capacity"),     # a second couple, same date
        ("2027", "2026-11-02", "Full", "yes", "unknown", "", "Artificial Cap (holding for AAG)"),
        ("2027", "2026-11-03", "Full", "no", "yes", "", ""),
        ("2027", "2026-11-04", "We turn down", "no", "yes", "", ""),
        ("2027", "2026-11-05", "Full", "no", "no", "", "True Capacity"),     # not a wedding
        ("2027", "2026-12-20", "Full", "no", "yes", "", "True Capacity"),    # after the cutoff
    ])
    t = clean_turnaways(df, 2027, pd.Timestamp("2026-12-12"))
    assert t == {"total": 5, "true": 2, "unknown": 0, "aag": 1, "known": 0, "turned_down": 1, "unmarked": 1}


def test_clean_functions_handle_an_empty_tab():
    assert clean_booking_rate(pd.DataFrame(), 2027, pd.Timestamp("2026-12-12"))["rate"] is None
    assert clean_turnaways(pd.DataFrame(), 2027, pd.Timestamp("2026-12-12"))["total"] == 0


def test_a_couple_logged_twice_counts_once_from_the_day_the_newer_row_came_in():
    df = _clean([
        ("2027", "2026-11-01", "Cold", "no", "yes", "", ""),
        ("2027", "2026-11-20", "Didn't Book", "no", "yes", "", ""),
        ("2027", "2026-11-05", "Full", "no", "yes", "", "True Capacity"),
        ("2027", "2026-11-25", "Cold", "no", "yes", "", ""),
    ])
    df["replaced_on"] = ["2026-11-20", "", "2026-11-25", ""]
    assert clean_booking_rate(df, 2027, pd.Timestamp("2026-12-12"))["decided"] == 2
    assert clean_booking_rate(df, 2027, pd.Timestamp("2026-11-10"))["decided"] == 1   # older row still standing
    assert clean_turnaways(df, 2027, pd.Timestamp("2026-12-12"))["total"] == 0
    assert clean_turnaways(df, 2027, pd.Timestamp("2026-11-10"))["total"] == 1


# -- turn-aways by reason, peak Saturday vs other days ------------------------------
from dashboard import turnaway_reasons_by_day  # noqa: E402


def test_turnaway_reasons_by_day_keeps_each_reason_apart():
    clean = _outcome_clean([
        ("2027", "2027-05-01", "2026-11-01", "Full", "no", "yes", "", "True Capacity", ""),                       # peak Sat
        ("2027", "2027-05-01", "2026-11-01", "Full", "no", "yes", "", "Artificial Cap (capacity unknown)", ""),
        ("2027", "2027-05-08", "2026-11-01", "Full", "yes", "yes", "", "Artificial Cap (holding for AAG)", ""),
        ("2027", "2027-05-09", "2026-11-01", "Full", "no", "yes", "", "Artificial Cap (capacity unknown)", ""),   # Sunday
        ("2027", "2027-03-27", "2026-11-01", "Full", "no", "yes", "", "Artificial Cap (capacity known)", ""),     # off-peak
        ("2027", "2027-05-15", "2026-11-01", "We turn down", "no", "yes", "", "", ""),
        ("2027", "2027-05-16", "2026-11-01", "Full", "no", "yes", "", "", ""),                                    # Sunday, unmarked
        ("2027", "2027-05-22", "2026-12-20", "Full", "no", "yes", "", "True Capacity", ""),                       # after the cutoff
        ("2027", "2027-05-22", "2026-11-01", "Booked", "no", "yes", "", "", ""),                                  # not a turn-away
    ])
    got = turnaway_reasons_by_day(clean, 2027, pd.Timestamp("2026-12-12"))
    assert got == {
        "true": {"peak_sat": 1, "other": 0},
        "unknown": {"peak_sat": 1, "other": 1},
        "aag": {"peak_sat": 1, "other": 0},
        "known": {"peak_sat": 0, "other": 1},
        "turned_down": {"peak_sat": 1, "other": 0},
        "unmarked": {"peak_sat": 0, "other": 1},
    }


def test_turnaway_reasons_by_day_empty():
    got = turnaway_reasons_by_day(pd.DataFrame(), 2027, pd.Timestamp("2026-12-12"))
    assert all(v == {"peak_sat": 0, "other": 0} for v in got.values())


def test_venue_demand_uses_the_shared_venue_key_when_both_tabs_have_it():
    mail = _venue_mail()
    mail["venue_key"] = mail["venue"].map(lambda v: {"Kohl": "Kohl Mansion", "Kohl Mansion": "Kohl Mansion",
                                                     "Nestldown": "Nestldown", "Hakone": "Hakone Gardens"}.get(v, v))
    clean = _venue_clean()
    clean.loc[0, "venue"] = "Kohl Mansion (main lawn)"      # a spelling only the shared key resolves
    clean["venue_key"] = clean["venue"].map(lambda v: "Kohl Mansion" if v.startswith("Kohl") else
                                            ("Hakone Gardens" if v.startswith("Hakone") else v))
    got = venue_demand(mail, 2027, pd.Timestamp("2026-12-12"), pd.Timestamp("2025-12-12"), clean_df=clean)
    rows = {r["Venue"]: tuple(r[1:]) for _, r in got.iterrows()}
    assert rows["Kohl Mansion"] == (2, 1, 2, 0)
    assert rows["Hakone Gardens"] == (0, 1, 0, 1)
