"""
Big Fun DJ Operations Dashboard
A read-only status board showing booking pace, lead metrics, and capacity.
"""

import re
import time
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import gspread
import pandas as pd
import plotly.graph_objects as go
import requests
import streamlit as st
from google.oauth2.service_account import Credentials

# =============================================================================
# CONFIGURATION
# =============================================================================

# The event year the dashboard reports on. Bump once each January — every
# year-scoped metric, label, and filter reads this.
EVENT_YEAR = 2026

BOOKING_SNAPSHOTS_SHEET_ID = "1JV5S1hbtYcXhVoeqsYVw_nhUvRoOlSBt5BYZ0ffxFkU"
INQUIRY_TRACKER_SHEET_ID = "1ng-OytB9LJ8Fmfazju4cfFJRRa6bqfRIZA8GYEWhJRs"
AVAILABILITY_MATRIX_SHEET_ID = "1lXwHECkQJy7h87L5oKbo0hDTpalDgKFTbBQJ4pIerFo"

# FileMaker URL loaded from secrets (not in public repo)
PACIFIC = ZoneInfo("America/Los_Angeles")


def now_pacific():
    """Current Bay Area time, naive. Streamlit Cloud runs on UTC, so a bare
    datetime.now() there turns "today" into tomorrow from 4 PM PST (5 PM PDT)
    and tonight's events drop off Upcoming Events."""
    return datetime.now(PACIFIC).replace(tzinfo=None)


def get_filemaker_url():
    try:
        return st.secrets["filemaker"]["base_url"]
    except (KeyError, FileNotFoundError):
        return ""  # Will fail gracefully if not configured

SCOPES = [
    "https://spreadsheets.google.com/feeds",
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive.file",
    "https://www.googleapis.com/auth/drive",
]

# BIG FUN's standard event rate (post-January-2026 schedule). The modal and
# median rate from a sample of 63 events booked at the new rates. The mean of
# the same sample is $2,231 — lower because some events get policy-driven
# discounts (school events, shorter packages) that shouldn't dilute the
# typical-wedding baseline. Used for the "potential declined revenue" framing
# in Capacity Reality.
AVG_DEAL_SIZE = 2299

LEAD_TIME_BUCKETS = ["<3 mo", "3-6 mo", "6-12 mo", "12+ mo"]

# Resolutions that aren't sales failures (capacity/policy outcomes). Excluded
# from conversion-rate denominators so the numbers reflect actual sales
# performance, not how full the calendar is.
CAPACITY_RESOLUTIONS = {"Full", "We turn down"}

# =============================================================================
# AUTHENTICATION
# =============================================================================

@st.cache_resource
def get_google_client():
    """Initialize Google Sheets client with service account credentials."""
    try:
        # Try Streamlit Cloud secrets first
        creds_dict = dict(st.secrets["gcp_service_account"])
        creds = Credentials.from_service_account_info(creds_dict, scopes=SCOPES)
    except (KeyError, FileNotFoundError):
        # Fall back to local credentials file
        creds = Credentials.from_service_account_file(
            "your-credentials.json", scopes=SCOPES
        )
    return gspread.authorize(creds)


_TRANSIENT_API_CODES = {429, 500, 502, 503, 504}


def open_spreadsheet_with_retry(client, spreadsheet_id, max_attempts=3):
    # Streamlit Cloud cold starts occasionally land on a brief Google API
    # blip. Retry only on transient codes; permission (403) and not-found
    # (404) propagate immediately, since retrying those just adds latency to
    # the same failure.
    #
    # Ported from dj-availability-checker/dj_core.py, which had this and the
    # dashboard did not. Keep the two in step if either changes.
    for attempt in range(max_attempts):
        try:
            return client.open_by_key(spreadsheet_id)
        except gspread.exceptions.APIError as e:
            status = getattr(e.response, "status_code", None)
            if status not in _TRANSIENT_API_CODES or attempt == max_attempts - 1:
                raise
            time.sleep(2 ** attempt)


# =============================================================================
# DATA FETCHING
# =============================================================================

@st.cache_data(ttl=3600)  # Cache for 1 hour
def get_year_comparison_data():
    """Fetch YoY booking comparison from Booking Snapshots sheet."""
    client = get_google_client()
    sheet = open_spreadsheet_with_retry(client, BOOKING_SNAPSHOTS_SHEET_ID)
    worksheet = sheet.worksheet("Year Comparison")
    
    # Use get_all_values() to handle any header weirdness
    all_values = worksheet.get_all_values()
    if not all_values:
        return pd.DataFrame()
    
    # First row is headers
    headers = all_values[0]
    
    # Create DataFrame with remaining rows
    df = pd.DataFrame(all_values[1:], columns=headers)
    return df


@st.cache_data(ttl=3600)
def get_mail_inquiries():
    """Booking Snapshots 'Inquiries (mail)' tab as (rows, last run); see mail_inquiries_frame."""
    client = get_google_client()
    sheet = open_spreadsheet_with_retry(client, BOOKING_SNAPSHOTS_SHEET_ID)
    return mail_inquiries_frame(sheet.worksheet("Inquiries (mail)").get_all_values())


@st.cache_data(ttl=3600)
def get_clean_tracker():
    """Booking Snapshots 'Tracker (clean)' tab as (rows, last run); same header shape as the mail tab."""
    client = get_google_client()
    sheet = open_spreadsheet_with_retry(client, BOOKING_SNAPSHOTS_SHEET_ID)
    return mail_inquiries_frame(sheet.worksheet("Tracker (clean)").get_all_values())


@st.cache_data(ttl=3600)
def get_year_ahead_data():
    """Booking Snapshots 'Year Ahead' tab: events booked for year Y on each
    calendar day of year Y-1 (one column per event year)."""
    client = get_google_client()
    sheet = open_spreadsheet_with_retry(client, BOOKING_SNAPSHOTS_SHEET_ID)
    all_values = sheet.worksheet("Year Ahead").get_all_values()
    if not all_values:
        return pd.DataFrame()
    return pd.DataFrame(all_values[1:], columns=all_values[0])


@st.cache_data(ttl=3600)
def get_checker_saturdays():
    """Booking Snapshots 'Saturdays (checker)' tab as (rows, last run): each Saturday's open
    spots as the availability checker counts them, written by the 5:30 job."""
    client = get_google_client()
    sheet = open_spreadsheet_with_retry(client, BOOKING_SNAPSHOTS_SHEET_ID)
    return mail_inquiries_frame(sheet.worksheet("Saturdays (checker)").get_all_values())


# =============================================================================
# SALES-YEAR GLANCE (top of the page)
# =============================================================================

# When the mail tab is stale, couples asking fall back to the tracker, counted up
# to this many days ago. The Inquiry Tracker gets
# a row when a couple decides, not when they ask: measured 2026-12-12 on couples
# who asked January to July 2026, 73% were logged within 30 days, 82% within 60
# and 92% within 90. Last year's numbers are complete, so a shorter window only
# understates this year; 60 days keeps that small and still reads recent.
INQUIRY_SETTLE_DAYS = 60

PEAK_MONTHS = range(4, 11)  # April through October
SPRING_MONTHS = range(4, 8)  # April through July (the 2026-11-30 marketing goal)


def sales_year(today):
    """The event year being sold: next year from September 1, else this year."""
    return today.year + 1 if today.month >= 9 else today.year


def _snapshot_value(tab, day, year):
    """One cell of a Booking Snapshots summary tab ('Day' like 'Dec 11', one
    column per event year). None when the row, column or value is missing."""
    if tab is None or tab.empty or str(year) not in tab.columns or "Day" not in tab.columns:
        return None
    match = tab[tab["Day"].astype(str).str.strip() == day]
    if match.empty:
        return None
    return _to_int(match.iloc[0][str(year)])


def _to_int(raw):
    try:
        return int(float(str(raw).replace(",", "").strip()))
    except ValueError:
        return None


def booked_as_of(year, as_of, year_ahead, year_comparison):
    """Events booked for `year` as of the date `as_of`. The year before the
    events comes from Year Ahead, the event year itself from Year Comparison."""
    if as_of.year == year - 1:
        tab = year_ahead
    elif as_of.year == year:
        tab = year_comparison
    else:
        return None
    day = f"{as_of:%b} {as_of.day}"
    value = _snapshot_value(tab, day, year)
    if value is None and as_of.month == 2 and as_of.day == 29:
        value = _snapshot_value(tab, "Feb 28", year)
    return value


def booking_pace_series(year, year_ahead, year_comparison, focus_year):
    """[(date, booked)] for one event year across the year before it and the
    year itself, shifted by whole years into `focus_year`'s calendar so several
    event years can share one chart. Rows with no value are skipped."""
    shift = focus_year - year
    points = []
    for tab, as_of_year in ((year_ahead, year - 1), (year_comparison, year)):
        if tab is None or tab.empty or str(year) not in tab.columns:
            continue
        for _, row in tab.iterrows():
            value = _to_int(row[str(year)])
            if value is None:
                continue
            try:
                d = datetime.strptime(f"{row['Day']} {as_of_year + shift}", "%b %d %Y").date()
            except ValueError:
                continue  # Feb 29 outside a leap year
            points.append((d, value))
    return sorted(points)


def _wedding_inquiries(df, year):
    """Inquiry rows for `year` events that count as a couple asking: venue
    handoffs and rows typed as something other than a wedding are left out.
    Adds parsed _event and _inquiry columns."""
    if df is None or df.empty:
        return pd.DataFrame()
    out = df.copy()
    out["_event"] = out["Event Date"].apply(_parse_event_date)
    out["_inquiry"] = pd.to_datetime(out["Inquiry Date"], errors="coerce")
    event_type = out.get("Event Type", pd.Series("", index=out.index)).fillna("").astype(str).str.strip()
    keep = (
        (out["_event"].dt.year == year)
        & out["_inquiry"].notna()
        & event_type.isin(["", "Wedding"])
        & ~out.apply(_is_aag_handoff, axis=1)
    )
    return out[keep]


def couples_asking(df, year, cutoff):
    """Couples who had asked about a `year` wedding by `cutoff` (Inquiry Date),
    split by the event's day of week and by April-July."""
    rows = _wedding_inquiries(df, year)
    if not rows.empty:
        rows = rows[rows["_inquiry"] <= cutoff]
    if rows.empty:
        return {"total": 0, "saturday": 0, "fri_sun": 0, "other_days": 0, "april_july": 0}
    weekday = rows["_event"].dt.day_of_week
    return {
        "total": len(rows),
        "saturday": int((weekday == 5).sum()),
        "fri_sun": int(weekday.isin([4, 6]).sum()),
        "other_days": int(weekday.isin([0, 1, 2, 3]).sum()),
        "april_july": int(rows["_event"].dt.month.isin(SPRING_MONTHS).sum()),
    }


def turnaways_as_of(df, year, cutoff):
    """`year` weddings we turned away (Full or We turn down) among couples who
    asked by `cutoff`."""
    rows = _wedding_inquiries(df, year)
    if rows.empty:
        return 0
    rows = rows[rows["_inquiry"] <= cutoff]
    return int(rows["Resolution"].astype(str).str.strip().isin(CAPACITY_RESOLUTIONS).sum())



def turnaway_breakdown(df, year, cutoff):
    """The turn-aways counted by turnaways_as_of, by the tracker's Capacity
    Status: every DJ booked (true), or a limit we set (capacity unknown,
    holding for AAG, capacity known), or nothing marked."""
    out = {"true": 0, "unknown": 0, "aag": 0, "known": 0, "unmarked": 0}
    rows = _wedding_inquiries(df, year)
    if rows.empty:
        return out
    rows = rows[(rows["_inquiry"] <= cutoff)
                & rows["Resolution"].astype(str).str.strip().isin(CAPACITY_RESOLUTIONS)]
    status = rows.get("Capacity Status (if Full)", pd.Series("", index=rows.index)).fillna("").astype(str).str.strip()
    names = {"True Capacity": "true", "Artificial Cap (capacity unknown)": "unknown",
             "Artificial Cap (holding for AAG)": "aag", "Artificial Cap (capacity known)": "known"}
    for value in status:
        out[names.get(value, "unmarked")] += 1
    return out


def booking_rate_as_of(df, year, cutoff):
    """Of the couples for `year` weddings who had decided by `cutoff` (Decision
    Date), how many booked. Turn-aways and cancellations are left out: they say
    nothing about how the conversation went. A row with no Decision Date is placed
    by its Timestamp, the time Paul logged it: logged by `cutoff` means decided by
    then. Rows with neither are counted separately as undated."""
    out = {"booked": 0, "decided": 0, "rate": None, "undated": 0}
    rows = _wedding_inquiries(df, year)
    if rows.empty:
        return out
    res = rows["Resolution"].astype(str).str.strip()
    rows = rows[~res.isin(CAPACITY_RESOLUTIONS) & (res != "Canceled")]
    decided_on = pd.to_datetime(rows["Decision Date"], errors="coerce")
    if "Timestamp" in rows.columns:
        decided_on = decided_on.fillna(pd.to_datetime(rows["Timestamp"], errors="coerce").dt.normalize())
    out["undated"] = int(decided_on.isna().sum())
    rows = rows[decided_on <= cutoff]
    out["decided"] = len(rows)
    out["booked"] = int((rows["Resolution"].astype(str).str.strip() == "Booked").sum())
    out["rate"] = out["booked"] / out["decided"] if out["decided"] else None
    return out


# ---- "Tracker (clean)": the Inquiry Tracker with the shared reading rules applied
# (dj_core in the checker repo; ~/EA/references/inquiry-tracker-field-guide.md).
# Rewritten each morning with the mail tab. One row per inquiry.

def _clean_rows(df, year, cutoff):
    if df is None or df.empty:
        return pd.DataFrame()
    decided = pd.to_datetime(df["decision_date"], errors="coerce")
    # one couple logged twice: the older row stops counting the day the newer one came in
    replaced = pd.to_datetime(df.get("replaced_on", pd.Series("", index=df.index)), errors="coerce")
    return df[(df["event_year"].astype(str) == str(year)) & (decided <= cutoff)
              & (df["wedding"] != "no") & ~(replaced <= cutoff)]


def clean_booking_rate(df, year, cutoff):
    """Of the couples for `year` weddings who had decided by `cutoff`, how many
    booked. Left out: Allied Arts Guild couples (the venue places them), turn-aways,
    cancellations, and events that aren't weddings."""
    rows = _clean_rows(df, year, cutoff)
    never = 0
    if not rows.empty:
        rows = rows[(rows["aag"] == "no") & (rows["canceled_later"] != "yes")
                    & rows["resolution"].isin(["Booked", "Didn't Book", "Cold"])]
        # A couple who went cold without ever answering us never had a sales conversation;
        # counted apart, not as a loss (Paul, 2026-12-13).
        level = rows.get("level", pd.Series("", index=rows.index)).astype(str).str.strip()
        silent = (rows["resolution"] == "Cold") & (level == "Never acknowledged")
        never = int(silent.sum())
        rows = rows[~silent]
    booked = int((rows["resolution"] == "Booked").sum()) if not rows.empty else 0
    decided = len(rows)
    return {"booked": booked, "decided": decided, "rate": booked / decided if decided else None, "undated": 0,
            "never_replied": never}


CAPACITY_STATUS_KEYS = {"True Capacity": "true", "Artificial Cap (capacity unknown)": "unknown",
                        "Artificial Cap (holding for AAG)": "aag", "Artificial Cap (capacity known)": "known"}


def _turnaway_reason(resolution, status):
    if resolution == "We turn down":
        return "turned_down"
    return CAPACITY_STATUS_KEYS.get(str(status).strip(), "unmarked")


def turnaway_reasons_by_day(df, year, cutoff):
    """The turn-aways clean_turnaways counts, by reason, split peak Saturday
    (April-October) vs every other day. Each reason stays apart: every DJ booked
    is not the same as a limit we set or a couple we chose not to take."""
    out = {k: {"peak_sat": 0, "other": 0} for k in ["true", "unknown", "aag", "known", "turned_down", "unmarked"]}
    rows = _clean_rows(df, year, cutoff)
    if rows.empty:
        return out
    rows = rows[rows["resolution"].isin(CAPACITY_RESOLUTIONS)]
    groups = day_group(rows["event_date"]).values
    for res, status, g in zip(rows["resolution"], rows["capacity_status"].fillna(""), groups):
        out[_turnaway_reason(res, status)]["peak_sat" if g == "peak_sat" else "other"] += 1
    return out


def clean_turnaways(df, year, cutoff):
    """`year` weddings we said no to by `cutoff` (Full or We turn down), by reason."""
    out = {"total": 0, "true": 0, "unknown": 0, "aag": 0, "known": 0, "turned_down": 0, "unmarked": 0}
    rows = _clean_rows(df, year, cutoff)
    if rows.empty:
        return out
    rows = rows[rows["resolution"].isin(CAPACITY_RESOLUTIONS)]
    for res, status in zip(rows["resolution"], rows["capacity_status"].fillna("")):
        key = _turnaway_reason(res, status)
        out[key] += 1
    out["total"] = len(rows)
    return out


VENUE_DROP_WORDS = {"the", "mansion", "gardens", "garden", "winery", "hotel", "thomas", "villa"}
VENUE_ALIASES = {"clos lachance": "cordevalle"}


def venue_key(name):
    """One key per venue however the subject line spelled it ('Kohl' and
    'Kohl Mansion', 'Thomas Fogarty Winery' and 'Fogarty')."""
    name = re.sub(r"^or \d\d-\d\d-\d\d\s+", "", str(name or "").strip(), flags=re.I)
    words = re.sub(r"[^a-z0-9 ]", " ", name.lower()).split()
    key = " ".join(w for w in words if w not in VENUE_DROP_WORDS)
    return VENUE_ALIASES.get(key, key)


def day_group(event_dates):
    """Each wedding date's day group: peak Saturday (April-October), off-peak
    Saturday, Friday or Sunday, or Monday to Thursday."""
    dates = pd.to_datetime(pd.Series(event_dates), errors="coerce")
    weekday, month = dates.dt.day_of_week, dates.dt.month
    out = pd.Series("mon_thu", index=dates.index)
    out[weekday.isin([4, 6])] = "fri_sun"
    out[(weekday == 5)] = "offpeak_sat"
    out[(weekday == 5) & month.isin(PEAK_MONTHS)] = "peak_sat"
    return out


DAY_GROUPS = [
    ("peak_sat", "Peak Saturdays (April to October)"),
    ("offpeak_sat", "Off-peak Saturdays"),
    ("fri_sun", "Fridays and Sundays"),
    ("mon_thu", "Monday to Thursday"),
    ("april_july", "April to July, any day"),
]
OUTCOMES = {"Booked": "booked", "Didn't Book": "said_no", "Cold": "went_quiet"}


def _mail_weddings(df, year, cutoff):
    if df is None or df.empty:
        return None
    event = pd.to_datetime(df["event_date"], errors="coerce")
    asked = pd.to_datetime(df["asked_date"], errors="coerce")
    return df[(df["kind"] != "other") & (event.dt.year == year) & (asked <= cutoff)]   # unknown counts as a wedding


def _clean_outcomes(df, year, cutoff):
    """Clean-tab rows for `year` weddings decided by `cutoff`, with the booking
    rate's rules (AAG and later cancellations out) for Booked / Didn't Book / Cold,
    and the turn-away card's rules for Full / We turn down."""
    if df is None:
        return None
    rows = _clean_rows(df, year, cutoff)
    if rows.empty:
        return rows
    sale = rows["resolution"].isin(OUTCOMES) & (rows["aag"] == "no") & (rows["canceled_later"] != "yes")
    return rows[sale | rows["resolution"].isin(CAPACITY_RESOLUTIONS)]


def outcomes_by_day(mail_df, clean_df, year, cutoff):
    """For `year` weddings, by day group: couples who asked by `cutoff` and how
    many are still deciding (mail tab), and what happened to the couples who had
    decided by then (clean tracker tab). A missing source leaves its counts None."""
    mail = _mail_weddings(mail_df, year, cutoff)
    clean = _clean_outcomes(clean_df, year, cutoff)
    if mail is not None:
        mail = mail.assign(_g=day_group(mail["event_date"]).values,
                           _spring=pd.to_datetime(mail["event_date"]).dt.month.isin(SPRING_MONTHS).values)
    if clean is not None and not clean.empty:
        clean = clean.assign(_g=day_group(clean["event_date"]).values,
                             _spring=pd.to_datetime(clean["event_date"], errors="coerce").dt.month.isin(SPRING_MONTHS).values)
    out = {}
    for key, _ in DAY_GROUPS:
        pick = (lambda d: d[d["_spring"]]) if key == "april_july" else (lambda d, k=key: d[d["_g"] == k])
        row = {"asked": None, "open": None}
        if mail is not None:
            m = pick(mail)
            row = {"asked": len(m), "open": int((m["status"] == "open").sum())}
        if clean is None:
            row.update(booked=None, said_no=None, went_quiet=None, turned_away=None)
        else:
            c = pick(clean) if not clean.empty else clean
            res = c["resolution"] if not c.empty else pd.Series(dtype=str)
            row.update({name: int((res == r).sum()) for r, name in OUTCOMES.items()})
            row["turned_away"] = int(res.isin(CAPACITY_RESOLUTIONS).sum())
        out[key] = row
    return out


def venue_demand(df, year, cutoff, prev_cutoff, top=10, clean_df=None, days="all"):
    """Wedding couples who asked by `cutoff` (mail tab) and couples booked by
    then (clean tracker tab), by venue, against last year at `prev_cutoff`: the
    top venues by couples asking, the rest, and couples with no venue named.
    `days`: "all", "peak_sat" (Saturdays April-October) or "other"."""
    columns = ["Venue", "asked", "asked_prev", "booked", "booked_prev"]
    # Both tabs carry venue_key from the shared matcher (dj_core.venue_key, written by
    # the Mac job each morning). Use it only when both have it, so keys agree.
    shared = all(d is not None and "venue_key" in d.columns for d in (df, clean_df))
    keep = ["event_date", "venue"] + (["venue_key"] if shared else [])
    parts = []
    for y, cut, tag in [(year, cutoff, "now"), (year - 1, prev_cutoff, "then")]:
        m = _mail_weddings(df, y, cut)
        if m is not None and not m.empty:
            parts.append(m[keep].assign(_y=tag, _what="asked"))
        c = _clean_outcomes(clean_df, y, cut)
        if c is not None and not c.empty:
            c = c[c["resolution"] == "Booked"]
            parts.append(c[keep].assign(_y=tag, _what="booked"))
    if not parts:
        return pd.DataFrame(columns=columns)
    both = pd.concat(parts, ignore_index=True)
    both["venue"] = both["venue"].fillna("").astype(str)
    if days != "all":
        peak = day_group(both["event_date"]).values == "peak_sat"
        both = both[peak if days == "peak_sat" else ~peak]
    if shared:
        vk = both["venue_key"].fillna("").astype(str).str.strip()
        both = both.assign(_key=vk.str.lower(), _name=vk)
    else:
        both = both.assign(_key=both["venue"].map(venue_key),
                           _name=both["venue"].str.replace(r"^or \d\d-\d\d-\d\d\s+", "", regex=True).str.strip())
    both = both.assign(_col=both["_what"] + both["_y"].map({"now": "", "then": "_prev"}))
    count = lambda d: d.groupby("_key")["_col"].value_counts().unstack(fill_value=0).reindex(columns=columns[1:], fill_value=0)
    named = both[both["_key"] != ""]
    rows = []
    if not named.empty:
        names = (named[named["_what"] == "asked"] if (named["_what"] == "asked").any() else named)
        names = (names.groupby("_key")["_name"]
                 .agg(lambda s: sorted(s.value_counts().items(), key=lambda kv: (-kv[1], -len(kv[0])))[0][0]))
        counts = count(named).sort_values(["asked", "asked_prev", "booked"], ascending=False)
        label = lambda k: names.get(k, named.loc[named["_key"] == k, "_name"].iloc[0])
        rows = [(label(k), *map(int, r)) for k, r in counts.head(top).iterrows()]
        rest = counts.iloc[top:]
        if len(rest):
            rows.append((f"Other venues ({len(rest)})", *map(int, rest.sum())))
    unnamed = both[both["_key"] == ""]
    if not unnamed.empty:
        rows.append(("No venue named", *map(int, unnamed["_col"].value_counts().reindex(columns[1:], fill_value=0))))
    out = pd.DataFrame(rows, columns=columns)
    return out[out[columns[1:]].sum(axis=1) > 0].reset_index(drop=True)

def peak_saturdays(saturdays, year):
    """Peak Saturdays (April-October) of `year`: how many, how many have no spot
    left and how many have one, as the availability checker counts them from the
    DJ, TBA and AAG columns (the 'Saturdays (checker)' tab). The Matrix's NO SPOTS
    and 1 SPOT columns are never read: Paul, 2026-12-13, they aren't credible.
    None when the tab is missing, so the card shows nothing rather than a wrong count."""
    if saturdays is None or saturdays.empty:
        return None
    first = date(year, 4, 1)
    total = sum(
        1 for n in range((date(year, 10, 31) - first).days + 1)
        if (first + timedelta(days=n)).weekday() == 5
    )
    day = pd.to_datetime(saturdays["event_date"], errors="coerce")
    spots = pd.to_numeric(saturdays["spots"], errors="coerce")
    peak = saturdays[(day.dt.year == year) & day.dt.month.isin(PEAK_MONTHS)].index
    full, one = spots[peak] <= 0, spots[peak] == 1
    # dates whose count is down a spot only because of an Allied Arts Guild hold
    free = pd.to_numeric(saturdays.get("spots_without_hold", spots), errors="coerce")[peak]
    held = saturdays.get("aag_reserved", pd.Series("no", index=saturdays.index))[peak] == "yes"
    return {"total": total, "full": int(full.sum()), "one_spot": int(one.sum()),
            "full_for_aag": int((full & held & (free >= 1)).sum()),
            "one_spot_for_aag": int((one & held & (free >= 2)).sum())}


MAIL_STALE_DAYS = 3  # older than this, the mail tab is ignored and the tracker card shows instead


def mail_inquiries_frame(values):
    """(rows, last run) from the Booking Snapshots 'Inquiries (mail)' tab, which
    inquiry_mail_count.py on Paul's Mac rewrites each morning: one row per couple
    who asked, from his filed sales mail. The header row ends with 'Last run', <time>."""
    if not values or not values[0]:
        return pd.DataFrame(), None
    header = values[0]
    last_run = None
    if "Last run" in header and header.index("Last run") + 1 < len(header):
        last_run = pd.to_datetime(header[header.index("Last run") + 1], errors="coerce")
        last_run = None if pd.isna(last_run) else last_run
    cut = header.index("Last run") if "Last run" in header else len(header)
    columns = [c for c in header[:cut] if c]
    df = pd.DataFrame([row[: len(columns)] + [""] * (len(columns) - len(row)) for row in values[1:]], columns=columns)
    return df, last_run


def mail_is_fresh(last_run, today):
    return last_run is not None and (pd.Timestamp(today) - last_run.normalize()).days <= MAIL_STALE_DAYS


def mail_couples_asking(df, year, cutoff):
    """Like couples_asking, from the mail tab: weddings for `year` asked by
    `cutoff`, split the same way, plus how many are still deciding."""
    empty = {"total": 0, "saturday": 0, "fri_sun": 0, "other_days": 0, "april_july": 0, "open": 0}
    if df is None or df.empty:
        return empty
    event = pd.to_datetime(df["event_date"], errors="coerce")
    asked = pd.to_datetime(df["asked_date"], errors="coerce")
    rows = df[(df["kind"] != "other") & (event.dt.year == year) & (asked <= cutoff)]   # unknown counts as a wedding
    if rows.empty:
        return empty
    ev = pd.to_datetime(rows["event_date"])
    weekday = ev.dt.day_of_week
    return {
        "total": len(rows),
        "saturday": int((weekday == 5).sum()),
        "fri_sun": int(weekday.isin([4, 6]).sum()),
        "other_days": int(weekday.isin([0, 1, 2, 3]).sum()),
        "april_july": int(ev.dt.month.isin(SPRING_MONTHS).sum()),
        "open": int((rows["status"] == "open").sum()),
    }


def dedupe_inquiries(df, replaced_rows=None):
    """Deduplicate inquiry rows by (Event Date, Venue), newest-first:
    - Multiple Booked entries = separate clients, keep all
    - Canceled with a timestamp after the earliest Booked = one cancellation,
      reduces the kept Booked rows by one (netting to zero keeps the newest
      Canceled row instead)
    - Non-Booked only, with replaced_rows (the tracker sheet rows the
      "Tracker (clean)" tab marks as one couple logged again later): drop those
      and keep every other row, since two couples can ask about one date.
      Without it (the clean tab unreadable): keep the newest row, the old rule,
      which also collapses different couples who asked about one date.
    Venue is case-normalized so casing differences still pair up.
    Returns df unchanged if the key columns are missing."""
    if not ("Timestamp" in df.columns and "Event Date" in df.columns and "Venue (if known)" in df.columns):
        return df

    df = df.copy()
    df["_parsed_timestamp"] = pd.to_datetime(df["Timestamp"], errors="coerce")
    df = df.sort_values("_parsed_timestamp", ascending=False)

    def smart_dedup(group):
        if len(group) == 1:
            return group

        if "Resolution" not in group.columns:
            return group.head(1)

        resolutions = group["Resolution"].str.lower().str.strip()
        booked_rows = group[resolutions == "booked"].sort_values("_parsed_timestamp", ascending=False)
        canceled_rows = group[resolutions == "canceled"]

        if len(booked_rows) == 0:
            if replaced_rows is not None and "_sheet_row" in group.columns:
                return group[~group["_sheet_row"].isin(replaced_rows)]
            # No bookings - keep newest row only
            return group.head(1)

        # Count valid cancellations (timestamp after the earliest booking)
        earliest_booking_ts = booked_rows["_parsed_timestamp"].min()
        valid_cancellations = 0
        for _, cancel_row in canceled_rows.iterrows():
            cancel_ts = cancel_row["_parsed_timestamp"]
            if pd.notna(cancel_ts) and pd.notna(earliest_booking_ts) and cancel_ts > earliest_booking_ts:
                valid_cancellations += 1

        net_bookings = max(0, len(booked_rows) - valid_cancellations)

        if net_bookings == 0:
            # All bookings canceled - return newest canceled row
            return canceled_rows.head(1) if len(canceled_rows) > 0 else group.head(1)

        # Return the newest N booked rows
        return booked_rows.head(net_bookings)

    # Group on a derived key so Event Date / Venue stay as real columns
    # (pandas 2.3+ drops grouping columns from apply() results by default).
    df["_dedup_key"] = (
        df["Event Date"].astype(str).str.strip()
        + "|"
        + df["Venue (if known)"].astype(str).str.strip().str.lower()
    )
    df = df.groupby("_dedup_key", group_keys=False).apply(smart_dedup)
    return df.drop(columns=["_parsed_timestamp", "_dedup_key"], errors="ignore")



def fill_blank_decision_dates(df):
    """The tracker form says to leave Decision Date blank for today's date, so a
    blank one means the day the row was logged: fill it from the Timestamp
    (M/D/YYYY, the tracker's own format). Rows with neither stay blank."""
    if "Decision Date" not in df.columns or "Timestamp" not in df.columns:
        return df
    out = df.copy()
    blank = out["Decision Date"].astype(str).str.strip() == ""
    logged = pd.to_datetime(out.loc[blank, "Timestamp"], errors="coerce")
    out.loc[blank, "Decision Date"] = [f"{t.month}/{t.day}/{t.year}" if pd.notna(t) else "" for t in logged]
    return out

def replaced_tracker_rows():
    """Tracker sheet rows the "Tracker (clean)" tab marks as one couple logged
    again later (replaced_on), or None if the tab can't be read."""
    try:
        clean, _ = get_clean_tracker()
    except Exception:
        return None
    if clean is None or clean.empty or "replaced_on" not in clean.columns:
        return None
    return {int(r) for r in clean.loc[clean["replaced_on"].astype(str).str.strip() != "", "row"]}


@st.cache_data(ttl=3600)
def get_inquiry_tracker_data():
    """Fetch all inquiry data from the Inquiry Tracker sheet."""
    client = get_google_client()
    sheet = open_spreadsheet_with_retry(client, INQUIRY_TRACKER_SHEET_ID)
    # Read the raw form source, not the derived "Master View" tab.
    # Master View is an array formula; gspread returns empty for some spilled cells.
    worksheet = sheet.worksheet("Form Responses 1")

    # Explicit range beats get_all_values() here — get_all_values has been
    # dropping columns B and C for reasons we haven't pinned down.
    all_values = worksheet.get_values("A1:P")
    if not all_values:
        return pd.DataFrame()
    
    # First row is headers
    headers = all_values[0]
    
    # Make headers unique by appending index to duplicates/empties
    seen = {}
    unique_headers = []
    for i, h in enumerate(headers):
        if h == '' or h in seen:
            # Create unique name for empty or duplicate
            base = h if h else f'Column_{i}'
            count = seen.get(base, 0)
            unique_headers.append(f"{base}_{count}" if count > 0 else base)
            seen[base] = count + 1
        else:
            unique_headers.append(h)
            seen[h] = 1
    
    # Create DataFrame with remaining rows
    df = fill_blank_decision_dates(pd.DataFrame(all_values[1:], columns=unique_headers))
    df["_sheet_row"] = range(2, len(df) + 2)

    # Track pre-dedup count
    pre_dedup_count = len(df)

    # Count pre-dedup cancellations (EVENT_YEAR events) so the UI can show
    # "peak bookings" (current Booked + cancelled after booking).
    # Done before smart_dedup strips cancellations that paired with Bookeds.
    # Also split into pre-booking vs post-booking based on whether any Booked
    # row exists for the same (event date, venue) key.
    canceled_year = 0
    canceled_post_booking = 0
    canceled_pre_booking = 0
    if "Resolution" in df.columns and "Event Date" in df.columns and "Venue (if known)" in df.columns:
        is_year_event = df["Event Date"].apply(lambda v: _is_year(v, EVENT_YEAR))
        canceled_year = int(((df["Resolution"] == "Canceled") & is_year_event).sum())

        # Match the same key shape as smart_dedup so post-booking detection
        # agrees with how the deduplicator pairs cancellations with bookings.
        cancel_key = (
            df["Event Date"].astype(str).str.strip()
            + "|"
            + df["Venue (if known)"].astype(str).str.strip().str.lower()
        )
        booked_keys = set(cancel_key[(df["Resolution"] == "Booked") & is_year_event])
        canceled_post_booking = int(
            (
                (df["Resolution"] == "Canceled")
                & is_year_event
                & cancel_key.isin(booked_keys)
            ).sum()
        )
        canceled_pre_booking = canceled_year - canceled_post_booking
    
    df = dedupe_inquiries(df, replaced_tracker_rows())
    df = df.drop(columns=["_sheet_row"])

    # Store dedup stats in a special row (will be filtered out later)
    # Actually, let's add columns instead
    df["_dedup_pre"] = pre_dedup_count
    df["_dedup_post"] = len(df)
    df["_canceled_predup"] = canceled_year
    df["_canceled_post_booking"] = canceled_post_booking
    df["_canceled_pre_booking"] = canceled_pre_booking

    return df


def _matrix_cell_events(cell_value, aag_couple=""):
    """Events one DJ cell represents.

    "BOOKED, BACKUP" (e.g., Woody at Nestldown for a morning gig + evening backup)
    and "WEDFAIRE" (wedding fair) count as one; "BOOKED x 2" is two events that
    day (same rule as the TBA column). RESERVED with names in the AAG couple
    column is a DJ reserved for an Allied Arts Guild wedding not yet handed off
    (Paul, 2026-11-11) and counts as one; RESERVED alone is a hold and does not.
    """
    cell_value = str(cell_value).strip().upper()
    multi = re.match(r"BOOKED\s*X\s*(\d+)", cell_value)
    if multi:
        return int(multi.group(1))
    if (
        cell_value == "BOOKED"
        or cell_value == "WEDFAIRE"
        or cell_value.startswith("BOOKED,")
        or cell_value.startswith("BOOKED ")
    ):
        return 1
    if cell_value == "RESERVED" and str(aag_couple).strip():
        return 1
    return 0


@st.cache_data(ttl=3600)
def get_dj_booking_counts(year=EVENT_YEAR):
    """Count BOOKED events per DJ from the Availability Matrix (year tab)."""
    client = get_google_client()
    sheet = open_spreadsheet_with_retry(client, AVAILABILITY_MATRIX_SHEET_ID)
    
    try:
        worksheet = sheet.worksheet(str(year))
    except Exception:
        return {}
    
    all_values = worksheet.get_all_values()
    if not all_values:
        return {}
    
    aag_couple_col = None  # only 2027+ has an AAG couple column

    # Column mappings based on year (from SYSTEM_REFERENCE.md)
    # 2026: A=Date, D=Henry, E=Woody, F=Paul, G=Stefano, H=Felipe, I=TBA, K=Stephanie
    # Columns are 0-indexed: D=3, E=4, F=5, G=6, H=7, I=8, K=10
    if year == 2026:
        dj_columns = {
            "Henry": 3,
            "Woody": 4,
            "Paul": 5,
            "Stefano": 6,
            "Felipe": 7,
            "Stephanie": 10
        }
        tba_col = 8
    elif year == 2027:
        # 2027: D=Henry, E=Woody, F=Paul, G=Stefano, H=Stephanie, I=TBA, L=Felipe
        dj_columns = {
            "Henry": 3,
            "Woody": 4,
            "Paul": 5,
            "Stefano": 6,
            "Stephanie": 7,
            "Felipe": 11
        }
        tba_col = 8
        aag_couple_col = 10  # K
    else:
        # 2025: D=Henry, E=Woody, F=Paul, G=Stefano, H=Felipe, I=TBA, K=Stephanie
        dj_columns = {
            "Henry": 3,
            "Woody": 4,
            "Paul": 5,
            "Stefano": 6,
            "Felipe": 7,
            "Stephanie": 10
        }
        tba_col = 8
    
    # Count events for each DJ (rules in _matrix_cell_events).
    counts = {}
    for dj, col_idx in dj_columns.items():
        count = 0
        for row in all_values[1:]:  # Skip header
            if col_idx < len(row):
                couple = row[aag_couple_col] if aag_couple_col is not None and aag_couple_col < len(row) else ""
                count += _matrix_cell_events(row[col_idx], couple)
        counts[dj] = count
    
    # Count TBA (unassigned) bookings
    # TBA can be: "BOOKED", "BOOKED x 2", "AAG", "BOOKED, AAG", etc.
    tba_count = 0
    for row in all_values[1:]:
        if tba_col < len(row):
            cell_value = str(row[tba_col]).strip().upper()
            if not cell_value:
                continue
            
            added = 0
            # Count each BOOKED mention
            if "BOOKED X " in cell_value:
                # "BOOKED x 2" -> 2
                try:
                    num = int(cell_value.split("X")[1].strip().split()[0])
                    added = num
                except (IndexError, ValueError):
                    added = 1
            elif "BOOKED" in cell_value:
                added = 1
            
            # Add AAG if present (separate from BOOKED)
            if "AAG" in cell_value:
                if "BOOKED" not in cell_value:
                    added = 1  # Just AAG alone
                else:
                    added += 1  # AAG in addition to BOOKED
            
            if added > 0:
                tba_count += added
    
    counts["TBA"] = tba_count
    
    return counts


@st.cache_data(ttl=3600)
def get_upcoming_events(days_ahead=14):
    """Fetch upcoming events from FileMaker gig database."""
    filemaker_url = get_filemaker_url()
    if not filemaker_url:
        return []  # Skip if FileMaker URL not configured
    
    today = now_pacific()
    events = []
    
    # Query FileMaker for multiple days using the multi-day endpoint
    # Endpoint returns ±3 days (7 day window), step by 6 to ensure overlap
    for offset in range(0, days_ahead + 4, 6):  # +4 ensures we capture the end
        query_date = today + timedelta(days=offset)
        # Format date without leading zeros (works on all platforms)
        date_str = f"{query_date.month}/{query_date.day}/{query_date.year}"
        
        try:
            url = f"{filemaker_url}/availabilityMDjson.php?date={date_str}"
            response = requests.get(url, timeout=10)
            if response.status_code == 200:
                data = response.json()
                if isinstance(data, list):
                    events.extend(data)
        except Exception as e:
            st.warning(f"Could not fetch events for {date_str}: {e}")
    
    # Deduplicate and filter to date range
    seen = set()
    unique_events = []
    end_date = today + timedelta(days=days_ahead)
    
    for event in events:
        event_key = (event.get("event_date"), event.get("venue_name"), event.get("client_name"))
        if event_key not in seen:
            seen.add(event_key)
            # Parse event date and filter
            try:
                event_date = datetime.strptime(event.get("event_date", ""), "%Y-%m-%d")
                if today.date() <= event_date.date() <= end_date.date():
                    unique_events.append(event)
            except ValueError:
                pass
    
    # Sort by date
    unique_events.sort(key=lambda x: x.get("event_date", ""))
    return unique_events


def is_setup_event(event):
    """True when a gig-db feed record is a setup/rehearsal day (Event Type =
    Setup). Setups are real commitments (van + gear out) but not bookings, so
    they're labeled, not counted, in the Upcoming Events list."""
    return str(event.get("event_type", "")).strip().lower() == "setup"


@st.cache_data(ttl=3600)
def get_event_count(year):
    """True event count from the gig database for a year.

    One gig-db record = one event, so a co-DJ event counts ONCE here (unlike the
    per-DJ matrix tallies, where it's credited to each DJ). Setups are excluded
    (a setup isn't a booked event). Returns (events, setups), or (None, 0) if
    the feed can't be read.
    """
    filemaker_url = get_filemaker_url()
    if not filemaker_url:
        return None, 0
    try:
        resp = requests.get(f"{filemaker_url}/listviewjson.php?year={year}", timeout=10)
        if resp.status_code != 200:
            return None, 0
        records = resp.json()
        if not isinstance(records, list):
            return None, 0
    except Exception:
        return None, 0
    setups = sum(1 for r in records if is_setup_event(r))
    return len(records) - setups, setups


# =============================================================================
# DATA PROCESSING
# =============================================================================

def calculate_booking_pace(df):
    """Calculate current booking pace vs last year."""
    if "Day" not in df.columns:
        found = ", ".join(df.columns[:10])
        return None, None, None, f"Year Comparison missing 'Day' column. Found: {found}"

    today = now_pacific()

    # Get current year and last year - check both string and int column names
    current_year = today.year
    last_year = today.year - 1

    # Find the actual column names (might be int or string)
    current_col = None
    last_col = None
    for col in df.columns:
        if str(col) == str(current_year):
            current_col = col
        if str(col) == str(last_year):
            last_col = col
    
    if current_col is None:
        return None, None, None, f"Column '{current_year}' not found. Available: {list(df.columns)[:10]}"
    
    # Find today's row by matching the Day column
    # Sheet format: "mmm d" → "Feb 3" (no leading zero)
    # Use %-d for no leading zero on Mac/Linux
    try:
        today_month_day = today.strftime("%b %-d")  # "Feb 3"
    except ValueError:
        # Windows doesn't support %-d, fall back to manual
        today_month_day = today.strftime("%b %d").lstrip("0").replace(" 0", " ")
    
    # Find the most recent row that has data for the current year
    # (today's row might not be populated yet)
    best_row = None
    best_day = None
    
    for idx, row in df.iterrows():
        day_str = str(row.get("Day", "")).strip()
        current_val = row.get(current_col, "")
        
        # Skip rows without current year data
        # Empty cells may come back as "", None, or 0
        if current_val == "" or current_val is None or current_val == 0:
            continue
            
        try:
            # Parse the day string
            normalized = " ".join(day_str.split())
            parsed = datetime.strptime(f"{normalized} {today.year}", "%b %d %Y")
            
            # Only consider days up to today
            if parsed.date() <= today.date():
                best_row = row
                best_day = day_str
        except ValueError:
            continue
    
    today_row = best_row
    
    if today_row is None:
        sample_days = df["Day"].head(5).tolist() if "Day" in df.columns else []
        return None, None, None, f"No matching day found. Sample: {sample_days}"
    
    current_count = today_row.get(current_col, 0)
    last_year_count = today_row.get(last_col, 0) if last_col else 0
    
    # Handle empty or non-numeric values
    try:
        current_count = int(current_count) if current_count else 0
        last_year_count = int(last_year_count) if last_year_count else 0
    except (ValueError, TypeError):
        current_count = 0
        last_year_count = 0
    
    diff = current_count - last_year_count
    
    return current_count, last_year_count, diff, None


def create_booking_pace_chart(df, days=30):
    """Create a line chart comparing booking pace YoY for the last N days."""
    today = now_pacific()
    current_year = today.year
    last_year = current_year - 1
    
    # Find column names
    current_col = None
    last_col = None
    for col in df.columns:
        if str(col) == str(current_year):
            current_col = col
        if str(col) == str(last_year):
            last_col = col
    
    if current_col is None:
        return None
    
    # Build data for last N days
    chart_data = []
    
    for idx, row in df.iterrows():
        day_str = str(row.get("Day", "")).strip()
        current_val = row.get(current_col, "")
        last_val = row.get(last_col, "") if last_col else ""
        
        # Skip rows without current year data
        if current_val == "" or current_val is None or current_val == 0:
            continue
        
        try:
            normalized = " ".join(day_str.split())
            parsed = datetime.strptime(f"{normalized} {current_year}", "%b %d %Y")
            
            # Only include last N days up to today
            days_ago = (today.date() - parsed.date()).days
            if 0 <= days_ago <= days:
                chart_data.append({
                    "date": parsed,
                    "day_str": day_str,
                    str(current_year): int(current_val) if current_val else 0,
                    # None (not 0) when the cell is blank, so the line shows a
                    # gap instead of plunging to zero.
                    str(last_year): int(last_val) if str(last_val).strip() else None
                })
        except (ValueError, TypeError):
            continue
    
    if not chart_data:
        return None
    
    # Sort by date
    chart_data.sort(key=lambda x: x["date"])
    
    # Create Plotly figure
    fig = go.Figure()
    
    dates = [d["day_str"] for d in chart_data]
    current_values = [d[str(current_year)] for d in chart_data]
    last_values = [d[str(last_year)] for d in chart_data]
    
    # Current-year line (primary)
    fig.add_trace(go.Scatter(
        x=dates,
        y=current_values,
        mode='lines+markers',
        name=str(current_year),
        line=dict(color='#00D4AA', width=3),
        marker=dict(size=6)
    ))
    
    # 2025 line (comparison)
    fig.add_trace(go.Scatter(
        x=dates,
        y=last_values,
        mode='lines+markers',
        name=str(last_year),
        line=dict(color='#888888', width=2, dash='dot'),
        marker=dict(size=4)
    ))
    
    # Style the chart
    fig.update_layout(
        height=250,
        margin=dict(l=0, r=0, t=10, b=0),
        paper_bgcolor='rgba(0,0,0,0)',
        plot_bgcolor='rgba(0,0,0,0)',
        font=dict(color='#FFFFFF'),
        legend=dict(
            orientation="h",
            yanchor="bottom",
            y=1.02,
            xanchor="right",
            x=1
        ),
        xaxis=dict(
            showgrid=False,
            tickangle=-45,
            dtick=7  # Show every 7th label
        ),
        yaxis=dict(
            showgrid=True,
            gridcolor='rgba(255,255,255,0.1)'
        ),
        hovermode='x unified'
    )
    
    return fig


def create_booking_pace_chart_ytd(df):
    """Create a YTD line chart comparing booking pace YoY (weekly data points)."""
    today = now_pacific()
    current_year = today.year
    last_year = current_year - 1
    
    # Find column names
    current_col = None
    last_col = None
    for col in df.columns:
        if str(col) == str(current_year):
            current_col = col
        if str(col) == str(last_year):
            last_col = col
    
    if current_col is None:
        return None
    
    # Build weekly data points from Jan 1 to today
    chart_data = []
    
    for idx, row in df.iterrows():
        day_str = str(row.get("Day", "")).strip()
        current_val = row.get(current_col, "")
        last_val = row.get(last_col, "") if last_col else ""
        
        # Skip rows without current year data
        if current_val == "" or current_val is None or current_val == 0:
            continue
        
        try:
            normalized = " ".join(day_str.split())
            parsed = datetime.strptime(f"{normalized} {current_year}", "%b %d %Y")
            
            # Only include dates from Jan 1 to today
            if parsed.date() <= today.date():
                # Check if this is approximately a Monday (or first/last of visible range)
                is_monday = parsed.weekday() == 0
                is_first = parsed.month == 1 and parsed.day <= 3
                is_latest = (today.date() - parsed.date()).days <= 1
                
                if is_monday or is_first or is_latest:
                    chart_data.append({
                        "date": parsed,
                        "day_str": day_str,
                        str(current_year): int(current_val) if current_val else 0,
                        # None (not 0) when the cell is blank, so the line
                        # shows a gap instead of plunging to zero.
                        str(last_year): int(last_val) if str(last_val).strip() else None
                    })
        except (ValueError, TypeError):
            continue
    
    if not chart_data:
        return None
    
    # Sort by date
    chart_data.sort(key=lambda x: x["date"])
    
    # Create Plotly figure
    fig = go.Figure()
    
    dates = [d["day_str"] for d in chart_data]
    current_values = [d[str(current_year)] for d in chart_data]
    last_values = [d[str(last_year)] for d in chart_data]
    
    # Current year line
    fig.add_trace(go.Scatter(
        x=dates,
        y=current_values,
        mode='lines+markers',
        name=str(current_year),
        line=dict(color='#00D4AA', width=3),
        marker=dict(size=6)
    ))
    
    # Last year line
    fig.add_trace(go.Scatter(
        x=dates,
        y=last_values,
        mode='lines+markers',
        name=str(last_year),
        line=dict(color='#888888', width=2, dash='dot'),
        marker=dict(size=4)
    ))
    
    # Style the chart
    fig.update_layout(
        height=200,
        margin=dict(l=0, r=0, t=10, b=0),
        paper_bgcolor='rgba(0,0,0,0)',
        plot_bgcolor='rgba(0,0,0,0)',
        font=dict(color='#FFFFFF'),
        legend=dict(
            orientation="h",
            yanchor="bottom",
            y=1.02,
            xanchor="right",
            x=1
        ),
        xaxis=dict(
            showgrid=False,
            tickangle=-45
        ),
        yaxis=dict(
            showgrid=True,
            gridcolor='rgba(255,255,255,0.1)'
        ),
        hovermode='x unified'
    )
    
    return fig


REQUIRED_INQUIRY_COLUMNS = [
    "Event Date",
    "Inquiry Date",
    "Decision Date",
    "Resolution",
    "Venue (if known)",
    "Level of interaction",
    "Initial Contact",
]


def _check_required_columns(df, required, source):
    """Raise a clear error listing ALL missing columns, not just the first one hit."""
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise KeyError(f"{source} missing columns: {', '.join(missing)}")


def calculate_lead_metrics(df):
    """Calculate lead time and conversion metrics for EVENT_YEAR events."""
    if df is None or df.empty:
        return {}
    _check_required_columns(df, REQUIRED_INQUIRY_COLUMNS, "Inquiry Tracker")
    # Filter by Event Date (not Timestamp)
    df_year_events = df[df["Event Date"].apply(lambda v: _is_year(v, EVENT_YEAR))].copy()

    if df_year_events.empty:
        return {}
    
    # For conversion calculations, only use rows with BOTH Inquiry Date AND Decision Date
    df_with_dates = df_year_events[
        (df_year_events["Inquiry Date"].astype(str).str.strip() != "") &
        (df_year_events["Decision Date"].astype(str).str.strip() != "")
    ].copy()
    
    if df_with_dates.empty:
        return {}
    
    metrics = {}
    
    # DEBUG: Track filtering steps
    metrics["_debug"] = {
        "total_year_events": len(df_year_events),
        "with_both_dates": len(df_with_dates),
        "booked_before_filter": len(df_year_events[df_year_events["Resolution"] == "Booked"]),
        "booked_with_dates": len(df_with_dates[df_with_dates["Resolution"] == "Booked"]),
    }
    
    # Find booked events missing dates
    booked_year = df_year_events[df_year_events["Resolution"] == "Booked"]
    booked_missing_inquiry = booked_year[booked_year["Inquiry Date"].astype(str).str.strip() == ""]
    booked_missing_decision = booked_year[booked_year["Decision Date"].astype(str).str.strip() == ""]
    
    metrics["_debug"]["booked_missing_inquiry_date"] = len(booked_missing_inquiry)
    metrics["_debug"]["booked_missing_decision_date"] = len(booked_missing_decision)
    
    if len(booked_missing_inquiry) > 0:
        # Get event dates and venues of missing
        missing_info = []
        for _, row in booked_missing_inquiry.iterrows():
            missing_info.append(f"{row.get('Event Date', '?')} - {row.get('Venue (if known)', '?')[:30]}")
        metrics["_debug"]["missing_inquiry_details"] = missing_info[:10]  # Limit to 10
    
    if len(booked_missing_decision) > 0:
        missing_info = []
        for _, row in booked_missing_decision.iterrows():
            missing_info.append(f"{row.get('Event Date', '?')} - {row.get('Venue (if known)', '?')[:30]}")
        metrics["_debug"]["missing_decision_details"] = missing_info[:10]
    
    # Total counts by resolution (only rows with both dates)
    resolution_counts = df_with_dates["Resolution"].value_counts().to_dict()
    metrics["total_inquiries"] = len(df_with_dates)
    metrics["booked"] = resolution_counts.get("Booked", 0)
    metrics["didnt_book"] = resolution_counts.get("Didn't Book", 0)
    metrics["full"] = resolution_counts.get("Full", 0)
    metrics["cold"] = resolution_counts.get("Cold", 0)
    metrics["we_turn_down"] = resolution_counts.get("We turn down", 0)

    # Pre-dedup count of EVENT_YEAR cancellations (see get_inquiry_tracker_data).
    # Lets the UI show that total Booked passed through a higher peak.
    if "_canceled_predup" in df.columns and len(df) > 0:
        metrics["canceled_pre_dedup"] = int(df["_canceled_predup"].iloc[0])
        metrics["canceled_post_booking"] = int(df["_canceled_post_booking"].iloc[0])
        metrics["canceled_pre_booking"] = int(df["_canceled_pre_booking"].iloc[0])
    else:
        metrics["canceled_pre_dedup"] = 0
        metrics["canceled_post_booking"] = 0
        metrics["canceled_pre_booking"] = 0
    metrics["canceled"] = resolution_counts.get("Canceled", 0)
    
    # Conversion rate (simple)
    if metrics["total_inquiries"] > 0:
        metrics["conversion_rate_simple"] = metrics["booked"] / metrics["total_inquiries"] * 100
    else:
        metrics["conversion_rate_simple"] = 0
    
    # Conversion rate (adjusted) - excludes capacity constraints, cold ghosts
    # (never confirmed receipt of the initial email; see _is_cold_ghost), and
    # venue handoffs (not sales events; see _is_aag_handoff).
    ghost_mask = df_with_dates.apply(_is_cold_ghost, axis=1)
    cold_never_acknowledged = int(ghost_mask.sum())

    handoff_mask = df_with_dates.apply(_is_aag_handoff, axis=1)
    handoffs_with_dates = int(handoff_mask.sum())
    booked_handoffs = int((handoff_mask & (df_with_dates["Resolution"] == "Booked")).sum())

    adjusted_denominator = (metrics["total_inquiries"]
                           - metrics["full"]
                           - metrics["we_turn_down"]
                           - cold_never_acknowledged
                           - handoffs_with_dates)
    if adjusted_denominator > 0:
        metrics["conversion_rate"] = (metrics["booked"] - booked_handoffs) / adjusted_denominator * 100
    else:
        metrics["conversion_rate"] = 0

    # Store for display
    metrics["cold_never_acknowledged"] = cold_never_acknowledged
    
    # Lead time calculations (Event Date - Inquiry Date)
    lead_times_by_resolution = {}
    days_to_decision_by_resolution = {}
    
    for _, row in df_with_dates.iterrows():
        resolution = row["Resolution"]
        
        # Calculate lead time (Event Date - Inquiry Date)
        try:
            event_date = _parse_event_date(row["Event Date"])
            inquiry_date = pd.to_datetime(row["Inquiry Date"], errors="coerce")
            
            if pd.notna(event_date) and pd.notna(inquiry_date):
                lead_time_days = (event_date - inquiry_date).days
                if lead_time_days >= 0:  # Sanity check
                    if resolution not in lead_times_by_resolution:
                        lead_times_by_resolution[resolution] = []
                    lead_times_by_resolution[resolution].append(lead_time_days)
        except Exception:
            pass
        
        # Calculate days to decision (Decision Date - Inquiry Date)
        try:
            decision_date = pd.to_datetime(row["Decision Date"], errors="coerce")
            inquiry_date = pd.to_datetime(row["Inquiry Date"], errors="coerce")
            
            if pd.notna(decision_date) and pd.notna(inquiry_date):
                days_to_decision = (decision_date - inquiry_date).days
                if days_to_decision >= 0:
                    if resolution not in days_to_decision_by_resolution:
                        days_to_decision_by_resolution[resolution] = []
                    days_to_decision_by_resolution[resolution].append(days_to_decision)
        except Exception:
            pass
    
    # Calculate averages and medians
    metrics["lead_times"] = {}
    for resolution, times in lead_times_by_resolution.items():
        if times:
            avg_days = sum(times) / len(times)
            sorted_times = sorted(times)
            median_days = sorted_times[len(sorted_times) // 2]
            metrics["lead_times"][resolution] = {
                "avg_days": avg_days,
                "avg_months": avg_days / 30.44,
                "median_days": median_days,
                "median_months": median_days / 30.44,
                "count": len(times)
            }
    
    metrics["days_to_decision"] = {}
    for resolution, times in days_to_decision_by_resolution.items():
        if times:
            metrics["days_to_decision"][resolution] = {
                "avg_days": sum(times) / len(times),
                "median_days": sorted(times)[len(times) // 2],
                "count": len(times)
            }
    
    # Conversion by source
    # Exclude Full and Turn-away from denominator (capacity constraints, not sales failures).
    # Venue handoffs and cold ghosts excluded entirely, matching the headline rate.
    df_sales = df_with_dates[~handoff_mask & ~ghost_mask]
    source_counts = df_sales.groupby("Initial Contact")["Resolution"].value_counts().unstack(fill_value=0)
    metrics["by_source"] = {}
    for source in source_counts.index:
        row = source_counts.loc[source]
        booked = row.get("Booked", 0)
        full = row.get("Full", 0)
        turn_down = row.get("We turn down", 0)
        
        # Adjusted total excludes capacity constraints
        adjusted_total = row.sum() - full - turn_down
        
        if adjusted_total > 0:
            metrics["by_source"][source] = {
                "total": int(adjusted_total),
                "booked": int(booked),
                "conversion_rate": booked / adjusted_total * 100
            }
    
    # Level of interaction analysis
    # Exclude Full and Turn-away from denominator (capacity constraints, not sales failures).
    # Handoffs excluded (same reasoning as by-source).
    interaction_counts = df_sales.groupby("Level of interaction")["Resolution"].value_counts().unstack(fill_value=0)
    metrics["by_interaction"] = {}
    for interaction in interaction_counts.index:
        row = interaction_counts.loc[interaction]
        booked = row.get("Booked", 0)
        full = row.get("Full", 0)
        turn_down = row.get("We turn down", 0)
        
        # Adjusted total excludes capacity constraints
        adjusted_total = row.sum() - full - turn_down
        
        if adjusted_total > 0:
            metrics["by_interaction"][interaction] = {
                "total": int(adjusted_total),
                "booked": int(booked),
                "conversion_rate": booked / adjusted_total * 100
            }
    
    # House-DJ bookings (venue handoffs, not sales conversions). Same
    # definition as the exclusion used across all conversion metrics.
    event_handoff_mask = df_year_events.apply(_is_aag_handoff, axis=1)
    metrics["aag_house_bookings"] = int(
        (event_handoff_mask & (df_year_events["Resolution"] == "Booked")).sum()
    )
    
    return metrics


# =============================================================================
# LEAD-TIME / SURVIVAL METRICS
# =============================================================================

def _bucket_lead_time(days):
    """Map a lead-time-at-inquiry value (days) to a bucket label."""
    if days is None or pd.isna(days) or days < 0:
        return None
    if days < 90:
        return "<3 mo"
    if days < 180:
        return "3-6 mo"
    if days < 365:
        return "6-12 mo"
    return "12+ mo"


def _parse_event_date(value):
    """Inquiry Tracker's Event Date field uses several formats; try them in order."""
    s = str(value).strip()
    if not s:
        return pd.NaT
    for fmt in ["%m/%d/%y", "%m/%d/%Y", "%Y-%m-%d"]:
        try:
            return pd.to_datetime(s, format=fmt)
        except Exception:
            continue
    return pd.to_datetime(s, errors="coerce")


def _is_year(value, year):
    dt = _parse_event_date(value)
    return pd.notna(dt) and dt.year == year


# AAG venue-name match for legacy handoff detection. Tolerates the
# "Alled Arts Guild" misspelling present in the tracker.
_AAG_VENUE_RE = re.compile(r"all?i?ed\s+arts|aag", re.IGNORECASE)


def _is_aag_handoff(row) -> bool:
    """True if the row is a venue-routed handoff: the venue assigns us the
    event and the client never makes a hire/don't-hire decision. Not a sales
    event, so excluded from conversion metrics.

    Two ways to qualify:
    1. Initial Contact = "Venue - handoff" (form option added 2026-07-04).
    2. Legacy rows predating that option: Initial Contact = Venue AND the
       venue is Allied Arts Guild AND no client interaction.

    A venue-mediated sale (venue runs the whole conversation but the client
    can still decline — e.g. Little Hills, Domenico) is NOT a handoff and
    stays in the sales metrics, even at "Never acknowledged".
    """
    initial = str(row.get("Initial Contact", "")).strip().lower()
    if "venue" in initial and "handoff" in initial:
        return True
    if initial != "venue":
        return False
    interaction = str(row.get("Level of interaction", "")).strip().lower()
    if interaction != "never acknowledged":
        return False
    return bool(_AAG_VENUE_RE.search(str(row.get("Venue (if known)", ""))))


def _is_cold_ghost(row) -> bool:
    """Cold + never acknowledged: the couple never confirmed receipt of Paul's
    initial detailed email. No sales conversation ever started, so these are
    excluded from every conversion denominator (they're not a sales failure
    anyone can act on). Distinct from Cold after engagement, which counts."""
    return (
        str(row.get("Resolution", "")).strip().lower() == "cold"
        and str(row.get("Level of interaction", "")).strip().lower() == "never acknowledged"
    )


def _iter_dated_rows(df, event_year=None):
    """Yield dicts for SALES rows that have both Inquiry Date and Decision Date
    parsed. Venue handoffs and cold ghosts are filtered here so every consumer
    (buckets, survival curves, source velocity) shares one population."""
    for _, row in df.iterrows():
        if event_year is not None and not _is_year(row.get("Event Date", ""), event_year):
            continue
        if _is_aag_handoff(row) or _is_cold_ghost(row):
            continue
        inquiry_dt = pd.to_datetime(row.get("Inquiry Date"), errors="coerce")
        decision_dt = pd.to_datetime(row.get("Decision Date"), errors="coerce")
        if pd.isna(inquiry_dt) or pd.isna(decision_dt):
            continue
        event_dt = _parse_event_date(row.get("Event Date", ""))
        yield {
            "event_dt": event_dt,
            "inquiry_dt": inquiry_dt,
            "decision_dt": decision_dt,
            "resolution": str(row.get("Resolution", "")).strip(),
            "source": str(row.get("Initial Contact", "")).strip(),
        }


def calculate_lead_time_buckets(df, event_year=EVENT_YEAR):
    """Conversion rate and decision velocity per lead-time-at-inquiry bucket.
    AAG venue handoffs excluded — they're admin bookings, not sales events."""
    rows = []
    for r in _iter_dated_rows(df, event_year):
        if pd.isna(r["event_dt"]):
            continue
        lead_days = (r["event_dt"] - r["inquiry_dt"]).days
        if lead_days < 0:
            continue
        rows.append({
            "bucket": _bucket_lead_time(lead_days),
            "resolution": r["resolution"],
            "lead_days": lead_days,
            "decision_days": (r["decision_dt"] - r["inquiry_dt"]).days,
        })

    if not rows:
        return {}

    bdf = pd.DataFrame(rows)
    out = {}
    for bucket in LEAD_TIME_BUCKETS:
        sub = bdf[bdf["bucket"] == bucket]
        if sub.empty:
            continue
        eligible = sub[~sub["resolution"].isin(CAPACITY_RESOLUTIONS)]
        booked = int((sub["resolution"] == "Booked").sum())
        denom = len(eligible)
        decisions = sub["decision_days"].dropna()
        out[bucket] = {
            "count": len(sub),
            "booked": booked,
            "eligible": denom,
            "conversion_rate": (booked / denom * 100) if denom > 0 else 0.0,
            "median_days_to_decision": float(decisions.median()) if len(decisions) > 0 else 0.0,
            "avg_days_to_decision": float(decisions.mean()) if len(decisions) > 0 else 0.0,
            "by_resolution": sub["resolution"].value_counts().to_dict(),
        }
    return out


def calculate_days_to_decision_by_source(df, event_year=EVENT_YEAR, min_count=3):
    """Days-to-decision per Initial Contact source. Filters out sources with < min_count rows.
    AAG venue handoffs excluded — they'd dominate the 'Venue' source with admin-booking noise."""
    rows = []
    for r in _iter_dated_rows(df, event_year):
        days = (r["decision_dt"] - r["inquiry_dt"]).days
        if days < 0:
            continue
        rows.append({
            "source": r["source"] or "(blank)",
            "days": days,
            "resolution": r["resolution"],
        })

    if not rows:
        return {}

    sdf = pd.DataFrame(rows)
    out = {}
    for source, group in sdf.groupby("source"):
        if len(group) < min_count:
            continue
        booked = group[group["resolution"] == "Booked"]
        out[source] = {
            "count": int(len(group)),
            "booked_count": int(len(booked)),
            "median_days_all": float(group["days"].median()),
            "median_days_booked": float(booked["days"].median()) if len(booked) > 0 else None,
            "avg_days_booked": float(booked["days"].mean()) if len(booked) > 0 else None,
        }
    return out


def calculate_survival_curve(df, event_year=EVENT_YEAR, max_days=120):
    """
    For each eventual outcome (Booked, Lost), the cumulative % of that cohort
    that has decided by day N after inquiry. Plotted as 100% - this gives a
    "% still open" survival curve.
    """
    bookers = []
    losers = []
    for r in _iter_dated_rows(df, event_year):
        days = (r["decision_dt"] - r["inquiry_dt"]).days
        if days < 0:
            continue
        if r["resolution"] == "Booked":
            bookers.append(days)
        elif r["resolution"] in ("Didn't Book", "Cold"):
            losers.append(days)

    def cdf(days_list):
        if not days_list:
            return []
        sorted_days = sorted(days_list)
        n = len(sorted_days)
        out = []
        idx = 0
        for d in range(0, max_days + 1):
            while idx < n and sorted_days[idx] <= d:
                idx += 1
            out.append({
                "day": d,
                "pct_decided": idx / n * 100,
                "n_decided": idx,
                "n_total": n,
            })
        return out

    return {
        "Booked": cdf(bookers),
        "Lost": cdf(losers),
    }


def calculate_survival_curve_by_lead_time(df, event_year=EVENT_YEAR, max_days=120):
    """For each lead-time-at-inquiry bucket, the cumulative % of bookers in
    that bucket who have decided by day N. Used to set bucket-specific
    stale-lead thresholds — short-lead couples decide faster than long-lead
    ones, so a single global threshold mis-fits both ends.

    Only bookers are tracked; the lost cohort would add visual noise to what's
    primarily a "when can I stop chasing" question.
    """
    bookers_by_bucket: dict[str, list[int]] = {b: [] for b in LEAD_TIME_BUCKETS}
    for r in _iter_dated_rows(df, event_year):
        if r["resolution"] != "Booked":
            continue
        if pd.isna(r["event_dt"]):
            continue
        lead_days = (r["event_dt"] - r["inquiry_dt"]).days
        if lead_days < 0:
            continue
        bucket = _bucket_lead_time(lead_days)
        if bucket is None:
            continue
        decision_days = (r["decision_dt"] - r["inquiry_dt"]).days
        if decision_days < 0:
            continue
        bookers_by_bucket[bucket].append(decision_days)

    curves: dict[str, list[dict]] = {}
    for bucket, days_list in bookers_by_bucket.items():
        if not days_list:
            continue
        sorted_days = sorted(days_list)
        n = len(sorted_days)
        curve = []
        idx = 0
        for d in range(0, max_days + 1):
            while idx < n and sorted_days[idx] <= d:
                idx += 1
            curve.append({
                "day": d,
                "pct_decided": idx / n * 100,
                "n_decided": idx,
                "n_total": n,
            })
        curves[bucket] = curve

    return curves


# Capacity-status values from the Inquiry Tracker form. Encoded here so the
# transform doesn't need to query the form's allowed-value list at runtime.
FULL_REASON_TRUE_CAPACITY = "True Capacity"
FULL_REASON_ARTIFICIAL_CAP = "Artificial Cap (capacity known)"
FULL_REASON_AAG_HOLD = "Artificial Cap (holding for AAG)"


def calculate_full_reasons(df, event_year=EVENT_YEAR, full_reason_col="Capacity Status (if Full)"):
    """
    Break Resolution=Full rows into True Capacity vs Artificial Cap reasons,
    plus an opportunity-cost dollar estimate for the artificial-cap subset.

    The two Artificial Cap variants represent dates we declined to take rather
    than dates we couldn't take — capacity exists but we chose not to use it.
    Multiplying the artificial count by AVG_DEAL_SIZE gives a blunt
    "policy-driven misses" number for hire-vs-policy conversations.

    Returns {} if the source column is missing entirely (older form versions).
    """
    if full_reason_col not in df.columns:
        return {}

    full_rows = df[
        (df["Resolution"] == "Full")
        & df["Event Date"].apply(lambda v: _is_year(v, event_year))
    ]
    total_full = len(full_rows)
    if total_full == 0:
        return {
            "breakdown": {},
            "total_full": 0,
            "true_capacity_total": 0,
            "artificial_total": 0,
            "artificial_potential_revenue": 0,
            "unspecified_total": 0,
        }

    raw = full_rows[full_reason_col].astype(str).str.strip()
    nonblank = raw[raw != ""]
    breakdown = nonblank.value_counts().to_dict()

    artificial_total = sum(v for k, v in breakdown.items() if k.startswith("Artificial Cap"))
    return {
        "breakdown": breakdown,
        "total_full": total_full,
        "true_capacity_total": int(breakdown.get(FULL_REASON_TRUE_CAPACITY, 0)),
        "artificial_total": artificial_total,
        "artificial_potential_revenue": artificial_total * AVG_DEAL_SIZE,
        "unspecified_total": total_full - sum(breakdown.values()),
    }


# =============================================================================
# CHARTS FOR NEW METRICS
# =============================================================================

def create_lead_time_bucket_chart(buckets):
    """Bar chart of conversion rate by lead-time-at-inquiry bucket."""
    if not buckets:
        return None

    labels = [b for b in LEAD_TIME_BUCKETS if b in buckets]
    rates = [buckets[b]["conversion_rate"] for b in labels]
    counts = [buckets[b]["count"] for b in labels]

    fig = go.Figure()
    fig.add_trace(go.Bar(
        x=labels,
        y=rates,
        marker_color="#00D4AA",
        text=[f"{r:.0f}% (n={c})" for r, c in zip(rates, counts)],
        textposition="auto",
        hovertemplate="<b>%{x}</b><br>Conversion: %{y:.1f}%<extra></extra>",
    ))
    fig.update_layout(
        height=260,
        margin=dict(l=0, r=0, t=10, b=0),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color="#FFFFFF"),
        xaxis=dict(title="Lead time at inquiry"),
        yaxis=dict(
            title="Conversion rate",
            ticksuffix="%",
            showgrid=True,
            gridcolor="rgba(255,255,255,0.1)",
        ),
        showlegend=False,
    )
    return fig


def create_survival_curve_chart(curves):
    """Line chart of % still undecided vs days since inquiry, split by eventual outcome."""
    if not curves:
        return None

    fig = go.Figure()
    color_map = {"Booked": "#00D4AA", "Lost": "#FF6B6B"}

    for category, points in curves.items():
        if not points:
            continue
        days = [p["day"] for p in points]
        still_open = [100 - p["pct_decided"] for p in points]
        n_total = points[0]["n_total"]
        fig.add_trace(go.Scatter(
            x=days,
            y=still_open,
            mode="lines",
            name=f"{category} (n={n_total})",
            line=dict(color=color_map.get(category, "#888"), width=3),
            hovertemplate=(
                f"<b>{category}</b><br>Day %{{x}}: %{{y:.0f}}%% still open<extra></extra>"
            ),
        ))

    fig.update_layout(
        height=300,
        margin=dict(l=0, r=0, t=10, b=0),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color="#FFFFFF"),
        xaxis=dict(
            title="Days since inquiry",
            showgrid=True,
            gridcolor="rgba(255,255,255,0.1)",
        ),
        yaxis=dict(
            title="% still undecided",
            ticksuffix="%",
            showgrid=True,
            gridcolor="rgba(255,255,255,0.1)",
            range=[0, 100],
        ),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
        hovermode="x unified",
    )
    return fig


def create_survival_curve_by_lead_time_chart(curves):
    """Multi-line survival curve, one per lead-time-at-inquiry bucket.
    Y-axis = % of that bucket's bookers still undecided at day N."""
    if not curves:
        return None

    fig = go.Figure()
    color_map = {
        "<3 mo": "#FF6B6B",       # red — fastest decisions expected
        "3-6 mo": "#FFB347",      # orange
        "6-12 mo": "#4ECDC4",     # teal
        "12+ mo": "#7B68EE",      # purple — slowest decisions expected
    }

    for bucket in LEAD_TIME_BUCKETS:
        if bucket not in curves:
            continue
        points = curves[bucket]
        if not points:
            continue
        days = [p["day"] for p in points]
        still_open = [100 - p["pct_decided"] for p in points]
        n_total = points[0]["n_total"]
        fig.add_trace(go.Scatter(
            x=days,
            y=still_open,
            mode="lines",
            name=f"{bucket} (n={n_total})",
            line=dict(color=color_map.get(bucket, "#888"), width=3),
            hovertemplate=(
                f"<b>{bucket}</b><br>Day %{{x}}: %{{y:.0f}}%% still open<extra></extra>"
            ),
        ))

    fig.update_layout(
        height=320,
        margin=dict(l=0, r=0, t=10, b=0),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color="#FFFFFF"),
        xaxis=dict(
            title="Days since inquiry",
            showgrid=True,
            gridcolor="rgba(255,255,255,0.1)",
        ),
        yaxis=dict(
            title="% of bookers still undecided",
            ticksuffix="%",
            showgrid=True,
            gridcolor="rgba(255,255,255,0.1)",
            range=[0, 100],
        ),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
        hovermode="x unified",
    )
    return fig


def create_full_reason_chart(full_reasons):
    """Bar chart of Full reasons with artificial caps colored as opportunity cost.
    Pre-tracking ('unspecified') Full events are excluded from the chart."""
    if not full_reasons or not full_reasons.get("breakdown"):
        return None

    breakdown = full_reasons["breakdown"]
    order = [
        FULL_REASON_TRUE_CAPACITY,
        FULL_REASON_ARTIFICIAL_CAP,
        FULL_REASON_AAG_HOLD,
    ]
    labels = [k for k in order if k in breakdown]
    values = [breakdown[k] for k in labels]

    color_map = {
        FULL_REASON_TRUE_CAPACITY: "#888888",        # neutral — real capacity
        FULL_REASON_ARTIFICIAL_CAP: "#FFB347",       # opportunity cost
        FULL_REASON_AAG_HOLD: "#FF8C42",             # opportunity cost (slightly darker)
    }
    colors = [color_map[k] for k in labels]

    display_labels = [
        "True Capacity" if k == FULL_REASON_TRUE_CAPACITY
        else "Artificial Cap (known)" if k == FULL_REASON_ARTIFICIAL_CAP
        else "Artificial Cap (AAG hold)"
        for k in labels
    ]

    fig = go.Figure()
    fig.add_trace(go.Bar(
        x=display_labels,
        y=values,
        marker_color=colors,
        text=values,
        textposition="auto",
        cliponaxis=False,
        hovertemplate="<b>%{x}</b><br>%{y} events<extra></extra>",
    ))
    fig.update_layout(
        height=260,
        margin=dict(l=0, r=0, t=30, b=0),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color="#FFFFFF"),
        xaxis=dict(title="Reason"),
        yaxis=dict(
            title="Events",
            showgrid=True,
            gridcolor="rgba(255,255,255,0.1)",
        ),
        showlegend=False,
    )
    return fig


def get_dj_initials(dj_name):
    """Convert DJ full name to initials."""
    if not dj_name or dj_name == "Unassigned":
        return "TBA"
    
    name_lower = dj_name.lower()
    if "henry" in name_lower:
        return "HK"
    elif "woody" in name_lower:
        return "WM"
    elif "paul" in name_lower:
        return "PB"
    elif "stefano" in name_lower:
        return "SB"
    elif "felipe" in name_lower:
        return "FS"
    elif "stephanie" in name_lower:
        return "SD"
    return "??"


# =============================================================================
# DASHBOARD UI
# =============================================================================

def _years_back(d, n):
    """The same calendar day n years earlier (Feb 29 becomes Feb 28)."""
    try:
        return d.replace(year=d.year - n)
    except ValueError:
        return d.replace(year=d.year - n, day=28)


def create_sales_year_pace_chart(year, year_ahead, year_comparison):
    """Events booked for `year` and the two years before it, by date, with the
    earlier years shifted to line up on `year`'s calendar."""
    styles = {
        year: dict(color="#00D4AA", width=3),
        year - 1: dict(color="#888888", width=2, dash="dot"),
        year - 2: dict(color="#BBBBBB", width=1.5, dash="dot"),
    }
    fig = go.Figure()
    for y, line in styles.items():
        points = booking_pace_series(y, year_ahead, year_comparison, focus_year=year)
        if not points:
            continue
        xs, ys = zip(*points)
        fig.add_trace(go.Scatter(x=xs, y=ys, mode="lines", name=str(y), line=line,
                                 hovertemplate=f"{y}: %{{y}} booked<extra></extra>"))
    if not fig.data:
        return None
    fig.update_layout(
        height=280,
        margin=dict(l=0, r=0, t=10, b=0),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
        hovermode="x unified",
        xaxis=dict(tickformat="%b '%y", dtick="M2", showgrid=False),
        yaxis=dict(title="Events booked", gridcolor="rgba(128,128,128,0.2)"),
    )
    return fig


def render_glance(year):
    """How the sales year is going, against the same point in earlier years."""
    today = now_pacific().date()

    # Sections in display order; filled below in whatever order the numbers are worked out.
    sec_week, sec_year, sec_demand, sec_room, sec_detail = (st.container() for _ in range(5))
    with sec_week:
        render_upcoming_events()
        st.divider()

    ya = yc = None
    try:
        ya = get_year_ahead_data()
        yc = get_year_comparison_data()
    except Exception as e:
        st.warning(f"Could not load Booking Snapshots: {str(e)[:100]}")

    # Booking Snapshots fills in once a day; use the latest day that has a number.
    as_of, booked = today, None
    for back in range(8):
        as_of = today - timedelta(days=back)
        booked = booked_as_of(year, as_of, ya, yc)
        if booked is not None:
            break
    prev = booked_as_of(year - 1, _years_back(as_of, 1), ya, yc)
    prev2 = booked_as_of(year - 2, _years_back(as_of, 2), ya, yc)

    inquiry_df = None
    try:
        inquiry_df = get_inquiry_tracker_data()
    except Exception as e:
        st.warning(f"Could not load the Inquiry Tracker: {str(e)[:100]}")
    # Couples asking: from the filed sales mail when the Mac job ran in the last
    # few days (current to the day); otherwise from the tracker, counted to 60 days back.
    mail_df, mail_run = pd.DataFrame(), None
    try:
        mail_df, mail_run = get_mail_inquiries()
    except Exception:
        pass
    from_mail = mail_is_fresh(mail_run, today)
    if from_mail:
        cutoff = pd.Timestamp(today)
        asked = mail_couples_asking(mail_df, year, cutoff)
        asked_prev = mail_couples_asking(mail_df, year - 1, pd.Timestamp(_years_back(today, 1)))
    else:
        cutoff = pd.Timestamp(today - timedelta(days=INQUIRY_SETTLE_DAYS))
        asked = couples_asking(inquiry_df, year, cutoff)
        asked_prev = couples_asking(inquiry_df, year - 1, pd.Timestamp(_years_back(cutoff.date(), 1)))
        asked_since = couples_asking(inquiry_df, year, pd.Timestamp(today))["total"] - asked["total"]
    # Outcomes: from the cleaned tracker tab (shared rules, one row per inquiry) when
    # it is fresh; otherwise from the raw tracker.
    clean_df, clean_run = pd.DataFrame(), None
    try:
        clean_df, clean_run = get_clean_tracker()
    except Exception:
        pass
    from_clean = mail_is_fresh(clean_run, today)
    last_year = pd.Timestamp(_years_back(today, 1))
    if from_clean:
        why = clean_turnaways(clean_df, year, pd.Timestamp(today))
        turned, turned_prev = why["total"], clean_turnaways(clean_df, year - 1, last_year)["total"]
    else:
        turned = turnaways_as_of(inquiry_df, year, pd.Timestamp(today))
        turned_prev = turnaways_as_of(inquiry_df, year - 1, last_year)
        why = dict(turnaway_breakdown(inquiry_df, year, pd.Timestamp(today)), turned_down=0)

    sats = sats_run = None
    try:
        sat_df, sats_run = get_checker_saturdays()
        if mail_is_fresh(sats_run, today):
            sats = peak_saturdays(sat_df, year)
    except Exception:
        pass

    def vs(now, then):
        return f"{now - then:+d} vs {year - 1}" if now is not None and then is not None else None

    rate_fn = clean_booking_rate if from_clean else booking_rate_as_of
    source_df = clean_df if from_clean else inquiry_df
    rate = rate_fn(source_df, year, pd.Timestamp(today))
    rate_prev = rate_fn(source_df, year - 1, last_year)

    with sec_year:
        st.subheader(f"📈 How {year} is going")
        c1, _, _ = st.columns(3)
    with c1:
        st.metric(f"{year} events booked", booked if booked is not None else "–", delta=vs(booked, prev))
        parts = [f"Same day last year: {prev}." if prev is not None else None,
                 f"Two years ago: {prev2}." if prev2 is not None else None]
        st.caption(f"Events on the books for {year}, from the gig database's nightly count "
                   f"(as of {as_of:%b} {as_of.day}). " + " ".join(p for p in parts if p)
                   + " A just-cancelled event stays in this count until it's cleared from the gig database.")
    with sec_year:
        render_dj_counts(year, show_total=False, heading=False, caption=(
            "Each DJ's number comes from the Availability Matrix and includes AAG dates held "
            "with a couple's name, so they won't always add up to "
            + (f"the {booked} events booked above." if booked is not None else "the events booked above.")))
        chart = create_sales_year_pace_chart(year, ya, yc)
        if chart:
            st.markdown(f"**Events booked for {year}, against the two years before** (earlier years lined up by date)")
            st.plotly_chart(chart, use_container_width=True)
        st.divider()

    with sec_demand:
        st.subheader("🙋 Demand")
        c2, c5, c4 = st.columns(3)
    with c2:
        st.metric(f"Couples who asked about {year} weddings", asked["total"],
                  delta=vs(asked["total"], asked_prev["total"]))
        if from_mail:
            st.caption(
                f"Couples who have emailed us about a {year} wedding, counted each morning from Paul's "
                f"filed sales email (last counted {mail_run:%b} {mail_run.day}). {asked['open']} haven't "
                f"decided yet. Same date last year: {asked_prev['total']}."
            )
        else:
            stale = (f"The count from Paul's sales email was last updated {mail_run:%b} {mail_run.day}, "
                     "too long ago to use, so this comes from his Inquiry Tracker instead. "
                     if mail_run is not None else "From Paul's Inquiry Tracker. ")
            st.caption(
                f"{stale}Couples who had asked by {cutoff:%b} {cutoff.day}. Paul logs a couple in the tracker "
                f"when they decide, so the last {INQUIRY_SETTLE_DAYS} days are still filling in "
                f"({asked_since} logged since then). Same point last year: {asked_prev['total']}."
            )
    with c5:
        pct = lambda r: f"{r['rate']:.0%}" if r["rate"] is not None else "–"
        # from the rounded percentages, so 61% against 66% reads -5, not -4
        delta = (f"{round(rate['rate'] * 100) - round(rate_prev['rate'] * 100):+d} pts vs {year - 1}"
                 if rate["rate"] is not None and rate_prev["rate"] is not None else None)
        st.metric("Booking rate so far", pct(rate), delta=delta)
        undated = (f" {rate['undated']} couples with no date recorded aren't counted."
                   if rate["undated"] else "")
        left_out = ("Allied Arts Guild couples (the venue sends them to us), couples we turned away, "
                    "cancellations and non-wedding events aren't counted."
                    if from_clean else "Couples we turned away and cancellations aren't counted.")
        never = (f" {rate['never_replied']} couples who never answered us at all aren't counted either "
                 f"(last year at this point: {rate_prev.get('never_replied', 0)})."
                 if from_clean else "")
        st.caption(
            f"Of the {rate['decided']} couples who have given us an answer, {rate['booked']} booked. "
            f"Same point last year: {rate_prev['booked']} of {rate_prev['decided']}. From Paul's Inquiry "
            f"Tracker, where he records each couple's outcome. {left_out}{never}{undated}"
        )

    with sec_room:
        st.divider()
        st.subheader("🗓️ Room")
        c3, _, _ = st.columns(3)
    with c3:
        if sats:
            st.metric("Peak Saturdays full", f"{sats['full']} of {sats['total']}")
            held = sats["full_for_aag"]
            split = (f"{sats['full'] - held} with every DJ booked, {held} only because a date is held for "
                     f"Allied Arts Guild. " if held else "")
            one_held = (f" ({sats['one_spot_for_aag']} of them would have two without an Allied Arts Guild hold)"
                        if sats["one_spot_for_aag"] else "")
            st.caption(
                f"Saturdays from April to October with no spot left, as the DJ availability checker counts "
                f"them (counted {sats_run:%b} {sats_run.day}). {split}"
                f"{sats['one_spot']} more have one spot left{one_held}."
            )
    with c4:
        st.metric(f"Couples turned away ({year})", turned, delta=vs(turned, turned_prev), delta_color="off")
        if from_clean:
            st.caption(f"Couples we had to say no to, from Paul's Inquiry Tracker. Same point last year: "
                       f"{turned_prev}. The reasons are in the Room section below.")
        else:
            limits = why["unknown"] + why["aag"] + why["known"]
            chose = f" {why['turned_down']} we chose not to take." if why["turned_down"] else ""
            unmarked = f" {why['unmarked']} with no reason recorded." if why["unmarked"] else ""
            st.caption(
                f"Couples we had to say no to, from Paul's Inquiry Tracker. {why['true']} because every DJ "
                f"was booked. {limits} because of limits we set: {why['unknown']} while {year} DJ availability "
                f"wasn't known yet, {why['aag']} dates held for Allied Arts Guild couples, {why['known']} for other "
                f"reasons.{chose}{unmarked} Same point last year: {turned_prev}."
            )

    prev_cutoff = pd.Timestamp(_years_back(today, 1))
    mail_src = mail_df if from_mail else None
    clean_src = clean_df if from_clean else None
    now = outcomes_by_day(mail_src, clean_src, year, pd.Timestamp(today))
    then = outcomes_by_day(mail_src, clean_src, year - 1, prev_cutoff)
    pair = lambda a, b: "–" if a is None else f"{a} / {b}"
    measures = [("asked", "Asked"), ("open", "Still deciding"), ("booked", "Booked"),
                ("said_no", "Said no"), ("went_quiet", "Went quiet"), ("turned_away", "Turned away")]
    went = pd.DataFrame(
        # Still deciding: this year only (last year's couples have all decided by now)
        [[label] + [("–" if now[key][m] is None else str(now[key][m])) if m == "open"
                    else pair(now[key][m], then[key][m]) for m, _ in measures] for key, label in DAY_GROUPS],
        columns=["Wedding day"] + [f"{name} ({year})" if m == "open"
                                   else f"{name} ({year} / {year - 1})" for m, name in measures],
    ).set_index("Wedding day")
    with sec_detail:
        st.divider()
        st.subheader("🔍 Detail")
        st.caption("For when a number above looks odd.")
    with sec_room:
        if from_clean:
            reasons = turnaway_reasons_by_day(clean_df, year, pd.Timestamp(today))
            labels = [("true", "Every DJ was booked"),
                      ("unknown", f"Before the {year} DJ dates were in"),
                      ("aag", "Date held for Allied Arts Guild"),
                      ("known", "Another limit we set"),
                      ("turned_down", "We chose not to take it"),
                      ("unmarked", "No reason recorded")]
            rows = [(label, reasons[k]["peak_sat"], reasons[k]["other"], reasons[k]["peak_sat"] + reasons[k]["other"])
                    for k, label in labels if reasons[k]["peak_sat"] + reasons[k]["other"]]
            if rows:
                st.markdown(f"**Why we turned couples away:** {year} weddings")
                st.table(pd.DataFrame(rows, columns=["Reason", "Peak Saturdays", "Other days", "Total"]).set_index("Reason"))
                prev = turnaway_reasons_by_day(clean_df, year - 1, prev_cutoff)
                unmarked_prev = sum(prev["unmarked"].values())
                total_prev = sum(sum(v.values()) for v in prev.values())
                prev_note = (f" Last year at this point {unmarked_prev} of {total_prev} had no reason recorded "
                             "(the reason field started in January 2026), so the two years can't be compared by reason."
                             if total_prev and unmarked_prev * 2 > total_prev else "")
                st.caption(
                    "From the Capacity Status Paul records in his Inquiry Tracker. Only \"Every DJ was booked\" means we "
                    "had no room; the rest are limits we set or couples we chose not to take." + prev_note
                )

    with sec_detail:
        st.markdown(f"**Where the couples went:** {year} weddings, by the day of the wedding "
                    f"({year} / {year - 1} at this point)")
        st.table(went)
        notes = []
        if not from_mail:
            notes.append("Asked and Still deciding need the sales email count, which is out of date right now.")
        if not from_clean:
            notes.append("The outcome columns need the cleaned tracker tab, which is out of date right now.")
        st.caption(
            "Asked and Still deciding come from Paul's sales email; the rest from his Inquiry Tracker as each "
            "couple decides, so they don't add up to Asked (the gap is mostly couples still deciding). Still deciding is "
            f"{year} only: last year's couples have all answered by now. "
            "Said no: the couple told us no. Went quiet: they stopped answering. "
            "Allied Arts Guild couples and cancellations aren't counted, except in Turned away, which matches "
            "the card above. " + " ".join(notes)
        )

        st.markdown(f"**Where couples are asking:** {year} weddings by venue ({year} / {year - 1} at this point)")
        days = st.radio("Wedding day", ["All days", "Peak Saturdays", "Other days"], horizontal=True,
                        label_visibility="collapsed", key="venue_days")
        if from_mail:
            v = venue_demand(mail_df, year, pd.Timestamp(today), prev_cutoff, clean_df=clean_src,
                             days={"All days": "all", "Peak Saturdays": "peak_sat", "Other days": "other"}[days])
            years = f"{year} / {year - 1}"
            table = pd.DataFrame({
                "Venue": v["Venue"],
                f"Asked ({years})": [f"{a} / {b}" for a, b in zip(v["asked"], v["asked_prev"])],
                f"Booked ({years})": [f"{a} / {b}" if from_clean else "–" for a, b in zip(v["booked"], v["booked_prev"])],
            }).set_index("Venue")
            st.table(table)
            st.caption("Asked: the venue named in the subject line of Paul's sales email, or else in the couple's own "
                       "email. Booked: the venue in his Inquiry Tracker. Peak Saturdays are April to October. Some "
                       "couples write before they have a venue, most of them for Saturdays.")
        else:
            st.caption("Needs the sales email count, which is out of date right now.")


def render_upcoming_events():
    st.subheader("📅 Upcoming Events (Next 14 Days)")
    
    try:
        events = get_upcoming_events(14)
        
        if events:
            # Group by date
            events_by_date = {}
            for event in events:
                date = event.get("event_date", "Unknown")
                if date not in events_by_date:
                    events_by_date[date] = []
                events_by_date[date].append(event)
            
            # Display in columns
            cols = st.columns(min(len(events_by_date), 4))
            
            for idx, (date, day_events) in enumerate(sorted(events_by_date.items())):
                col_idx = idx % 4
                with cols[col_idx]:
                    # Format date
                    try:
                        dt = datetime.strptime(date, "%Y-%m-%d")
                        formatted_date = f"{dt.strftime('%a %b')} {dt.day}"  # "Sat Feb 3"
                    except ValueError:
                        formatted_date = date
                    
                    st.markdown(f"**{formatted_date}**")
                    
                    for event in day_events:
                        dj = event.get("assigned_dj", "TBA")
                        initials = get_dj_initials(dj)
                        venue = event.get("venue_name", "Unknown venue")
                        label = f"[{initials}] {venue}"
                        if is_setup_event(event):
                            label += " (Setup)"
                        st.markdown(label)
                    st.text("")  # Spacer
        else:
            st.info("No upcoming events found")
    except Exception as e:
        st.error(f"Could not load upcoming events: {e}")


def render_dj_counts(year, show_total=True, heading=True, caption=None):
    """Per-DJ counts from the Matrix; with show_total, the Gig DB event count above them."""
    if heading:
        st.subheader(f"🎧 Events Booked by DJ ({year})")
    else:
        st.markdown("**Events by DJ**")
    
    try:
        dj_counts = get_dj_booking_counts(year)
        
        if dj_counts:
            # Separate TBA from assigned DJs
            tba_count = dj_counts.pop("TBA", 0)
            assigned_total = sum(dj_counts.values())

            # True event count from the gig db (one record = one event, so a
            # co-DJ event counts once), excluding setups. Distinct from the
            # per-DJ tallies below, which are assignments and sum higher whenever
            # an event has more than one DJ.
            events, setups = get_event_count(year) if show_total else (None, 0)
            if events is not None:
                ev_label = f"Events ({year}){f' — {setups} setup(s) excluded' if setups else ''}"
                st.metric(ev_label, events)

            # Sort assigned DJs by count descending
            sorted_djs = sorted(dj_counts.items(), key=lambda x: -x[1])
            cols = st.columns(len(sorted_djs))
            for idx, (dj_name, count) in enumerate(sorted_djs):
                with cols[idx]:
                    st.metric(label=dj_name, value=count)

            if events is not None:
                st.caption(
                    f"Per-DJ numbers are assignments (a co-DJ event is credited to both DJs): "
                    f"{assigned_total} assignments across {events} events. "
                    f"Unassigned (TBA): {tba_count}."
                )
            else:
                st.caption(
                    caption or f"From the Matrix. A co-DJ event counts for both DJs. Unassigned (TBA): {tba_count}."
                )
        else:
            st.info("No booking data available")
    except Exception as e:
        st.error(f"Could not load DJ bookings: {str(e)[:100]}")


def render_study():
    """The 2026 sales study: pace, inquiries, conversion, decision curves, capacity."""
    # Pre-calculate metrics for use across sections
    inquiry_df = None
    metrics = {}
    try:
        inquiry_df = get_inquiry_tracker_data()
        metrics = calculate_lead_metrics(inquiry_df)
    except KeyError as e:
        st.warning(f"⚠️ {e}")
        if inquiry_df is not None:
            st.caption(f"Columns found: {', '.join(inquiry_df.columns[:15])}")
    except Exception as e:
        st.warning(f"Could not load inquiry data: {str(e)[:100]}")
    
    # Load year comparison data for pace metrics and chart
    yoy_df = None
    try:
        yoy_df = get_year_comparison_data()
    except Exception as e:
        pass  # Will show error in the booking pace section
    
    col1, col2 = st.columns(2)
    
    # Booking Pace — live 2026 event count from Inquiry Tracker (event-based).
    # Booking Snapshots is kept only for the historical 2025 comparison, since
    # 2025 events were not tracked in the inquiry form. Starting with the
    # 2027 vs 2026 comparison, this can switch entirely to Inquiry Tracker.
    with col1:
        st.subheader("📈 Booking Pace")
        try:
            current = metrics.get("booked") if metrics else None
            last_year = None
            if yoy_df is not None and not yoy_df.empty:
                _, last_year, _, _ = calculate_booking_pace(yoy_df)

            if current is None:
                st.info("No pace data available yet")
            else:
                diff = (current - last_year) if last_year is not None else None
                st.metric(
                    label=f"{EVENT_YEAR} Booked (as of today)",
                    value=current,
                    delta=f"{diff:+d} vs 2025" if diff else None,
                    delta_color="normal"
                )
                if last_year is not None:
                    st.caption(f"Same time 2025: {last_year}")
        except Exception as e:
            st.error(f"Could not load booking pace: {type(e).__name__}: {str(e)[:100]}")
    
    # Inquiries Summary
    with col2:
        st.subheader(f"📊 {EVENT_YEAR} Inquiries")
        if metrics:
            st.metric("Total Inquiries", metrics.get("total_inquiries", 0))
            st.caption("Rows with both Inquiry and Decision dates (older rows predate those fields)")

            sub_col1, sub_col2 = st.columns(2)
            with sub_col1:
                booked = metrics.get("booked", 0)
                canceled_post = metrics.get("canceled_post_booking", 0)
                canceled_pre = metrics.get("canceled_pre_booking", 0)
                st.metric("Booked", booked)
                caption_lines = []
                if canceled_post > 0:
                    caption_lines.append(
                        f"{canceled_post} canceled after booking (peak: {booked + canceled_post})"
                    )
                if canceled_pre > 0:
                    caption_lines.append(f"{canceled_pre} canceled before booking")
                if caption_lines:
                    st.caption(" • ".join(caption_lines))
                st.metric("Didn't Book", metrics.get("didnt_book", 0))
            with sub_col2:
                st.metric("Full/Turn-away", metrics.get("full", 0) + metrics.get("we_turn_down", 0))
                st.metric("Cold/Ghosted", metrics.get("cold", 0))
            
            # Debug section
            if metrics.get("_debug"):
                with st.expander("🔍 Debug: Filtering details"):
                    debug = metrics["_debug"]
                    
                    # Show dedup stats if available
                    if inquiry_df is not None and "_dedup_pre" in inquiry_df.columns:
                        pre = inquiry_df["_dedup_pre"].iloc[0] if len(inquiry_df) > 0 else "?"
                        post = inquiry_df["_dedup_post"].iloc[0] if len(inquiry_df) > 0 else "?"
                        removed = pre - post if isinstance(pre, int) and isinstance(post, int) else "?"
                        st.write(f"**Deduplication:** {pre} rows → {post} rows ({removed} duplicates removed)")
                        st.write("---")
                    
                    st.write(f"Total {EVENT_YEAR} events in tracker: {debug.get('total_year_events', '?')}")
                    st.write(f"Booked (before date filter): {debug.get('booked_before_filter', '?')}")
                    st.write(f"With both Inquiry+Decision dates: {debug.get('with_both_dates', '?')}")
                    st.write(f"Booked (after date filter): {debug.get('booked_with_dates', '?')}")
                    st.write("---")
                    st.write(f"Booked missing Inquiry Date: {debug.get('booked_missing_inquiry_date', 0)}")
                    if debug.get('missing_inquiry_details'):
                        for item in debug['missing_inquiry_details']:
                            st.text(f"  • {item}")
                    st.write(f"Booked missing Decision Date: {debug.get('booked_missing_decision_date', 0)}")
                    if debug.get('missing_decision_details'):
                        for item in debug['missing_decision_details']:
                            st.text(f"  • {item}")
        else:
            st.info("No inquiry data available")
    
    st.divider()
    
    render_dj_counts(EVENT_YEAR)

    st.divider()

    # ==========================================================================
    # WATCH — trends reviewed weekly
    # ==========================================================================

    st.header("📈 Watch")

    # ==========================================================================
    # WATCH: Booking Pace Charts
    # ==========================================================================
    
    # Booking Pace Charts
    try:
        if yoy_df is not None and not yoy_df.empty:
            chart_col1, chart_col2 = st.columns(2)
            
            with chart_col1:
                st.caption("**Year to Date (weekly)**")
                ytd_chart = create_booking_pace_chart_ytd(yoy_df)
                if ytd_chart:
                    st.plotly_chart(ytd_chart, use_container_width=True)
            
            with chart_col2:
                st.caption("**Last 30 Days (daily)**")
                daily_chart = create_booking_pace_chart(yoy_df, days=30)
                if daily_chart:
                    st.plotly_chart(daily_chart, use_container_width=True)
    except Exception as e:
        st.caption(f"Could not load pace charts: {str(e)[:50]}")
    
    st.divider()
    
    # ==========================================================================
    # WATCH: Conversion (all metrics)
    # ==========================================================================
    
    st.subheader("🎯 Conversion")
    
    if metrics:
        # Top row: Overall rate + by source
        conv_col1, conv_col2 = st.columns(2)
        
        with conv_col1:
            conversion = metrics.get("conversion_rate", 0)
            conversion_simple = metrics.get("conversion_rate_simple", 0)
            
            st.metric("Overall Conversion Rate", f"{conversion:.0f}%")
            st.caption(f"Excludes: Full, Turn-away, Cold (no response), venue handoffs")
            st.caption(f"Simple (all inquiries): {conversion_simple:.0f}%")
        
        with conv_col2:
            st.markdown("**By Lead Source:**")
            by_source = metrics.get("by_source", {})
            for source, data in sorted(by_source.items(), key=lambda x: -x[1]["conversion_rate"]):
                if data["total"] >= 3:  # Only show sources with meaningful volume
                    label = source.strip() or "(blank)"
                    st.text(f"{label[:20]}: {data['conversion_rate']:.0f}% ({data['booked']}/{data['total']})")
        
        # Bottom row: By interaction level
        st.markdown("**By Interaction Level:**")
        
        if metrics.get("by_interaction"):
            by_interaction = metrics.get("by_interaction", {})
            
            # Order by typical sales funnel (excluding "Never acknowledged" - those are AAG handoffs)
            interaction_order = [
                "Only acknowledged",
                "Meaningful email interaction",
                "Had phone call/video chat"
            ]
            
            # Find matching keys (case-insensitive partial match)
            matched_interactions = []
            for target in interaction_order:
                for actual_key in by_interaction.keys():
                    if target.lower() in actual_key.lower() or actual_key.lower() in target.lower():
                        matched_interactions.append((target, actual_key))
                        break
            
            if matched_interactions:
                # Add AAG column at the end
                cols = st.columns(len(matched_interactions) + 1)
                
                for idx, (label, actual_key) in enumerate(matched_interactions):
                    data = by_interaction[actual_key]
                    with cols[idx]:
                        short_label = label.replace("Meaningful email interaction", "Email exchange").replace("Had phone call/video chat", "Phone/video call")
                        st.metric(
                            label=short_label,
                            value=f"{data['conversion_rate']:.0f}%",
                            help=f"{data['booked']} booked / {data['total']} total"
                        )
                
                # AAG house DJ bookings (separate from sales funnel)
                with cols[-1]:
                    aag_count = metrics.get("aag_house_bookings", 0)
                    st.metric(
                        label="AAG (house DJ)",
                        value=aag_count,
                        help="Allied Arts Guild bookings via venue handoff"
                    )
    else:
        st.info("No conversion data available")
    
    st.divider()
    
    # ==========================================================================
    # WATCH: Lead Time Analysis
    # ==========================================================================
    
    st.subheader(f"⏱️ Lead Time Analysis ({EVENT_YEAR})")
    
    if metrics and metrics.get("lead_times"):
        col1, col2 = st.columns(2)
        
        with col1:
            st.markdown("**Lead Time by Outcome**")
            lead_times = metrics.get("lead_times", {})
            
            # Create a simple table
            lt_data = []
            for resolution, data in lead_times.items():
                lt_data.append({
                    "Outcome": resolution,
                    "Median": f"{data['median_months']:.1f} mo",
                    "Avg": f"{data['avg_months']:.1f} mo",
                    "Count": data["count"]
                })
            
            if lt_data:
                lt_df = pd.DataFrame(lt_data)
                lt_df = lt_df.sort_values("Count", ascending=False)
                st.dataframe(lt_df, hide_index=True, use_container_width=True)
        
        with col2:
            st.markdown("**Days to Decision by Outcome**")
            days_to_dec = metrics.get("days_to_decision", {})
            
            dtd_data = []
            for resolution, data in days_to_dec.items():
                dtd_data.append({
                    "Outcome": resolution,
                    "Avg Days": f"{data['avg_days']:.0f}",
                    "Median Days": f"{data['median_days']:.0f}",
                    "Count": data["count"]
                })
            
            if dtd_data:
                dtd_df = pd.DataFrame(dtd_data)
                dtd_df = dtd_df.sort_values("Count", ascending=False)
                st.dataframe(dtd_df, hide_index=True, use_container_width=True)
    else:
        st.info("Lead time data requires both Inquiry Date and Decision Date fields")

    # ==========================================================================
    # WATCH: Conversion by Lead Time at Inquiry
    # ==========================================================================

    st.divider()
    st.subheader(f"📅 Conversion by Lead Time at Inquiry ({EVENT_YEAR})")
    st.caption(
        "How far out a couple was from their event when they inquired vs. how often they "
        "booked and how fast they decided. Excludes Full / Turn-away from the denominator."
    )

    lead_buckets = {}
    if inquiry_df is not None and not inquiry_df.empty:
        try:
            lead_buckets = calculate_lead_time_buckets(inquiry_df)
        except Exception as e:
            st.caption(f"Bucket calc failed: {str(e)[:100]}")

    if lead_buckets:
        lt_col1, lt_col2 = st.columns([3, 2])

        with lt_col1:
            lt_chart = create_lead_time_bucket_chart(lead_buckets)
            if lt_chart:
                st.plotly_chart(lt_chart, use_container_width=True)

        with lt_col2:
            st.markdown("**Decision speed by bucket**")
            speed_rows = []
            for b in LEAD_TIME_BUCKETS:
                if b not in lead_buckets:
                    continue
                data = lead_buckets[b]
                speed_rows.append({
                    "Lead time": b,
                    "Median days": f"{data['median_days_to_decision']:.0f}",
                    "Booked / Eligible": f"{data['booked']}/{data['eligible']}",
                })
            if speed_rows:
                st.dataframe(
                    pd.DataFrame(speed_rows),
                    hide_index=True,
                    use_container_width=True,
                )
    else:
        st.info("No lead-time bucket data available")

    # ==========================================================================
    # WATCH: Days to Decision by Lead Source
    # ==========================================================================

    st.divider()
    st.subheader(f"🎯 Decision Velocity by Lead Source ({EVENT_YEAR})")
    st.caption(
        "How fast leads from each source actually decide. Sources with fewer than "
        "3 decisions are hidden."
    )

    source_dtd = {}
    if inquiry_df is not None and not inquiry_df.empty:
        try:
            source_dtd = calculate_days_to_decision_by_source(inquiry_df)
        except Exception as e:
            st.caption(f"Source calc failed: {str(e)[:100]}")

    if source_dtd:
        source_rows = []
        for source, data in source_dtd.items():
            source_rows.append({
                "Source": source[:30],
                "Median days (booked)": (
                    f"{data['median_days_booked']:.0f}"
                    if data["median_days_booked"] is not None else "—"
                ),
                "Median days (all)": f"{data['median_days_all']:.0f}",
                "Booked / Total": f"{data['booked_count']}/{data['count']}",
            })

        # Sort by booked-median ascending; sources with no bookings sink to the bottom
        def sort_key(r):
            v = r["Median days (booked)"]
            return float(v) if v != "—" else float("inf")

        source_rows.sort(key=sort_key)
        st.dataframe(
            pd.DataFrame(source_rows),
            hide_index=True,
            use_container_width=True,
        )
    else:
        st.info("No source data available")

    # ==========================================================================
    # REFERENCE & ACTION — consult when doing specific work
    # ==========================================================================

    st.divider()
    st.header("🗂️ Reference & Action")

    # ==========================================================================
    # REFERENCE: Survival / Decision Curve
    # ==========================================================================

    st.subheader(f"📉 Decision Curve ({EVENT_YEAR})")
    st.caption(
        "Of couples who eventually booked or were lost, what % were still undecided "
        "at day N. Booked drops fast; Lost takes longer."
    )

    survival = {}
    if inquiry_df is not None and not inquiry_df.empty:
        try:
            survival = calculate_survival_curve(inquiry_df)
        except Exception as e:
            st.caption(f"Survival calc failed: {str(e)[:100]}")

    if survival and (survival.get("Booked") or survival.get("Lost")):
        s_chart = create_survival_curve_chart(survival)
        if s_chart:
            st.plotly_chart(s_chart, use_container_width=True)
    else:
        st.info("No survival data available")

    # REFERENCE: Decision Curve faceted by lead-time-at-inquiry bucket.
    # Used for setting bucket-specific stale-lead thresholds in MailMaven.
    st.divider()
    st.subheader(f"📉 Decision Curve by Lead Time ({EVENT_YEAR} bookers)")
    st.caption(
        "Same survival curve, but split by how far out the couple was when "
        "they inquired. Short-lead couples decide faster than long-lead ones — "
        "so 'when can I stop chasing' should vary by bucket. Read the day where "
        "each curve flattens and use that as your stale-lead threshold for "
        "that bucket."
    )

    survival_by_lt = {}
    if inquiry_df is not None and not inquiry_df.empty:
        try:
            survival_by_lt = calculate_survival_curve_by_lead_time(inquiry_df)
        except Exception as e:
            st.caption(f"Faceted survival calc failed: {str(e)[:100]}")

    if survival_by_lt:
        slt_chart = create_survival_curve_by_lead_time_chart(survival_by_lt)
        if slt_chart:
            st.plotly_chart(slt_chart, use_container_width=True)
    else:
        st.info("No bucket-faceted survival data available")

    # ==========================================================================
    # REFERENCE: Capacity Reality (Full reasons)
    # ==========================================================================

    st.divider()
    st.subheader(f"🏗️ Capacity Reality ({EVENT_YEAR})")
    st.caption(
        "Splits Full events into True Capacity (we genuinely had no DJ available) "
        "vs Artificial Cap (we declined the date despite having capacity, including "
        "dates held for AAG). Artificial caps represent revenue we chose not to take."
    )

    full_reasons = {}
    if inquiry_df is not None and not inquiry_df.empty:
        try:
            full_reasons = calculate_full_reasons(inquiry_df)
        except Exception as e:
            st.caption(f"Capacity Reality calc failed: {str(e)[:100]}")

    if full_reasons and full_reasons.get("total_full", 0) > 0:
        cap_col1, cap_col2, cap_col3 = st.columns(3)
        with cap_col1:
            categorized = full_reasons["true_capacity_total"] + full_reasons["artificial_total"]
            st.metric(f"Categorized Full ({EVENT_YEAR})", categorized)
            unspec = full_reasons.get("unspecified_total", 0)
            if unspec > 0:
                st.caption(f"({unspec} additional Full rows predate the Capacity Status field)")
        with cap_col2:
            artificial = full_reasons["artificial_total"]
            true_cap = full_reasons["true_capacity_total"]
            st.metric("Artificial Cap", artificial)
            if artificial + true_cap > 0:
                share = artificial / (artificial + true_cap) * 100
                st.caption(f"{share:.0f}% of categorized Fulls are policy-driven")
        with cap_col3:
            st.metric(
                "Potential revenue declined",
                f"${full_reasons['artificial_potential_revenue']:,.0f}",
            )
            st.caption(f"= {artificial} × ${AVG_DEAL_SIZE:,} avg deal")

        cap_chart = create_full_reason_chart(full_reasons)
        if cap_chart:
            st.plotly_chart(cap_chart, use_container_width=True)
    else:
        st.info(f"No {EVENT_YEAR} Full events to analyze yet")


def main():
    st.set_page_config(
        page_title="Big Fun DJ Operations",
        page_icon="🎧",
        layout="wide",
    )
    
    st.title("🎧 Big Fun DJ Operations")
    st.caption(f"Last refreshed: {now_pacific().strftime('%B %d, %Y at %I:%M %p')}")
    
    # Add refresh button
    if st.button("🔄 Refresh Data"):
        st.cache_data.clear()
        st.rerun()

    with st.expander("⬇️ Export Data"):
        export_col1, export_col2 = st.columns(2)
        with export_col1:
            try:
                export_df = get_inquiry_tracker_data()
                st.download_button(
                    label="Inquiry Tracker (CSV)",
                    data=export_df.to_csv(index=False),
                    file_name=f"inquiry-tracker-{now_pacific().strftime('%Y-%m-%d')}.csv",
                    mime="text/csv",
                )
            except Exception as e:
                st.error(f"Could not load inquiry data: {str(e)[:80]}")
        with export_col2:
            try:
                export_yoy = get_year_comparison_data()
                st.download_button(
                    label="Booking Pace YoY (CSV)",
                    data=export_yoy.to_csv(index=False),
                    file_name=f"booking-pace-{now_pacific().strftime('%Y-%m-%d')}.csv",
                    mime="text/csv",
                )
            except Exception as e:
                st.error(f"Could not load booking data: {str(e)[:80]}")

    st.divider()
    
    year = sales_year(now_pacific().date())
    tab_now, tab_study = st.tabs([f"📌 {year} at a glance", f"📚 {EVENT_YEAR} sales study"])
    with tab_now:
        render_glance(year)
    with tab_study:
        render_study()

    # ==========================================================================
    # Footer
    # ==========================================================================

    st.divider()
    st.caption("Big Fun DJ Operations Dashboard • Data refreshes hourly • Click 🔄 to force refresh")


if __name__ == "__main__":
    main()
