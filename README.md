# Big Fun DJ Operations Dashboard

A read-only status board showing booking pace, lead metrics, and upcoming events for Big Fun DJ.

## What It Shows

Two tabs.

**Sales year at a glance** (the year being sold: next year from September 1, else this year)
- **Events booked**: against the same day one and two years earlier (Booking Snapshots, Year Ahead and Year Comparison tabs; the latest day with a number)
- **Couples who asked**: wedding inquiries for the year, asked by today, against the same date a year earlier, with how many are still deciding. Counted from the `Inquiries (mail)` tab of Booking Snapshots, which `inquiry_mail_count.py` (dj-availability-checker, on Paul's Mac) rewrites each morning from his filed sales mail. If that tab is more than 3 days old, the card falls back to the Inquiry Tracker counted up to 60 days ago (the tracker logs a couple when they decide: 73% within 30 days of asking, 82% within 60, 92% within 90). Split by Saturday, Friday or Sunday, Monday to Thursday, and April to July
- **Peak Saturdays full**: April to October, from the Matrix's NO SPOTS column, with the count down to one spot (1 SPOT column) underneath
- **Booking rate so far**: of the wedding couples who have decided by today, how many booked, against the same point a year earlier. From the `Tracker (clean)` tab of Booking Snapshots (the Inquiry Tracker with the shared rules from the checker's `dj_core` applied, rewritten each morning with the mail tab): Allied Arts Guild couples, turn-aways, cancellations and non-weddings left out; a blank Decision Date is the day Paul logged the row. Falls back to the raw tracker if the tab is more than 3 days old
- **Couples turned away**: Full or We turn down by decision date, against the same point a year earlier, from the same tab (one row per couple; two couples on one date count twice). The caption splits them by Capacity Status: true capacity vs our own limits (capacity unknown, holding for AAG, capacity known), turned down by choice, and unmarked (rows logged before the field existed have none, so last year can't be split)
- **Where couples are asking**: wedding couples who asked by today, by venue (from the mail tab's venue, spellings merged), top ten plus the rest and those with no venue, against the same date a year earlier
- **Pace chart**: the year and the two before it, lined up by date
- **Upcoming Events**: next 14 days from the FileMaker gig database
- **Events Booked by DJ**: per-DJ counts from the Matrix

**Sales study** (`EVENT_YEAR`, 2026)
- **Booking Pace**, **Inquiries Summary**, **Conversion** (capacity outcomes, cold ghosts and venue handoffs excluded), **Lead Time Analysis**, **Conversion by Lead Time at Inquiry**, **Decision Velocity by Lead Source**, **Decision Curves**, **Capacity Reality**, and **Events Booked by DJ** for that year

The venue-tier tables and action lists were removed 2026-12-12: they read the retired Airtable base.

## Data Sources

| Source | What It Provides |
|--------|------------------|
| Booking Snapshots Sheet | Booking pace by day (Year Ahead, Year Comparison); couples who asked (Inquiries (mail), written by the Mac job) |
| Inquiry Tracker Sheet | Lead metrics, conversion, lead time |
| FileMaker Gig Database | Upcoming events with venue/DJ details |
| Availability Matrix Sheet | Per-DJ counts, NO SPOTS / 1 SPOT dates |

## Local Development

### Prerequisites
- Python 3.9+
- Google Cloud service account with Sheets API access
- `your-credentials.json` in project root

### Setup

```bash
# Clone the repo
git clone https://github.com/YOUR_USERNAME/bigfun-dashboard.git
cd bigfun-dashboard

# Create virtual environment (optional but recommended)
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt

# Add your credentials file
cp /path/to/your-credentials.json ./your-credentials.json

# Run locally
streamlit run dashboard.py
```

Open http://localhost:8501 in your browser.

## Streamlit Cloud Deployment

1. **Push to GitHub**
   ```bash
   git init
   git add .
   git commit -m "Initial dashboard"
   git remote add origin https://github.com/YOUR_USERNAME/bigfun-dashboard.git
   git push -u origin main
   ```

2. **Deploy on Streamlit Cloud**
   - Go to [share.streamlit.io](https://share.streamlit.io)
   - Click "New app"
   - Select your repo → `dashboard.py`
   - Click "Deploy"

3. **Add Secrets**
   - In Streamlit Cloud, go to your app → Settings → Secrets
   - Paste the contents of your service account JSON in TOML format:
   
   ```toml
   [gcp_service_account]
   type = "service_account"
   project_id = "your-project-id"
   private_key_id = "abc123..."
   private_key = "-----BEGIN PRIVATE KEY-----\n...\n-----END PRIVATE KEY-----\n"
   client_email = "your-service-account@your-project.iam.gserviceaccount.com"
   client_id = "123456789"
   auth_uri = "https://accounts.google.com/o/oauth2/auth"
   token_uri = "https://oauth2.googleapis.com/token"
   auth_provider_x509_cert_url = "https://www.googleapis.com/oauth2/v1/certs"
   client_x509_cert_url = "https://www.googleapis.com/robot/v1/metadata/x509/..."
   ```

## Configuration

Sheet IDs are configured at the top of `dashboard.py`:

```python
BOOKING_SNAPSHOTS_SHEET_ID = "1JV5S1hbtYcXhVoeqsYVw_nhUvRoOlSBt5BYZ0ffxFkU"
INQUIRY_TRACKER_SHEET_ID = "1ng-OytB9LJ8Fmfazju4cfFJRRa6bqfRIZA8GYEWhJRs"
```

## Caching

Data is cached for 1 hour to reduce API calls. Click the 🔄 button to force a refresh.

## Future Enhancements

- [ ] Fully booked dates list
- [ ] Auto-refresh on timer
- [ ] Mobile-optimized layout

---

## IG Tag Puller (sibling tool)

Standalone script that pulls Instagram posts where @bigfundj is tagged and upserts them into the Airtable `IG Tags` table, matching each tagging account against the Vendors table. Lives in `ig_tag_puller.py`. Runs daily via GitHub Actions (`.github/workflows/ig-tags-daily.yml`).

**Why it lives here:** reuses the Airtable patterns already in `dashboard.py`. Not part of the Streamlit app, runs as a scheduled job.

### One-time Meta setup

Follow [META_SETUP.md](META_SETUP.md). Produces four credentials:
- `META_APP_ID`
- `META_APP_SECRET`
- `IG_BUSINESS_ACCOUNT_ID`
- `IG_PAGE_ACCESS_TOKEN`

### Local testing

Save the four Meta credentials to `~/.meta-tokens.env` (one `KEY=value` per line), and your Airtable PAT to `~/.airtable-pat`. Then:

```bash
python ig_tag_puller.py
```

The script prints how many tags it pulled, how many were created vs refreshed, and lists handles that didn't match a vendor (your queue to review).

### GitHub Actions setup

After local testing works, wire up GitHub Secrets:

1. Repo on GitHub → Settings → Secrets and variables → Actions
2. Add five repository secrets, names matching the env vars above plus `AIRTABLE_PAT`
3. The workflow at `.github/workflows/ig-tags-daily.yml` runs daily at 14:00 UTC (~7am PT)
4. Manually trigger from the Actions tab the first time to verify it works end-to-end

### Token expiration

Long-lived Page Access Tokens last ~60 days. When the script starts failing with auth errors, repeat steps 4-5 of `META_SETUP.md` to get a fresh token, then update the `IG_PAGE_ACCESS_TOKEN` GitHub Secret. No code changes needed.

---

*Part of the Big Fun DJ automation suite*
