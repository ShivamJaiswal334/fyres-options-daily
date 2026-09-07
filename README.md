# FYERS Daily Market Data Pipeline

Collects **1-minute market data** from the FYERS API every trading day and
keeps a growing per-year history on Google Drive, with a copy of each day's
files sent to Telegram. Three data types are collected:

- **Options** — OHLC + Volume + Open Interest for **NIFTY**, **BANKNIFTY**,
  **SENSEX**, across every expiry actively trading that day. Saved split by
  exchange (NSE and BSE).
- **Futures** — the three nearest monthly index-futures contracts
  (near / next / far) for all three indexes.
- **Spot** — the underlying index level for all three indexes.

The whole thing runs unattended from GitHub Actions: authenticate → collect →
append to Google Drive → send to Telegram.

---

## Pipeline at a glance

```
login.py                 get a fresh daily FYERS token
   │
production_collector.py  collect options + futures + spot -> data/date=YYYY-MM-DD/
   │
drive_sync.py            append each file into the per-year "source of truth" on Drive
   │
send_to_telegram.py      send the day's files to Telegram, each captioned
```

On GitHub Actions, `.github/workflows/daily.yml` runs all four in order,
Mon-Fri after the market close.

---

## Daily local outputs

One directory per trading date under `data/`:

```
data/date=YYYY-MM-DD/
    options_nse.parquet     NIFTY + BANKNIFTY options
    options_bse.parquet     SENSEX options
    futures.parquet         all three indexes, near/next/far
    spot_Nifty 50.csv       NIFTY spot
    spot_Nifty Bank.csv     BANKNIFTY spot
    spot_Sensex.csv         SENSEX spot
```

These are the raw daily files. `drive_sync.py` appends them into the per-year
files on Drive.

---

## Google Drive layout (the history)

`drive_sync.py` maintains one **per-year "source of truth" file** per data
type, matching the existing historical archive:

| Drive folder   | File(s)                                                        | Fed by |
|----------------|----------------------------------------------------------------|--------|
| `Options Data` | `NSE_INDEX_OPTIONS_<year>.parquet`, `BSE_INDEX_OPTIONS_<year>.parquet` | `options_nse.parquet`, `options_bse.parquet` |
| `Futures Data` | `INDEX_FUTURES_<year>.parquet`                                 | `futures.parquet` |
| `Spot Data`    | `Nifty 50.csv`, `Nifty Bank.csv`, `Sensex.csv` (cumulative)    | the three spot CSVs |
| `Archive`      | dated copies of every raw daily file (optional)                | all of the above |

Each per-year file has a hidden `.<name>.dates.json` sidecar listing the dates
already ingested. This makes appends **idempotent**: re-running a day is
skipped, and duplicate rows are dropped on natural keys even if the sidecar is
lost.

Full Drive/GitHub setup is in **[DRIVE_SETUP.md](DRIVE_SETUP.md)**.

---

## Quick start (local)

```powershell
# 1. Install
pip install -r requirements.txt

# 2. Configure credentials (see the table below), in a local .env
#    Never commit .env or fyers_access_token.json.

# 3. Authenticate (daily — FYERS tokens last one trading day)
python login.py

# 4. Collect today's options + futures + spot
python production_collector.py

# 5. Append to Google Drive (needs drive_config.py + OAuth set up;
#    opens a browser once, then reuses the cached token — see DRIVE_SETUP.md)
python drive_sync.py

# 6. Send the day's files to Telegram
python send_to_telegram.py
```

Steps 4-6 each accept `--date YYYY-MM-DD` for a specific day.

---

## Credentials

Set these in a local `.env` (for local runs) and as **GitHub secrets** (for the
scheduled workflow). See [DRIVE_SETUP.md](DRIVE_SETUP.md) for the full secret
list and how to add them.

### FYERS (used by `login.py`)

| Variable | What it is |
|----------|-----------|
| `FY_ID` | Your FYERS client ID |
| `APP_ID_TYPE` | Login app type (normally `2`) |
| `PIN` | Your 4-digit FYERS PIN |
| `APP_ID` | API app ID |
| `APP_TYPE` | API app type (normally `100`) |
| `APP_SECRET` | API app secret |
| `REDIRECT_URI` | Must match the app config exactly |
| `TOTP_SECRET` | Base32 secret behind your 2FA QR code (the raw secret, not the 6-digit code) — this is what makes login unattended |
| `TOKEN_FILE` | Where to save the token (optional; defaults to `./fyers_access_token.json`) |

### Google Drive (used by `drive_sync.py`)

Drive auth prefers **OAuth user credentials** (you log in once; a refresh
token is cached and reused unattended). This is required on a **personal
Gmail** because a service account has no storage quota there and cannot
create files. A service-account key is still accepted as a fallback (e.g.
for Google Workspace Shared Drives). See [DRIVE_SETUP.md](DRIVE_SETUP.md).

| Variable | What it is |
|----------|-----------|
| `GOOGLE_OAUTH_CLIENT_SECRET_JSON` | (OAuth) The Desktop OAuth client JSON. Contents or a file path. Locally you can instead just drop the file at `client_secret.json`. |
| `GOOGLE_OAUTH_TOKEN_JSON` | (OAuth, CI only) The cached token created by the first local login. Paste its contents as a GitHub secret so Actions runs unattended (no browser in CI). |
| `GOOGLE_SERVICE_ACCOUNT_JSON` | (Fallback) The service-account key JSON. Only works for editing files that already exist, or for Shared Drives. Not usable to create files on a personal Gmail. |

Auth precedence in `drive_client.py`:
`OAuth token env → OAuth token file → OAuth client-secret browser flow → service account`.

### Telegram (used by `send_to_telegram.py`)

| Variable | What it is |
|----------|-----------|
| `TELEGRAM_BOT_TOKEN` | Telegram bot token |
| `TELEGRAM_CHAT_ID` | Chat ID to send files to |

---

## What each file does

### Run these

| File | What it does | When |
|------|--------------|------|
| `login.py` | Authenticates with FYERS via TOTP, saves the daily access token. | Every day, first |
| `production_collector.py` | Collects options + futures + spot for the date range and writes the per-day files. | Every day |
| `drive_sync.py` | Appends the per-day files into the per-year files on Google Drive (idempotent, atomic, archived). | Every day |
| `send_to_telegram.py` | Sends the day's files to Telegram, each captioned with date and contents. | Every day |

### Collectors (imported by `production_collector.py`)

| File | Role |
|------|------|
| `futures_collector.py` | Downloads 1-min futures candles for the resolved contracts. |
| `futures_symbols.py` | Resolves the near/next/far monthly futures per index from the FYERS symbol master, mapping them to the historical `NIFTY-I/-II/-III.NFO` continuous tickers. |
| `spot_collector.py` | Downloads 1-min index (spot) candles, one CSV per index. |
| `fyers_common.py` | Shared FYERS client, retry/no-data policy, IST candle conversion, and atomic parquet/CSV writers used by every collector. |

### Drive layer

| File | Role |
|------|------|
| `drive_config.py` | **Edit this once.** All Drive settings in one place: folder IDs, per-year file names, dedup keys, service-account env var. |
| `drive_client.py` | Thin Google Drive API wrapper (find / download / upload / atomic replace). |

### Config & support

| File | Role |
|------|------|
| `config.py` | Index symbols, strike count, retry settings, paths, and all schemas (options 13-col, futures 12-col, spot 6-col), plus per-day output filenames. |
| `nse_holidays.py` | NSE F&O holiday calendar. **Update each year.** |
| `fyers_auto_auth.py` | Authentication implementation used by `login.py`. |
| `.github/workflows/daily.yml` | Scheduled GitHub Actions workflow running the full chain. |
| `DRIVE_SETUP.md` | Step-by-step free setup for the Drive service account and GitHub secrets. |

---

## Schemas

### Options (`options_nse.parquet`, `options_bse.parquet`)

`Ticker, Date, Time, Open, High, Low, Close, Volume, OpenInterest, Underlying,
Expiry, Strike, OptionType`

NSE file = NIFTY + BANKNIFTY. BSE file = SENSEX. (The append target on Drive is
the "enriched" per-year file; if it carries extra columns, the daily rows are
conformed to match on first append.)

### Futures (`futures.parquet`)

`Ticker, Date, Time, Open, High, Low, Close, Volume, OpenInterest, SourceFile,
Underlying, ContractSeries`

- `Ticker` uses the historical continuous convention: `NIFTY-I.NFO`,
  `NIFTY-II.NFO`, `NIFTY-III.NFO` (and BANKNIFTY, SENSEX).
- `ContractSeries` is `I` / `II` / `III` (near / next / far).
- `SourceFile` is `fyers_daily_extraction` for live-collected rows.

### Spot (`Nifty 50.csv`, `Nifty Bank.csv`, `Sensex.csv`)

`timestamp, Open, High, Low, Close, Volume`

`timestamp` is a full IST datetime so rows stay unique across days in the
cumulative history. No open interest (an index has none).

---

## `production_collector.py` options

```powershell
# Today (default), all three indexes, all active expiries
python production_collector.py

# One specific day
python production_collector.py --date 2026-08-26

# A date range
python production_collector.py --start-date 2026-08-24 --end-date 2026-08-26

# One or more specific indexes
python production_collector.py --underlying NIFTY --underlying BANKNIFTY

# Write elsewhere / use a specific token file
python production_collector.py --date 2026-08-26 --data-dir .\scratch
python production_collector.py --token-file .\fyers_access_token.json
```

Re-running a day is safe. Options are skipped if both split files already exist
and validate; futures/spot skip on their own existing files.

---

## Scheduling on GitHub Actions

`.github/workflows/daily.yml` runs Mon-Fri at **16:30 IST** (`0 11 * * 1-5`
UTC), one hour after the 15:30 IST close so FYERS has finalized the day's
candles. It also has a manual **Run workflow** button (Actions tab) with an
optional date input for backfills.

The workflow: install deps → `login.py` → `production_collector.py` →
`drive_sync.py` → `send_to_telegram.py`. Telegram and log upload run even if an
earlier step fails, so you still get whatever was collected. All credentials
come from repo secrets (see [DRIVE_SETUP.md](DRIVE_SETUP.md)).

To run it locally on a schedule instead, use Windows Task Scheduler with the
four commands from Quick start, and set "Start in" to the project directory so
`data/` and `logs/` resolve correctly.

---

## How collection works

```
python login.py
  .env / secrets
    -> send_login_otp -> verify_otp (TOTP) -> verify_pin
    -> token (OAuth auth_code) -> validate-authcode -> access token
  -> fyers_access_token.json

python production_collector.py
  load token, warn if not issued today
  for each date in range:
      skip weekends and NSE holidays (nse_holidays.py)
      OPTIONS  for NIFTY, BANKNIFTY, SENSEX:
          optionchain(timestamp="")     -> expiry list (keep within 5 weeks)
          optionchain(timestamp=epoch)  -> each expiry's contracts
          history()                     -> 1-min candles per contract
          validate -> save split by exchange (NSE / BSE)
      FUTURES  resolve near/next/far from symbol master, history() per contract
      SPOT     history() per index
      each data type is isolated: one failing type does not stop the others
```

**Safety properties**

- **Idempotent** — a date already collected/ingested is skipped.
- **Atomic writes** — data lands in a temp file, is read back and verified, then
  renamed (locally) or replaced by file id (on Drive). An interrupted run cannot
  leave a half-written or corrupt file; the last-good file on Drive is never
  destroyed until the new one is verified.
- **Never fabricates candles** — minutes FYERS does not return stay missing.
- **Retries only real faults** — a definitive "no trades" (`s='no_data'`) is not
  retried.
- **Failures are isolated** — one bad contract, index, or data type is logged and
  counted, not fatal. SENSEX failures never abort the NSE data.

---

## Reading the run summary

The collector prints a per-type summary:

```
OPTIONS  found=738 data=415 no_trades=318 failed=5 rows=...
FUTURES  found=9 data=9 no_trades=0 failed=0 rows=...
SPOT     indexes_with_data=3 failed=0 rows=...
```

| Field | Meaning | Action |
|-------|---------|--------|
| `data` | Contracts with candles saved | None |
| `no_trades` | FYERS returned `s='no_data'` — the contract exists but never traded | None — expected, often large for far-from-ATM/far-dated strikes |
| `failed` | A real error (network, auth, unexpected response) | Investigate |

Only `failed` matters. A large `no_trades` count is normal and tracks liquidity.

---

## Known FYERS API behaviour

- **One expiry per option-chain call.** `optionchain` returns a single expiry's
  contracts; the collector calls it once per expiry.
- **Expiry is selected by epoch, not date string.** The `timestamp` parameter is
  the epoch straight from `expiryData` (e.g. `1788257400`).
- **Past expiries can't be backfilled.** Once contracts expire they disappear
  from the chain (`code -99 Bad request`), so collect each day while its
  contracts are still listed. Hard API limitation.
- **Dead strikes return `s='no_data'`** with a blank message — treated as
  terminal so no retries/backoff are wasted.
- **Futures symbols come from the FYERS symbol master** (`public.fyers.in`,
  streamed to disk). The expiry epoch sits in the cell before the symbol; the
  resolver anchors on that and maps the three nearest months to I/II/III.

---

## Troubleshooting

| Symptom | Cause | Fix |
|---------|-------|-----|
| `Token file not found` / `Token saved on <date>` warning | Not logged in, or stale token | `python login.py` |
| Auth errors on every contract | Expired token | `python login.py` |
| `CERTIFICATE_VERIFY_FAILED` | Corporate proxy intercepting TLS | Already handled: FYERS endpoints skip verification |
| `code -99 Bad request` on option chain | Collecting a past date whose contracts expired | Cannot be fixed; collect current dates |
| `Drive folder IDs are not configured` | `DRIVE_FOLDERS` still has placeholders | Fill in `drive_config.py` (see DRIVE_SETUP.md) |
| `No Drive credentials found` | Neither OAuth nor a service account is set up | Set up OAuth (drop `client_secret.json`, run once) — see DRIVE_SETUP.md |
| `invalid_grant: Invalid JWT Signature` | Service-account key was rotated/deleted on Google's side | Switch to OAuth (recommended for personal Gmail), or generate a fresh key |
| `storageQuotaExceeded` / "Service Accounts do not have storage quota" | A service account can't create files on personal Gmail | Use OAuth so files are owned by you |
| `Access blocked: ... has not completed Google verification` | OAuth consent screen unverified | Click **Advanced → Go to (unsafe) → Allow** once, or add yourself as a Test user |
| Drive file size ~doubled after sync | (fixed) merge shuffled rows, hurting compression | Update code; the file shrinks on its next sync |
| Spot file misaligned / `Date` vs `timestamp` columns | (fixed) historical schema differed from daily file | Update code; the CSV merge now conforms to the historical schema |
| `DuckDB merge lost rows: ... Refusing to upload` | Dedup keys don't match the historical schema (would delete data) | Check the historical file's key columns; do not override |
| Spot "current date present but says 0 data" | File already has the date but the sidecar doesn't record it | `python drive_sync.py --date <date> --repair-sidecar` |
| Drive storage far larger than file sizes | Old file **revisions** from repeated full re-uploads | Prune revisions (Manage versions) and empty Trash |
| `Ambiguous: N files named ...` | Duplicate files with the same name in a Drive folder | Remove/rename the extras |
| SENSEX missing from futures | (fixed) symbol-master expiry parsing | Ensure `futures_symbols.py` is current |
| Holiday not skipped | Missing from the calendar | Add it to `nse_holidays.py` |

---

## Google Drive sync — how the append works and what to watch

This section documents the Drive layer behavior and the fixes made to it.
Read it before running `drive_sync.py` against real historical files.

### It is a full re-write, not an in-place append

`drive_sync.py` does **not** append a small delta to the file on Drive. For
every file, every run, it:

1. downloads the **entire** current per-year file,
2. merges the new day in (dedup on natural keys),
3. **re-writes the whole file**, then
4. uploads it back, replacing the old file's bytes (same file id).

Consequences to keep in mind:

- The final **file size is decided by how all rows are re-encoded**, not by
  the size of the day you added. A few MB of new data does not add a few MB;
  the whole file is rewritten.
- Each run downloads and re-uploads the full file. For the large options
  files this is the slow, bandwidth-heavy part. It is intentional — it buys
  atomic, verified, never-corrupt writes.
- Because Drive keeps **file version history**, repeated full re-uploads can
  make your Drive *storage* usage far exceed the visible file size (old
  revisions still count). If storage looks much larger than the files, prune
  old revisions (right-click file → Manage versions) and empty Trash.

### Parquet size / "file doubling" (fixed)

The merge dedups with `row_number()` window functions, which **shuffle row
order**. Parquet compression depends on similar values being adjacent, so a
shuffled write ballooned the file ~5-6x for the same data. Fixes:

- The merge now **sorts by the natural keys (`ORDER BY`) before writing**, so
  compression locality is restored.
- Parquet is written with a tight layout: `zstd` level 19 and 1,000,000-row
  row groups (`_PARQUET_WRITE_OPTIONS` in `drive_sync.py`).

Effect: a bloated file shrinks back to its proper size the **next time it is
synced** (the whole file is re-encoded). All three parquet files (NSE
options, BSE options, futures) share this merge, so all three are covered.
Spot files are CSV (no compression), so this never applied to them.

### Schema-aware merge (fixed)

The historical per-year files can differ in shape from the fresh daily files
("enriched" columns, different column order, or spot stored as `Date`/`Time`
instead of `timestamp`). The old merge assumed identical schemas and either
crashed (parquet `UNION ALL` column-count error) or produced misaligned,
half-empty double columns (spot). Fixes:

- **Parquet:** the existing file's schema is the source of truth. Both inputs
  are projected onto its columns **by name** (daily-only columns dropped;
  existing-only columns filled `NULL`), then unioned `by name`.
- **Spot / CSV:** new rows are **conformed** to the historical file's schema.
  If the historical file uses `Date` (+ optional `Time`), the collector's
  `timestamp` is split into those columns; dedup keys are resolved against
  whatever the historical schema actually uses.

### Data-loss guard

After a parquet merge the row count is checked both ways: it must not exceed
`before + new` (over-count) **and** must not drop below `before` (loss). If a
merge would shrink the file — e.g. dedup keys don't match the historical
schema and rows collapse — it **raises and refuses to upload**, leaving the
good file on Drive untouched. If you see this error, the schemas/keys need
checking, not overriding.

### "Current date present but says 0 data / not updating"

This is usually the **sidecar guard**, not lost data. If a per-year file
already contains the date but its `.<name>.dates.json` sidecar does not list
it, the sync refuses to re-append (to avoid duplicates) and reports
`rows_added=0` / `sidecar_repair_needed`. The data is already there. Fix:

```powershell
# preview first
python drive_sync.py --date 2026-09-04 --repair-sidecar --dry-run
# then record the already-present date in the sidecar
python drive_sync.py --date 2026-09-04 --repair-sidecar
```

If instead it reports the existing row count **differs** from your local
file, that day on Drive is a different version — inspect before overwriting.

### Backfilling a past date

No code edit needed — pass `--date`. The per-day files must already exist
locally under `data/date=YYYY-MM-DD/` (run `production_collector.py` first if
not). Always dry-run first:

```powershell
python drive_sync.py --date 2026-08-26 --dry-run   # download + merge, no upload
python drive_sync.py --date 2026-08-26             # real run
```

For a range, loop it (one date per call):

```powershell
"2026-08-25","2026-08-26","2026-08-27" | ForEach-Object { python drive_sync.py --date $_ }
```

Reading the merge log line: `rows: before -> after (+added)`. `+added` ≈ one
day = healthy; `+0` = already present (idempotent); a large `+added` for a
date already in the file would be the (now-fixed) doubling bug.

---

## Maintenance

- **Yearly:** refresh `nse_holidays.py` from the official NSE circular. A new
  per-year Drive file is created automatically on the first run of a new year.
- **Daily:** confirm `login.py` succeeded before the collector runs (the
  workflow does this in order).
- **Occasionally:** review `logs/production_collector.log` for repeated `failed`
  counts (not `no_trades`), which can signal a FYERS symbol-format change.

## Operating rules

- Do not overwrite good data files or fabricate missing candles.
- Fix authentication by running `login.py`; don't work around an expired token
  in collector logic.
- Keep all NSE F&O holidays in `nse_holidays.py`.
- Never commit `.env`, `fyers_access_token.json`, or the service-account key.
  (`.gitignore` covers these.)
