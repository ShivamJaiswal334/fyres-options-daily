# FYERS Index Options Collector

Downloads **1-minute option candles** (OHLC + Volume + Open Interest) from the
FYERS API for **NIFTY**, **BANKNIFTY**, and **SENSEX**, across **all expiries
actively trading** on a given day, and stores everything in one Parquet file
per trading date.

---

## Run Order

Steps 1-2 are one-time setup. Steps 3-5 are the daily routine.

| # | Command | Purpose | Frequency |
|---|---------|---------|-----------|
| 1 | `pip install -r requirements.txt` | Install dependencies | Once |
| 2 | Copy `.env.example` to `.env`, fill in credentials | Configure access | Once |
| 3 | `python login.py` | Get a fresh access token | **Every day** |
| 4 | `python production_collector.py` | Download today's data | **Every day** |
| 5 | `python validate_dataset.py` | Verify what was saved | **Every day** |

Step 4 will not work without step 3. FYERS access tokens are valid for a single
trading day only.

---

## Step 1: Install

```powershell
pip install -r requirements.txt
```

Installs `fyers-apiv3`, `pandas`, `pyarrow`, `pyotp`, `python-dotenv`, `requests`.

## Step 2: Configure credentials

Copy `.env.example` to `.env` and fill in every value:

| Variable | What it is | Where to get it |
|----------|-----------|-----------------|
| `FY_ID` | Your FYERS client ID | FYERS login page |
| `APP_ID_TYPE` | Login app type, normally `2` | Leave as `2` |
| `PIN` | Your 4-digit FYERS PIN | Your account |
| `APP_ID` | API app ID | FYERS API dashboard |
| `APP_TYPE` | API app type, normally `100` | FYERS API dashboard |
| `APP_SECRET` | API app secret | FYERS API dashboard |
| `REDIRECT_URI` | Must match the app config exactly | FYERS API dashboard |
| `TOTP_SECRET` | Base32 secret behind your 2FA QR code | FYERS 2FA setup |
| `TOKEN_FILE` | Where to save the token | Leave as default |

`TOTP_SECRET` is what makes login unattended. It is the raw secret string, not
the 6-digit code.

Never commit `.env` or `fyers_access_token.json`.

## Step 3: Log in (daily)

```powershell
python login.py
```

Generates the TOTP itself and writes `fyers_access_token.json`. No manual OTP
entry. The token value is deliberately not printed.

To confirm the token works and see whose account it belongs to:

```powershell
python check_account.py
```

If the token is stale, the collector logs a warning naming the date it was
issued, and FYERS requests will fail with an auth error.

## Step 4: Collect (daily)

```powershell
# Today, all three indexes, all active expiries
python production_collector.py
```

The default date range is **today in IST**, so a scheduled daily run needs no
arguments and no file edits.

Other forms:

```powershell
# One specific day
python production_collector.py --date 2026-08-26

# A date range
python production_collector.py --start-date 2026-08-24 --end-date 2026-08-26

# One index only (repeat the flag for several)
python production_collector.py --underlying NIFTY --underlying BANKNIFTY

# Write elsewhere, e.g. a test run
python production_collector.py --date 2026-08-26 --data-dir .\scratch
```

Re-running a day that already has valid data is safe: it is detected,
validated, and skipped rather than re-downloaded.

## Step 5: Validate (daily)

```powershell
python validate_dataset.py
```

Runs fully offline against the files on disk. Exits non-zero only on a real
pipeline fault, so it works as a scheduled health check.

---

## What each file does

### Files you run

| File | What it does |
|------|--------------|
| `login.py` | Authenticates with FYERS via TOTP, saves the access token. **Run first, every day.** |
| `production_collector.py` | The collector. Walks the date range, skips weekends and NSE holidays, discovers contracts across all active expiries, downloads 1-minute candles, validates, writes one Parquet per day. |
| `validate_dataset.py` | Offline audit of everything already saved. Reports per-index contract counts and expiry coverage. |
| `check_account.py` | Prints the account name, FY ID, and funds for the saved token. Quick way to confirm login worked. |
| `run_local_checks.py` | Pre-flight checks. Offline by default; API-dependent checks sit behind flags. |
| `investigate_fyers_2026_08_07.py` | Diagnostic that re-queries FYERS for specific contracts and dumps the raw response. Use to prove a gap came from FYERS. |

### Files you edit

| File | What it holds |
|------|---------------|
| `config.py` | Index symbols, strike count, retry settings, paths, the 13-column schema. Main knob is `STRIKE_COUNT`. |
| `nse_holidays.py` | NSE F&O holiday calendar. **Update each year**, otherwise the collector wastes calls on closed days. |
| `.env` | Live credentials. Never commit. |
| `requirements.txt` | Dependency floor. |

### Support files

| File | Role |
|------|------|
| `fyers_auto_auth.py` | Authentication implementation, imported by `login.py`. Handles OTP -> TOTP -> PIN -> auth code -> access token. |

### Directories

| Path | Contents |
|------|----------|
| `data/` | Collected candles, one file per trading date |
| `logs/production_collector.log` | Full run history, appended every run |
| `diagnostics/` | Raw FYERS response dumps from the diagnostic script |

`fyersApi.log` and `fyersRequests.log` are written by the FYERS SDK itself and
can be deleted freely; they regenerate on each run.

---

## Current configuration

| Setting | Value | Meaning |
|---------|-------|---------|
| `STRIKE_COUNT` | `20` | 20 strikes either side of ATM, per expiry, per index (~82 contracts per expiry) |
| Expiry window | 5 weeks | Current week + next 4 weeklies + the monthly if it falls inside |
| `REQUEST_DELAY_SECONDS` | `0.25` | Pause between API calls |
| `MAX_RETRIES` | `4` | Retries for genuine faults, with 1s/2s/4s backoff |
| `EXPECTED_INTRADAY_CANDLES` | `385` | Full session, 09:15:00 to 15:39:00 |
| Compression | `zstd` | Roughly 60% smaller than uncompressed |

At these settings expect roughly 700-750 contracts per day across the three
indexes, and a runtime of a few minutes.

---

## How the collector works

```
python login.py
  .env credentials
    -> send_login_otp        (request key)
    -> verify_otp            (TOTP generated from TOTP_SECRET)
    -> verify_pin            (your 4-digit PIN)
    -> token                 (OAuth redirect carries auth_code)
    -> validate-authcode     (auth_code exchanged for access token)
  -> fyers_access_token.json

python production_collector.py
  load token, warn if not issued today
  for each date in range:
      skip Saturdays and Sundays
      skip NSE holidays from nse_holidays.py
      if a valid file already exists for the date -> skip
      for each of NIFTY, BANKNIFTY, SENSEX:
          optionchain(timestamp="")        -> read the expiry list
          keep expiries within 5 weeks
          for each of those expiries:
              optionchain(timestamp=epoch) -> that expiry's contracts
          for each contract:
              history()                    -> 1-minute candles
      validate    -> schema, OHLC sanity, duplicates, nulls
      write .tmp.parquet -> read back -> verify -> rename
```

Safety properties:

- **Idempotent.** A date with a valid file is never re-downloaded.
- **Never overwrites.** Writing over an existing file raises an error.
- **Atomic writes.** Data lands in a temp file, is read back and validated, then
  renamed. An interrupted run cannot leave a half-written file.
- **Never fabricates candles.** Minutes FYERS does not return stay missing.
- **Retries only real faults.** A definitive "no trades" answer is not retried.
- **One bad contract does not stop the run.** Failures are logged and counted.

---

## Data layout and schema

```
data/date=YYYY-MM-DD/options.parquet
```

One file per trading date, containing **all three indexes and all collected
expiries**. Filter in pandas by the `Underlying` and `Expiry` columns.

```python
import pandas as pd

df = pd.read_parquet("data/date=2026-08-26/options.parquet")

# One index, one expiry
bn = df[(df.Underlying == "BANKNIFTY") & (df.Expiry == "2026-08-25")]
```

Columns, in this order:

| Column | Type | Notes |
|--------|------|-------|
| `Ticker` | string | Full FYERS symbol, e.g. `NSE:BANKNIFTY26AUG57000CE` |
| `Date` | date | Trading date |
| `Time` | string | `HH:MM:SS`, IST |
| `Open` | float | |
| `High` | float | |
| `Low` | float | |
| `Close` | float | |
| `Volume` | int | |
| `OpenInterest` | int | |
| `Underlying` | string | `NIFTY`, `BANKNIFTY`, or `SENSEX` |
| `Expiry` | date | Contract expiry |
| `Strike` | int | Strike price |
| `OptionType` | string | `CE` or `PE` |

### Older data

Data collected before the single-file change sits in the previous layout:

```
data/<INDEX>/expiry=YYYY-MM-DD/date=YYYY-MM-DD/options.parquet
```

That data is still valid and `validate_dataset.py` reads both layouts. New runs
only write the new one.

---

## Reading the run summary

The collector ends with a summary. Three contract categories, deliberately kept
apart:

```
Total contracts found  : 738
Contracts with data    : 415
Contracts no trades    : 318
Failed downloads       : 5
```

| Line | Meaning | Action |
|------|---------|--------|
| **Contracts with data** | Candles downloaded and saved | None |
| **Contracts no trades** | FYERS returned `s='no_data'`: the contract exists but never traded that day | None — expected |
| **Failed downloads** | A real error: network, auth, or an unexpected response | Investigate |

Only the last line matters. **Contracts no trades** is normal and often large:
at 20 strikes across 5 expiries, far-from-ATM and far-dated strikes simply do
not trade intraday. They are not errors and are logged at INFO as `No trades:`,
not as failures.

---

## Reading the validation output

`validate_dataset.py` separates two categories:

**`FAIL` — our problem.** Broken column structure, null values, duplicate
timestamps, impossible OHLC (high below low), a mislabelled underlying. Any of
these means the pipeline needs fixing, and the script exits non-zero.

**`SOURCE INCOMPLETE` — FYERS returned fewer than 385 minutes.** The data
present is real. Expected, and usually not a defect.

### Why source gaps happen

A 1-minute candle only exists if the contract traded during that minute.
Illiquid strikes genuinely do not trade every minute, so gaps track liquidity:

- Liquid BANKNIFTY strikes near ATM: usually the full 385 candles.
- Far-from-ATM NIFTY strikes: a handful of missing opening minutes.
- SENSEX strikes: often hundreds of missing minutes; some days as few as 25
  candles. That is thin trading, not a collection bug.

The 385-candle figure is really a *liquid index* assumption. Treat gaps as a
liquidity signal when building strategies. Do not interpolate them and then
treat the result as market data.

---

## Known FYERS API behaviour

Things learned the hard way, worth knowing before changing the collector.

**One expiry per option-chain call.** `optionchain` returns contracts for a
single expiry. `expiryData` lists what is available, but `optionsChain` only
covers one of them. The collector therefore calls it once per expiry.

**Expiry is selected by epoch, not by date string.** The `timestamp` parameter
must be the epoch value taken straight from `expiryData` (e.g. `1788257400`).
Passing `01-09-2026` or `2026-09-01` returns an error.

**Past dates cannot be backfilled once the expiry has passed.** `optionchain`
serves the *current* chain. Once contracts expire they disappear, and the call
fails with `code -99 Bad request`, so their symbols can no longer be discovered.
Collect each day while its contracts are still listed. This is a hard API
limitation, not something the collector can work around.

**Dead strikes return a distinct status.** A contract with no trades comes back
as `{'candles': [], 's': 'no_data', 'message': '', 'code': 200}`. Note the
signal is in `s`, and `message` is blank. The collector treats this as terminal
so it does not waste four calls and seven seconds of backoff per dead strike.

---

## Scheduling a daily run

Run after the market closes (15:30 IST) so the full session is available.

Windows Task Scheduler, two actions in order:

```
1. python C:\path\to\fyers_login_ready\login.py
2. python C:\path\to\fyers_login_ready\production_collector.py
```

Set "Start in" to the project directory for both, otherwise the relative
`data/` and `logs/` paths resolve somewhere unexpected. No date arguments are
needed because the default window is today.

---

## Pre-flight checks

```powershell
# Offline: syntax + dataset validation. No token needed.
python run_local_checks.py

# Adds collector skip-logic checks. Requires a valid token.
python run_local_checks.py --include-collector-checks
```

---

## Troubleshooting

| Symptom | Cause | Fix |
|---------|-------|-----|
| `Token file not found` | Never logged in | `python login.py` |
| `Token saved on <date>` warning | Token is from a previous day | `python login.py` |
| Auth errors on every contract | Expired token | `python login.py` |
| `CERTIFICATE_VERIFY_FAILED` | Corporate proxy intercepting TLS | Already handled: `fyers_auto_auth.py` skips verification for FYERS endpoints |
| `code -99 Bad request` on option chain | Collecting a past date whose contracts have expired | Cannot be fixed; collect dates while their contracts are still listed |
| Very long runtime with many failures | Usually a past-date run retrying option-chain calls | Check the date; a current-date run should take minutes |
| `Refusing to overwrite` | Data for that date already exists | Working as intended. Delete the file first to re-collect |
| `No CE/PE contracts discovered` | Option chain returned nothing | Check the token, and that the index traded that day |
| Large `Contracts no trades` count | Illiquid strikes | Normal. Lower `STRIKE_COUNT` if you want fewer |
| Holiday not skipped | Missing from the calendar | Add it to `nse_holidays.py` |

---

## Maintenance

- **Yearly:** refresh `nse_holidays.py` from the official NSE circular. The
  current list covers 2026 and should be verified against NSE before relying on
  it in production.
- **Daily:** confirm `login.py` succeeded before the collector runs.
- **Occasionally:** review `logs/production_collector.log` for repeated
  **Failed downloads** (not "no trades"), which can indicate symbol format
  changes on the FYERS side.

## Operating rules

- Do not overwrite good data files.
- Do not fabricate missing candles.
- Fix authentication by running `login.py`. Do not change collector logic to
  work around an expired token.
- Keep all NSE F&O holidays in `nse_holidays.py`.
- Never commit `.env` or `fyers_access_token.json`.
