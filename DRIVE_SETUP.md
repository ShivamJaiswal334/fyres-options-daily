# Setup: Daily collection to Google Drive + Telegram (free)

This guide sets up the fully automated daily pipeline:

```
login.py  →  production_collector.py  →  drive_sync.py  →  send_to_telegram.py
```

GitHub Actions runs it on a schedule. The script authenticates to FYERS,
collects options + futures + spot, appends each into the per-year "source
of truth" files on **your** Google Drive, and sends the day's files to
Telegram. Everything here uses free tiers (Google Cloud OAuth client,
Drive API, GitHub Actions).

There is no server. The only one-time work is creating a Google OAuth
client, approving it once in a browser, and pasting a few secrets into
GitHub.

---

## Which auth to use (read this first)

The pipeline supports two ways to talk to Google Drive:

- **OAuth user credentials (recommended, required for personal Gmail).** You
  log in as **yourself** once in a browser. Files are owned by you, so the
  script can **create** new files (the futures per-year file, `.dates.json`
  sidecars, archive copies) as well as update existing ones. A refresh token
  is cached and reused unattended after the first login.
- **Service account (fallback).** A robot Google account. On a **personal
  Gmail** it has **no storage quota**, so it can only *edit files that
  already exist* — it **cannot create** new files and fails with
  `storageQuotaExceeded`. Only use it with a Google Workspace **Shared
  Drive**. If you saw `storageQuotaExceeded` or `invalid_grant: Invalid JWT
  Signature`, that is the service account — switch to OAuth.

The rest of this guide sets up **OAuth**.

---

## How it works

Your machine (and GitHub Actions) talks to Google Drive over the **Drive
API**. With OAuth, the script authenticates **as you**. The first time, a
browser opens and you approve access; a refresh token is saved to
`token_drive.json` and reused on every later run — no more browser prompts.

GitHub Actions can't open a browser, so you do that first login **locally**,
then copy the resulting token into a GitHub secret. After that, CI runs
unattended.

Files are owned by **you**, so create and update both work.

---

## Part A — Google Cloud: create the OAuth client (free)

1. Go to <https://console.cloud.google.com/> and sign in with your Gmail.
2. Create a project (top bar → project dropdown → **New Project**). Name it
   anything, e.g. `fyers-daily`. Free.
3. Enable the Drive API: search **"Google Drive API"** in the top search
   bar → open it → **Enable**. (You do **not** need Cloud Resource Manager
   or any other API — ignore prompts to enable those.)
4. Configure the consent screen:
   - **APIs & Services → OAuth consent screen** (in newer consoles this is
     under **Google Auth Platform**).
   - User type **External** is fine.
   - On the **Audience** tab, set **Publishing status = In production**
     (Publish app). This keeps the refresh token from expiring after 7 days.
     (If you leave it in **Testing**, add your Gmail under **Test users** —
     but Testing tokens can expire weekly, which breaks unattended runs.)
5. Create the OAuth client:
   - **APIs & Services → Credentials → Create Credentials → OAuth client ID**.
   - **Application type: Desktop app** → name it → **Create**.
   - **Download JSON.** Save it in the project folder as **`client_secret.json`**
     (the exact name the code looks for). Do not commit it.

---

## Part B — Authorize once, then wire up CI

### First login (local, one time)

With `client_secret.json` in place and `drive_config.py` folder IDs filled
in (Part below), run any Drive command:

```powershell
python drive_sync.py --date 2026-08-26 --dry-run
```

A browser opens → pick your Gmail → **Allow**. (If you see "Access blocked:
… has not completed verification", click **Advanced → Go to <app> (unsafe) →
Allow** — it's your own app on your own Drive.) This creates
**`token_drive.json`**.

### GitHub Actions (unattended)

CI has no browser, so give it the token you just created:

1. Open `token_drive.json`, copy its **entire contents**.
2. Add a GitHub secret named `GOOGLE_OAUTH_TOKEN_JSON` with that value
   (Part C). The code reads it automatically in CI.

> Keep `client_secret.json` and `token_drive.json` out of git — they are
> credentials. Add both to `.gitignore`.

---

## Part B2 — Your Drive folders

In Google Drive you should already have (or create) these folders:

- **Futures Data** — holds `INDEX_FUTURES_<year>.parquet`
- **Options Data** — holds `NSE_INDEX_OPTIONS_<year>.parquet` and
  `BSE_INDEX_OPTIONS_<year>.parquet`
- **Spot Data** — holds `Nifty 50.csv`, `Nifty Bank.csv`, `Sensex.csv`
- **(optional) Archive** — raw per-day files are copied here for safety

With OAuth you are the owner, so no folder sharing is required. (If you ever
use the service-account fallback with a Shared Drive, share each folder as
**Content manager** with the service-account email.)

### Get each folder's ID

Open a folder in Drive and look at the URL:

```
https://drive.google.com/drive/folders/1AbCdEfGhIjKlMnOpQrStUvWxYz
                                        └────────── folder ID ──────────┘
```

Copy the ID (the part after `/folders/`).

### Put the IDs in the code

Edit `drive_config.py` and fill in the four IDs:

```python
DRIVE_FOLDERS = {
    "options": "PASTE_OPTIONS_DATA_FOLDER_ID",
    "futures": "PASTE_FUTURES_DATA_FOLDER_ID",
    "spot":    "PASTE_SPOT_DATA_FOLDER_ID",
}
DRIVE_ARCHIVE_FOLDER = "PASTE_ARCHIVE_FOLDER_ID"   # or set to None to disable
```

Commit and push that change. (Folder IDs are not secret; the JSON key is.)

---

## Part C — GitHub secrets

In your repo: **Settings → Secrets and variables → Actions → New repository
secret**. Add each of these:

| Secret name                   | What it is                                             |
| ----------------------------- | ------------------------------------------------------ |
| `GOOGLE_OAUTH_TOKEN_JSON`     | The **entire contents** of `token_drive.json` from Part B (this is what lets CI run unattended) |
| `GOOGLE_OAUTH_CLIENT_SECRET_JSON` | (optional in CI) contents of `client_secret.json`; only needed if the token ever has to be refreshed against the client |
| `FY_ID`                       | FYERS client/user id                                   |
| `APP_ID_TYPE`                 | FYERS app id type                                      |
| `PIN`                         | FYERS PIN                                              |
| `APP_ID`                      | FYERS app id                                           |
| `APP_TYPE`                    | FYERS app type (e.g. `100`)                            |
| `APP_SECRET`                  | FYERS app secret                                       |
| `REDIRECT_URI`                | FYERS redirect URI                                     |
| `TOTP_SECRET`                 | FYERS TOTP secret (for unattended 2FA)                 |
| `TELEGRAM_BOT_TOKEN`          | Telegram bot token                                     |
| `TELEGRAM_CHAT_ID`            | Telegram chat id to send files to                      |

For `GOOGLE_OAUTH_TOKEN_JSON`, open `token_drive.json`, copy **everything**
(including the outer `{ }`), and paste it as the secret value.

> Legacy: `GOOGLE_SERVICE_ACCOUNT_JSON` is still read as a fallback, but on a
> personal Gmail it cannot create files (`storageQuotaExceeded`). Prefer
> OAuth. You can leave any old service-account secret in place; OAuth takes
> priority.

---

## Part D — Run it

The workflow (`.github/workflows/daily.yml`) is already set to run
**Mon-Fri at 16:30 IST** (one hour after market close).

To test immediately without waiting for the schedule:

1. GitHub repo → **Actions** tab → **Daily FYERS Collection** → **Run
   workflow**.
2. Optionally type a date (`YYYY-MM-DD`); leave blank for today.
3. Watch the run. On success you get the files in Telegram and appended in
   Drive.

### Run locally instead (optional)

Put the FYERS/Telegram values in a local `.env`. For Drive, just keep
`client_secret.json` (and, after the first login, `token_drive.json`) in the
project folder — no env var needed locally. Then:

```
python login.py
python production_collector.py
python drive_sync.py
python send_to_telegram.py
```

Each of the last three accepts `--date YYYY-MM-DD` for backfilling a
specific day.

---

## Safety and behavior notes

- **Idempotent**: each per-year file has a hidden `.<name>.dates.json`
  sidecar listing the dates already ingested. Re-running a day is skipped,
  and duplicate rows are dropped on natural keys — so retries never corrupt
  or double-count data.
- **Never destructive**: the old per-year file is only overwritten after the
  new merged file is written locally and verified. A merge that would *lose*
  rows is refused, leaving the last-good file intact on Drive.
- **Full re-write, not in-place append**: every run downloads the whole
  per-year file, merges, and re-uploads it. File size depends on how all rows
  re-encode, not on the day added. See the README "Google Drive sync" section
  for the size/compression details.
- **Schema-aware**: the merge conforms daily rows to the historical file's
  schema (parquet by column name; spot CSV maps `timestamp` to the
  historical `Date`/`Time`). Mismatched historical layouts no longer crash or
  misalign.
- **Archive**: if you set `DRIVE_ARCHIVE_FOLDER`, the raw per-day files are
  also copied there, so a year can be rebuilt if needed.
- **First run of a year**: if `INDEX_FUTURES_2026.parquet` (etc.) does not
  exist yet, it is created automatically (OAuth only — a service account
  cannot create it on personal Gmail). You can backfill earlier months later.
- **Storage vs file size**: Drive keeps version history of every replaced
  file, so repeated full re-uploads can make storage usage exceed the visible
  file sizes. Prune old revisions and empty Trash if storage looks inflated.

---

## Troubleshooting

- **`Drive folder IDs are not configured`** — you did not fill in
  `DRIVE_FOLDERS` in `drive_config.py`.
- **`No Drive credentials found`** — OAuth isn't set up. Put
  `client_secret.json` in the project and run once to authorize (or set the
  `GOOGLE_OAUTH_TOKEN_JSON` secret in CI).
- **`storageQuotaExceeded` / "Service Accounts do not have storage quota"** —
  you're on the service-account fallback on a personal Gmail. Switch to OAuth.
- **`invalid_grant: Invalid JWT Signature`** — a service-account key that was
  rotated/deleted. Switch to OAuth, or generate a fresh key.
- **`Access blocked: … has not completed verification`** — publish the
  consent screen (Audience → In production), or add yourself as a Test user;
  on the warning screen click **Advanced → Go to (unsafe) → Allow**.
- **Token stops working after ~7 days** — the consent screen is still in
  **Testing**. Set it to **In production**.
- **`Ambiguous: N files named ...`** — you have duplicate files with the same
  name in a Drive folder; delete/rename the extras.
- **FYERS auth fails** — a FYERS secret is wrong, or the token expired; the
  workflow logs in fresh each run, so re-check the FYERS secrets.
