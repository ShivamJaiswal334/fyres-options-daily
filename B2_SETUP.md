# Setup: store the per-year files on Backblaze B2

This replaces the Google Drive step with **Backblaze B2** — plain object
storage that works cleanly from GitHub Actions with two keys, no browser and
no OAuth. Unlike a Google service account on a personal Gmail (which has no
storage quota and cannot create files), a B2 bucket has real storage, so
creating and updating the per-year Options / Futures / Spot files just works.

The rest of the pipeline is unchanged:

```
login.py  →  production_collector.py  →  b2_sync.py  →  send_to_telegram.py
```

`b2_sync.py` does the exact same safe append as before (per-year "source of
truth" files, `.dates.json` idempotency, schema-aware merge, tight parquet
compression, refuse-to-shrink guard) — only the storage is B2.

---

## What you'll create (one time)

1. A **bucket** (a folder-like container for your files).
2. An **application key** (an ID + secret that lets the script read/write the
   bucket).
3. Note your bucket's **S3 endpoint** (a URL).
4. Put those into **GitHub secrets** (and a local `.env` for local runs).

That's it — four values total.

---

## Part A — Create the bucket

1. Sign up / log in at <https://www.backblaze.com/> → open **B2 Cloud
   Storage**.
2. **Buckets → Create a Bucket.**
   - **Name:** anything globally unique, e.g. `fyers-market-data`.
   - **Files in Bucket are:** **Private**.
   - Leave the rest default → **Create**.
3. After it's created, note the **Endpoint** shown for the bucket, e.g.
   `s3.us-west-004.backblazeb2.com`. Your `B2_ENDPOINT` is that with
   `https://` in front:
   `https://s3.us-west-004.backblazeb2.com`.

> The region number (`004`, `005`, …) is whatever B2 assigns you — use
> exactly what your bucket shows.

---

## Part B — Create an application key

1. **Application Keys → Add a New Application Key.**
2. **Name:** e.g. `fyers-github`.
3. **Allow access to Bucket(s):** select just your bucket (safer than "all").
4. **Type of access:** **Read and Write**.
5. Leave the rest default → **Create New Key**.
6. B2 shows two values **once** — copy both now, you cannot see the secret
   again:
   - **keyID**  → this is `B2_KEY_ID`
   - **applicationKey** → this is `B2_APP_KEY`

---

## Part C — GitHub secrets

Repo → **Settings → Secrets and variables → Actions → New repository
secret**. Add these four:

| Secret name  | Value                                                        |
| ------------ | ------------------------------------------------------------ |
| `B2_KEY_ID`  | the **keyID** from Part B                                    |
| `B2_APP_KEY` | the **applicationKey** from Part B                           |
| `B2_BUCKET`  | your bucket name (e.g. `fyers-market-data`)                  |
| `B2_ENDPOINT`| the endpoint URL (e.g. `https://s3.us-west-004.backblazeb2.com`) |

Keep the FYERS and Telegram secrets you already have. The old Google secrets
(`GOOGLE_*`) are no longer used and can be deleted.

---

## Part D — Where the files land in the bucket (MONTHLY model)

To stay under Backblaze's free bandwidth/transaction caps, the daily job
does **not** rewrite a giant full-year file every day. Instead:

- **Options (NSE/BSE) and futures** are appended into a **new file per
  calendar month**. Each daily run only downloads/uploads the current
  month's small file, so a run stays well under the caps. A new month
  automatically starts a fresh file.
- **Spot** stays a single cumulative CSV per index (it is small).

`b2_config.py` controls this. Default layout:

```
Options Data/NSE_INDEX_OPTIONS_<year>-<month>.parquet   e.g. ..._2026-09.parquet
Options Data/BSE_INDEX_OPTIONS_<year>-<month>.parquet
Futures Data/INDEX_FUTURES_<year>-<month>.parquet
Spot Data/NIFTY 50.csv   Spot Data/NIFTY BANK.csv   Spot Data/SENSEX.csv
Archive/<date>_<rawfile>                                (optional raw copies)
```

Each monthly file (and each spot file) has a hidden `.<name>.dates.json`
sidecar next to it recording the dates already ingested — this makes daily
re-runs safe.

> The big **per-year** file is intentionally NOT kept on B2 in this model.
> It is built and stored on **your local machine** by
> `local_yearly_append.py` (see Part F), which downloads the small monthly
> files and appends them into your local year file. This keeps B2 objects
> small and cheap, while your full-year history lives locally where
> download size is not a concern.

> Spot names are **case-sensitive** and must match the bucket exactly. The
> historical files here are uppercase (`NIFTY 50.csv`, `NIFTY BANK.csv`,
> `SENSEX.csv`), which is what `b2_config.SPOT_FILES` is set to.

### Seeding existing spot history

Only **spot** is cumulative on B2, so if you have historical spot CSVs,
upload them into `Spot Data/` with the exact uppercase names above; the next
sync appends onto them. Options/futures need no seeding — the first run of
each month creates that month's file.

> First-append note: if a seeded spot file uses a different schema (e.g.
> `Date`/`Time` instead of the collector's `timestamp`), the merge conforms
> the new daily rows to the existing file's schema automatically.

---

## Part E — Run it

### GitHub Actions

`.github/workflows/daily_extraction.yml` already calls `python b2_sync.py`
and reads the four `B2_*` secrets. Trigger it from the **Actions** tab →
**Run workflow** (optionally type a date), or wait for the Mon-Fri schedule.

### Local run

Put the four values in a local `.env`:

```
B2_KEY_ID=your_key_id
B2_APP_KEY=your_application_key
B2_BUCKET=fyers-market-data
B2_ENDPOINT=https://s3.us-west-004.backblazeb2.com
```

Then:

```powershell
python login.py
python production_collector.py --date 2026-09-04
python b2_sync.py --date 2026-09-04 --dry-run   # download + merge, no upload
python b2_sync.py --date 2026-09-04             # real upload
python send_to_telegram.py --date 2026-09-04
```

Backfill a range by looping (one date per call):

```powershell
"2026-08-25","2026-08-26","2026-08-27" | ForEach-Object { python b2_sync.py --date $_ }
```

---

## Part F — Build the LOCAL per-year file (offline rollup)

The daily job only writes small monthly files to B2. To assemble the full
per-year file, run `local_yearly_append.py` on your own machine whenever you
like (e.g. once a month, or after a backfill). It downloads the month's
small files from B2 and appends them into a local per-year parquet.

```powershell
# roll one month into the local year files (default folder: local_archive/)
python local_yearly_append.py --year 2026 --month 9

# several months at once, into a folder you choose
python local_yearly_append.py --year 2026 --month 8 --month 9 --local-dir D:/market_data

# preview only: download + report duplicates, write nothing
python local_yearly_append.py --year 2026 --month 9 --dry-run

# just one data type
python local_yearly_append.py --year 2026 --month 9 --kind futures
```

What it does, safely:

- Writes the per-year files to **`local_archive/`** by default (git-ignored;
  override with `--local-dir`). Files are named
  `NSE_INDEX_OPTIONS_2026.parquet`, `BSE_INDEX_OPTIONS_2026.parquet`,
  `INDEX_FUTURES_2026.parquet`.
- Tracks which months are already merged in a
  `.<name>.months.json` sidecar next to each year file, so re-running a month
  is a fast no-op.
- **Per-day duplicate protection:** before adding a month, it compares the
  month's trading dates against what is already in the local year file. Any
  day already present is **skipped and reported by name**, e.g.:

  ```
  DUPLICATE day(s) already in INDEX_FUTURES_2026.parquet — will be SKIPPED: 2026-09-01, 2026-09-02
  ```

  This holds even with `--force` (which only bypasses the month sidecar, not
  the per-day check), so the local file can never double-count a day.
- **Refuses to shrink** the local year file and writes tight parquet (sorted,
  zstd-19, 1M-row groups), same as the B2 merge.

Spot is already a single cumulative file on B2, so it is not rolled up
locally by default (the CSV on B2 is your full spot history). Nothing in this
step uploads to B2 — it only reads.

---

## Behavior and safety (same guarantees as before)

- **Idempotent:** a date already recorded in the sidecar is skipped;
  duplicate rows are dropped on natural keys even if the sidecar is lost.
- **Schema-aware merge:** daily rows are conformed to the existing file's
  schema (parquet by column name; spot CSV maps `timestamp` to a historical
  `Date`/`Time`), so mismatched layouts never misalign or crash.
- **Refuse to shrink:** if a merge would lose rows, it errors and does not
  upload, leaving the good file intact on B2.
- **Tight parquet:** merged files are written sorted, `zstd` level 19, 1M-row
  row groups — no size ballooning.
- **Archive:** raw per-day files are also copied under `Archive/` (set
  `ARCHIVE_PREFIX = ""` in `b2_config.py` to disable).
- **Cap-safe by design:** because the daily job only touches the current
  month's small file (not a full-year file), each run stays well within
  Backblaze's free bandwidth and transaction caps. The big year file is only
  ever downloaded by the offline local rollup, on your own machine.

---

## Keeping only the working file (B2 versions)

Backblaze B2 buckets **keep every version of a file by default**. The daily
sync overwrites the same object in place, so each run leaves the previous
bytes behind as a hidden older version. Those old versions still use storage
and, in the B2 web UI, can look like the file is "duplicating" every run.
Your **current** file is always correct — this is only about old versions
piling up.

### 1) Stop it happening (one-time bucket setting)

In the B2 console → your bucket → **Lifecycle Settings** → choose
**"Keep only the last version of the file"**. From then on B2 keeps just the
current version and expires older ones automatically. This is the
recommended setting for this pipeline.

### 2) Clean up what already accumulated

Run the cleanup tool (dry-run first — it deletes nothing until `--apply`):

```powershell
# see what would be removed across the whole bucket
python cleanup_b2_versions.py --dry-run

# actually delete the old versions
python cleanup_b2_versions.py --apply

# scope to one folder, e.g. just spot
python cleanup_b2_versions.py --apply --prefix "Spot Data/"
```

It only ever deletes **non-current** versions (the live file is never
touched) and **keeps `.bak` backups** unless you add `--include-bak`. Once
you're confident the repaired spot files are good, you can drop the backups:

```powershell
python cleanup_b2_versions.py --apply --include-bak
```

---

## Troubleshooting

| Symptom | Cause | Fix |
|---------|-------|-----|
| `B2 is not configured` | One of the four `B2_*` values is missing | Set all four (secrets or `.env`) |
| `SignatureDoesNotMatch` / `403` | Wrong key, or key lacks Read+Write on the bucket | Recreate the app key with Read and Write on that bucket |
| `NoSuchBucket` / `404` on every call | Bucket name or endpoint wrong | Match `B2_BUCKET` and `B2_ENDPOINT` to the bucket page exactly |
| `... already contains N rows for <date>` mismatch | The file on B2 has a different version of that day | Inspect before overwriting; don't force |
| "current date present but says 0 data" | File has the date but the sidecar doesn't record it | `python b2_sync.py --date <date> --repair-sidecar` |
| Endpoint region wrong | Used `004` when your bucket is `005`, etc. | Copy the region shown on your bucket's page |
| `download bandwidth or transaction (Class B) cap exceeded` | Free daily cap hit (usually from re-downloading a huge file) | With the monthly model this should not recur; raise the cap on B2 **Caps & Alerts** if needed |
| Spot `NOT FOUND (404)` / creates a tiny new spot file | Object name/case in bucket doesn't match `SPOT_FILES` | Match `b2_config.SPOT_FILES` to the exact bucket names (case-sensitive) |
| Local rollup: `DUPLICATE day(s) ... SKIPPED` | That day is already in the local year file | Expected/safe — the day is not re-added; nothing to fix |
| Local rollup: `month already rolled in — skipping` | The month sidecar already recorded this month | Use `--force` to re-check (duplicate days are still skipped) |
| Local rollup: `Local append lost rows ... Refusing` | The merge would shrink the local file | Investigate the month file; do not overwrite the local year file |
| Files look like they "duplicate" every run / storage grows | B2 keeps old versions by default | Set bucket Lifecycle to "keep only the last version"; run `python cleanup_b2_versions.py --apply` |
