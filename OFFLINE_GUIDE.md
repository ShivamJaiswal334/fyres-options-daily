# Offline guide — append day files into your year file

This is the simple, run-it-yourself process for building/updating your
per-year parquet files on your own computer. No Google, no browser.

There are two offline tools. Most of the time you want the first one.

| I want to… | Use |
|------------|-----|
| Fold some parquet **day files I already have** (in a folder) into my year file | **`append_to_yearly.py`** ← simplest |
| Pull this month's data **down from Backblaze B2** and add it to my local year file | `local_yearly_append.py` |

Both tools **skip days already in the year file** (no duplicates) and
**warn which trading days are missing**.

---

## Option 1 — `append_to_yearly.py`  (folder → year file)

Use this when you have parquet files on disk (one or many days, in any
folder) and want to add them into your big year file.

### Step 1 — Put the day files in one folder

Make a folder, e.g. `incoming`, and drop the parquet files in it:

```
incoming\
    futures_2026-09-15.parquet
    futures_2026-09-16.parquet
```

Any parquet with a `Date` column works (the daily files this pipeline
produces — `options_nse.parquet`, `options_bse.parquet`, `futures.parquet` —
all qualify). Sub-folders are searched too.

> Match the type: put **options-NSE** files with the NSE year file, **futures**
> files with the futures year file, etc. Don't mix different data types into
> one year file.

### Step 2 — Preview first (writes nothing)

```powershell
python append_to_yearly.py --input-dir .\incoming --year-file .\NSE_INDEX_OPTIONS_2026.parquet --dry-run
```

Read the output:

- `NEW day(s) to append: ...`   → these will be added
- `DUPLICATE day(s) ... SKIPPED: ...`  → already in the year file, ignored
- `MISSING trading day(s) ...`  → gaps you may want to fill (warning only)

### Step 3 — Do it for real

```powershell
python append_to_yearly.py --input-dir .\incoming --year-file .\NSE_INDEX_OPTIONS_2026.parquet
```

You'll see, e.g.:

```
DONE: rows 91649814 -> 91826294 (+176480) | new days=1 | skipped dupes=1
```

That's it. The old year file is automatically backed up next to it as
`NSE_INDEX_OPTIONS_2026.parquet.bak` in case you want to roll back.

### Options

| Flag | Meaning |
|------|---------|
| `--input-dir` | folder of parquet files to add (required) |
| `--year-file` | the year parquet to append into; created if it doesn't exist (required) |
| `--dry-run` | report duplicates + missing days, write nothing |
| `--month 2026-08` | only check completeness for this month (default: infer from your input files) |

### Do it for all three year files

Run it once per data type, pointing at the matching folder and year file:

```powershell
python append_to_yearly.py --input-dir .\incoming_nse     --year-file .\NSE_INDEX_OPTIONS_2026.parquet
python append_to_yearly.py --input-dir .\incoming_bse     --year-file .\BSE_INDEX_OPTIONS_2026.parquet
python append_to_yearly.py --input-dir .\incoming_futures --year-file .\INDEX_FUTURES_2026.parquet
```

---

## Option 2 — `local_yearly_append.py`  (Backblaze B2 → local year file)

Use this when the data lives on **B2** as monthly files and you want to pull
a month (or several) down into your local year files. Needs the four B2
values (see `B2_SETUP.md`) in your `.env` or environment.

### Step 1 — Preview a month (writes nothing)

```powershell
python local_yearly_append.py --year 2026 --month 9 --dry-run
```

### Step 2 — Add it for real

```powershell
python local_yearly_append.py --year 2026 --month 9
```

Year files are written to the **`local_archive\`** folder by default.

### Options

| Flag | Meaning |
|------|---------|
| `--year 2026` | year of the monthly files (required) |
| `--month 9` | month number 1-12; repeat for several, e.g. `--month 8 --month 9` (required) |
| `--local-dir D:\market_data` | where to keep the local year files (default: `local_archive\`) |
| `--kind futures` | limit to one type: `options_nse`, `options_bse`, or `futures`; repeat for several |
| `--dry-run` | download + report only, write nothing |
| `--force` | re-check a month already marked done (duplicate days are still skipped) |

---

## Reading the results (both tools)

| Message | Meaning | Do you need to act? |
|---------|---------|---------------------|
| `NEW day(s) to append` | these days will be / were added | no |
| `DUPLICATE day(s) ... SKIPPED` | already in the year file; not re-added | no — this is the anti-duplicate guard working |
| `MISSING trading day(s) ...` | NSE trading days with no data in that month | optional — collect/add those days if you want them |
| `Completeness OK ...` | every expected trading day is present | no |
| `Refusing to overwrite / shrink` | the merge would lose rows (wrong/odd input) | yes — check your input files |

Notes:

- **Weekends and NSE holidays are never flagged as missing**, and **future
  dates** in the current month aren't either.
- Duplicate detection is **per whole day** (on the `Date` column), so a day
  already stored is skipped entirely — you can safely re-run any time.
- Missing-day accuracy depends on `nse_holidays.py` being up to date for the
  year.
