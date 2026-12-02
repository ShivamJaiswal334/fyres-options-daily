# FYERS Daily Market Data Pipeline (Oracle Cloud Edition)

A self-contained, automated, production-grade 1-minute historical market data pipeline running on **Oracle Cloud Infrastructure (OCI) Always Free Tier (200 GB NVMe SSD)**. 

Completely eliminates external cloud storage dependencies (**Google Drive** and **Backblaze B2**). Built with strict adherence to FYERS API Free Tier limits (45 calls/min rate limiter, 429 cooldown shield).

---

## 1. Script Catalog & End-to-End Operational Procedure

Here is the exact procedure of the entire system, showing which script runs, in what order, and what it does:

### Visual Execution Flow:
```
[Oracle Cloud VM: Daily Automated Schedule]
  ├── 16:30 IST (Mon-Fri) ──► run_equity.sh ────► login.py (Auth) ──► production_collector.py --segment equity
  │                                                                         │
  │                                                                         ▼
  │                                                      Writes: data/incoming/date=YYYY-MM-DD/indices/
  │                                                              data/incoming/date=YYYY-MM-DD/stocks/
  │                                                              Pings Telegram Summary Alert
  │
  └── 23:45 IST (Mon-Fri) ──► run_mcx.sh ──────► login.py (Auth) ──► production_collector.py --segment mcx
                                                                            │
                                                                            ▼
                                                         Writes: data/incoming/date=YYYY-MM-DD/mcx/
                                                         Pings Telegram Summary Alert

[Whenever You Choose: On-Demand Manual Merge]
  SSH into VM ──────────────► python merge_to_archive.py
                                     │
                                     ├──► Merges all pending incoming files into archive/ via DuckDB
                                     ├──► Relocates merged folders to data/processed/date=YYYY-MM-DD/
                                     └──► Pings Telegram Merge Confirmation Alert

[On Your Personal Mac/Laptop: On-Demand Management]
  ├── Update Code on VM ────► python deploy_to_oracle.py --host <IP> --key ~/.ssh/oracle_vm.key
  └── Download Data to Mac ─► python download_from_oracle.py --host <IP> --key ~/.ssh/oracle_vm.key --target archive
```

---

### Complete Script Reference Table

| Script Name | Where to Run | How It Runs | What It Does (Procedure & Details) |
| :--- | :---: | :---: | :--- |
| **`run_equity.sh`** | **Oracle VM** | **Automatic**<br>(16:30 IST Mon–Fri via systemd) | 1. Activates virtual environment (`.venv`).<br>2. Runs `login.py` to ensure fresh daily FYERS access token via TOTP.<br>3. Calls `production_collector.py --segment equity`.<br>4. Extracts Indices (Options 25 strikes around ATM, Futures Near/Next/Far, Spot) and NIFTY 50 Stocks (Futures Near/Next, Options ATM).<br>5. Enriches with `Trading_DTE` & `Calendar_DTE`.<br>6. Saves to `data/incoming/date=YYYY-MM-DD/indices/` and `stocks/`.<br>7. Sends summary notification to Telegram. |
| **`run_mcx.sh`** | **Oracle VM** | **Automatic**<br>(23:45 IST Mon–Fri via systemd) | 1. Activates virtual environment (`.venv`).<br>2. Runs `login.py` for fresh token.<br>3. Calls `production_collector.py --segment mcx` after MCX closes.<br>4. Extracts 6 Commodity Futures (Crude, NatGas, Gold, Silver, Copper, Zinc) and Crude/NatGas Options.<br>5. Enriches with MCX calendar DTE.<br>6. Saves to `data/incoming/date=YYYY-MM-DD/mcx/`.<br>7. Sends summary notification to Telegram. |
| **`login.py`** | **Oracle VM** | **Manual or Automated** | Generates fresh `fyers_access_token.json` using your credentials and `TOTP_SECRET`. Requires zero human intervention (headless). Called automatically by shell runners. |
| **`production_collector.py`** | **Oracle VM** | **Manual / Scheduled** | The core extraction orchestrator.<br>• `python production_collector.py` (extracts today).<br>• `python production_collector.py --date YYYY-MM-DD` (backfills a missing day).<br>• `python production_collector.py --dry-run` (simulates extraction without making live API calls). |
| **`merge_to_archive.py`** | **Oracle VM** | **Manual (Weekly / Monthly)** | 1. Scans `data/incoming/` for all pending date folders.<br>2. Streams into DuckDB (capped at 400 MB RAM for 1 GB VM).<br>3. Deduplicates timestamps and appends to master yearly files in `archive/`.<br>4. Auto rolls over to `2027` files when the year changes.<br>5. **Moves merged folders from `data/incoming/` to `data/processed/`**.<br>6. Sends Telegram merge summary. |
| **`check_gaps.py`** | **Oracle VM** | **Manual (Weekly / As Needed)** | Audits expected NSE/MCX trading days against `archive/audit_calendar.csv` & disk folders, flags missing/partial days, and repairs them with `--fill` before options expire. |
| **`download_from_oracle.py`** | **Local Laptop (Mac)** | **Manual (On-Demand)** | Securely pulls data from Oracle VM to your local computer via SSH/rsync:<br>`python download_from_oracle.py --host <IP> --key ~/.ssh/oracle_vm.key --target archive` |
| **`deploy_to_oracle.py`** | **Local Laptop (Mac)** | **Manual (On-Demand)** | Uploads local code, configs, and calendars from your laptop directly to the Oracle VM in seconds (No Git required):<br>`python deploy_to_oracle.py --host <IP> --key ~/.ssh/oracle_vm.key` |

---

## 2. System Coverage & Schemas

### Coverage:
- **Indices (NSE & BSE):**
  - **Options:** NIFTY, BANKNIFTY, SENSEX across all active expiries $\le 35$ days, 25 strikes each side of ATM (50 strikes per expiry).
  - **Futures:** Continuous Near (I), Next (II), Far (III) monthly contracts.
  - **Spot:** 1-minute OHLCV index candles (Nifty 50, Nifty Bank, Sensex).
- **NIFTY 50 Stocks:**
  - **Futures:** Near (I) and Next (II) month contracts for all 50 constituents.
  - **Options:** Current month expiry, 10 strikes around ATM (20 strikes per stock).
- **MCX Commodities:**
  - **Futures:** CRUDEOIL, NATURALGAS, GOLD, SILVER, COPPER, ZINC (Near & Next month).
  - **Options:** CRUDEOIL, NATURALGAS (Current month, 10 strikes around ATM).

---

### Schemas (Zero Redundant Columns):

#### Options Schema (15 columns):
`Expiry_Rank` and `Is_Expiry_Day` are excluded. In quantitative backtesting, `Trading_DTE == 0` is the single universal check for Expiry Day.
```
Ticker, Date, Time, Open, High, Low, Close, Volume, OpenInterest, Underlying, Expiry, Strike, OptionType, Trading_DTE, Calendar_DTE
```

#### Futures Schema (13 columns):
`SourceFile` is excluded.
```
Ticker, Date, Time, Open, High, Low, Close, Volume, OpenInterest, Underlying, ContractSeries, Trading_DTE, Calendar_DTE
```

#### Spot Schema (6 columns):
```
timestamp, Open, High, Low, Close, Volume
```

---

## 3. Directory & Folder Hierarchy

Data is organized strictly folder-wise during extraction and archiving:

```
fyres_options/
├── data/
│   ├── incoming/                         <-- Daily extractions write strictly here
│   │   └── date=YYYY-MM-DD/
│   │       ├── indices/
│   │       │   ├── options_nse.parquet
│   │       │   ├── options_bse.parquet
│   │       │   ├── futures.parquet
│   │       │   └── spot/
│   │       │       ├── spot_Nifty 50.csv
│   │       │       ├── spot_Nifty Bank.csv
│   │       │       └── spot_Sensex.csv
│   │       ├── stocks/
│   │       │   ├── futures.parquet
│   │       │   └── options.parquet
│   │       └── mcx/
│   │           ├── futures.parquet
│   │           └── options.parquet
│   │
│   └── processed/                        <-- Daily folders relocated here after merge
│       └── date=YYYY-MM-DD/
│
├── archive/                              <-- Yearly Master Archives (DuckDB merged)
│   ├── indices/
│   │   ├── NSE_INDEX_OPTIONS_2026.parquet
│   │   ├── BSE_INDEX_OPTIONS_2026.parquet
│   │   ├── INDEX_FUTURES_2026.parquet
│   │   └── spot/
│   │       ├── Nifty 50.csv
│   │       ├── Nifty Bank.csv
│   │       └── Sensex.csv
│   ├── stocks/
│   │   ├── STOCK_OPTIONS_2026.parquet
│   │   └── STOCK_FUTURES_2026.parquet
│   ├── mcx/
│   │   ├── MCX_OPTIONS_2026.parquet
│   │   └── MCX_FUTURES_2026.parquet
│   ├── ingestion_journal.jsonl          <-- Complete audit trace of every run
│   └── audit_calendar.csv               <-- Day-by-day ingestion ledger
│
├── config/
│   ├── holidays_nse.json                <-- Self-healing NSE trading calendar
│   └── holidays_mcx.json                <-- Self-healing MCX trading calendar
└── systemd/                             <-- Linux systemd service & timer units
```

---

## 4. Manual Batch Archive Merge Workflow

The daily collector **never touches or risks corrupting master yearly archives**. Daily extractions sit cleanly in `data/incoming/`.

When you want to merge incoming files into the master archive, run on the VM:

```bash
# 1. Preview changes without modifying files (Dry-Run):
python merge_to_archive.py --dry-run

# 2. Execute the merge:
python merge_to_archive.py

# 3. Or merge a specific single date:
python merge_to_archive.py --date 2026-11-20
```

---

## 5. Single-Command Manual Backfill

If an extraction was missed (e.g., system downtime or maintenance), backfill the entire day across all segments with a single command on the VM:

```bash
python production_collector.py --date 2026-11-20
```

---

## 6. One-Click Oracle VM Deployment (Git-Free)

### Step 1: Copy files from your Laptop to the Oracle VM
Run this command from your local Mac terminal:
```bash
python deploy_to_oracle.py --host <ORACLE_VM_IP> --key ~/.ssh/oracle_vm.key
```

### Step 2: On the Oracle VM (One-Time Setup)
SSH into the VM:
```bash
ssh -i ~/.ssh/oracle_vm.key ubuntu@<ORACLE_VM_IP>
```

Run these setup commands inside the VM:
```bash
cd /home/ubuntu/fyres_options

# 1. Install Python environment & dependencies
sudo apt update && sudo apt install -y python3-venv python3-pip rsync
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 2. Configure .env with your credentials
cp .env.example .env
nano .env

# 3. One-Click Systemd Setup (Creates 4GB Swapfile & activates extraction timers)
./systemd/setup_oracle_vm.sh
```
