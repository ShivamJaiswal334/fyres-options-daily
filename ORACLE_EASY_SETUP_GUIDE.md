# Complete Step-by-Step Oracle Cloud Guide (Zero Confusion)

This guide takes you from an empty Oracle Cloud account to a fully automated, unattended market data pipeline. **No Git is used or needed anywhere.**

---

## 1. Complete Script Procedure & Operational Workflow

Here is how the whole system connects together, showing which script runs at which stage, who runs it, and what it does:

### Visual Execution Architecture:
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

## 2. Complete Script Reference & Procedure Table

| Script Name | Where to Run | How It Runs | What It Does (Procedure & Details) |
| :--- | :---: | :---: | :--- |
| **`run_equity.sh`** | **Oracle VM** | **Automatic**<br>(16:30 IST Mon–Fri via systemd) | **Automated Equity Runner:**<br>1. Loads environment (`.env`) and activates Python virtualenv (`.venv`).<br>2. Calls `login.py` to ensure fresh daily FYERS access token via TOTP.<br>3. Runs `production_collector.py --segment equity`.<br>4. Extracts Indices (Options 25 strikes around ATM, Near/Next/Far Futures, Spot) and NIFTY 50 Stocks (Near/Next Futures, ATM Options).<br>5. Enriches records with `Trading_DTE` & `Calendar_DTE`.<br>6. Saves to `data/incoming/date=YYYY-MM-DD/indices/` and `stocks/`.<br>7. Sends summary notification to Telegram. |
| **`run_mcx.sh`** | **Oracle VM** | **Automatic**<br>(23:45 IST Mon–Fri via systemd) | **Automated MCX Runner:**<br>1. Activates `.venv` and ensures fresh FYERS token via `login.py`.<br>2. Runs `production_collector.py --segment mcx` after MCX market closes.<br>3. Extracts 6 Commodity Futures (Crude, NatGas, Gold, Silver, Copper, Zinc) and Crude/NatGas Options.<br>4. Enriches with MCX calendar DTE.<br>5. Saves to `data/incoming/date=YYYY-MM-DD/mcx/`.<br>6. Sends summary notification to Telegram. |
| **`login.py`** | **Oracle VM** | **Manual or Automated** | **Headless FYERS Authentication:**<br>Uses your `FY_ID`, `APP_ID`, `PIN`, and `TOTP_SECRET` to automatically generate a fresh `fyers_access_token.json`. No human OTP input needed. |
| **`production_collector.py`** | **Oracle VM** | **Manual / Scheduled** | **Core Extraction Engine:**<br>• `python production_collector.py` (extracts today).<br>• `python production_collector.py --date YYYY-MM-DD` (backfills a specific missing day).<br>• `python production_collector.py --dry-run` (simulates extraction without live calls or disk writes). |
| **`merge_to_archive.py`** | **Oracle VM** | **Manual (Weekly / Monthly)** | **Manual Batch Archive Merger:**<br>1. Acquires 1 GB RAM overlap lock (prevents running simultaneously with collector).<br>2. Scans `data/incoming/` for all pending date folders.<br>3. Streams into DuckDB (capped at 400 MB RAM for 1 GB VM).<br>4. Deduplicates timestamps and appends to master yearly files in `archive/`.<br>5. Auto rolls over to `2027` files when the year changes.<br>6. **Moves merged folders from `data/incoming/` to `data/processed/`**.<br>7. Sends Telegram merge summary. |
| **`check_gaps.py`** | **Oracle VM** | **Manual (Weekly / As Needed)** | **Missing-Day Detector & Auto-Backfill:**<br>1. Compares expected NSE/MCX trading days against `audit_calendar.csv` and disk folders.<br>2. Lists any missing or partial days (`python check_gaps.py --from YYYY-MM-DD`).<br>3. Automatically repairs missing/partial days before options expire (`python check_gaps.py --from YYYY-MM-DD --fill`). |
| **`download_from_oracle.py`** | **Local Laptop (Mac)** | **Manual (On-Demand)** | **Data Downloader:**<br>Run on your Mac to download yearly master archives, processed data, or logs from the Oracle VM via secure SSH/rsync:<br>`python download_from_oracle.py --host <IP> --key ~/.ssh/oracle_vm.key --target archive` |
| **`deploy_to_oracle.py`** | **Local Laptop (Mac)** | **Manual (On-Demand)** | **Code Uploader:**<br>Run on your Mac to upload local code, configs, and calendars directly to the Oracle VM in seconds (No Git required):<br>`python deploy_to_oracle.py --host <IP> --key ~/.ssh/oracle_vm.key` |

---

## 3. Step-by-Step: Create Your Always-Free Oracle Cloud VM

1. Log in to your **[Oracle Cloud Console](https://cloud.oracle.com/)**.
2. Click the top-left navigation menu (hamburger icon `☰`) -> **Compute** -> **Instances**.
3. Click the blue **Create instance** button.
4. Fill in these exact settings:
   - **Name:** `fyers-data-vm`
   - **Placement:** Leave as default (Availability Domain 1).
   - **Image and Shape:**
     - Click **Change Image**: Select **Ubuntu** -> **Ubuntu 22.04 LTS** (or 24.04).
     - Click **Change Shape**: Select **AMD** -> **VM.Standard.E2.1.Micro** (Always Free Eligible, 1 OCPU, 1 GB RAM).
   - **Networking:** Leave default (creates a new VCN and assigns a Public IP).
   - **Add SSH keys:**
     - Select **Generate a key pair for me**.
     - Click **Save private key** (downloads a `.key` file to your Mac, e.g., `ssh-key-2026.key`). **Keep this safe!**
   - **Boot Volume (VERY IMPORTANT):**
     - Click **Show advanced options** at the bottom.
     - Check **Specify a custom boot volume size**.
     - Enter **`200`** GB (Oracle Always Free gives you up to 200 GB NVMe SSD for free!).
5. Click the blue **Create** button.
6. Wait 1–2 minutes until the status icon turns **Green (Running)**.
7. Under **Instance access**, copy the **Public IP Address** (e.g. `129.153.45.67`).

---

## 4. Connect from Your Mac to the Oracle VM

1. Open **Terminal** on your Mac.
2. Move the downloaded key to your `.ssh` directory and set strict permissions:
   ```bash
   mkdir -p ~/.ssh
   mv ~/Downloads/ssh-key-*.key ~/.ssh/oracle_vm.key
   chmod 400 ~/.ssh/oracle_vm.key
   ```
3. Test your SSH connection:
   ```bash
   ssh -i ~/.ssh/oracle_vm.key ubuntu@<YOUR_ORACLE_PUBLIC_IP>
   ```
   *(Type `yes` when prompted about host authenticity).*
4. Once you see `ubuntu@fyers-data-vm:~$`, type `exit` to return to your Mac terminal.

---

## 5. Copy Project Files from Mac to Oracle VM (1 Command)

From your Mac terminal in your project directory:

```bash
python deploy_to_oracle.py --host <YOUR_ORACLE_PUBLIC_IP> --key ~/.ssh/oracle_vm.key
```
*(This transfers all code, configs, calendars, and setup scripts to `/home/ubuntu/fyres_options/` on the VM directly via secure SSH).*

---

## 6. One-Time VM Setup (Takes 2 Minutes)

SSH back into your Oracle VM:
```bash
ssh -i ~/.ssh/oracle_vm.key ubuntu@<YOUR_ORACLE_PUBLIC_IP>
```

Run these commands inside the VM:

```bash
# 1. Navigate to the project folder
cd /home/ubuntu/fyres_options

# 2. Install Python virtual environment & system tools
sudo apt update && sudo apt install -y python3-venv python3-pip rsync

# 3. Create and activate Python virtual environment
python3 -m venv .venv
source .venv/bin/activate

# 4. Install project packages
pip install -r requirements.txt

# 5. Create and fill your .env credentials
cp .env.example .env
nano .env
```
*(In `nano`, paste your real `APP_ID`, `APP_SECRET`, `FY_ID`, `PIN`, `TOTP_SECRET`, `TELEGRAM_BOT_TOKEN`, and `TELEGRAM_CHAT_ID`. Press `Ctrl+O` then `Enter` to save, and `Ctrl+X` to exit).*

```bash
# 6. Run the One-Click Setup Script
./systemd/setup_oracle_vm.sh
```

### What `setup_oracle_vm.sh` does automatically:
1. Creates a **4 GB Swapfile** on the SSD (protects the 1 GB RAM from ever crashing).
2. Installs and starts the automated daily extraction timers:
   - **Equity Timer:** Runs at **16:30 IST** Mon–Fri.
   - **MCX Timer:** Runs at **23:45 IST** Mon–Fri.

---

## 7. How You Use It Everyday

1. **Daily (100% Automated):**
   - At **16:30 IST**, the VM automatically wakes up, logs in to FYERS, extracts Indices, Stocks, and Spot into `data/incoming/`, and pings your Telegram with a clean summary.
   - At **23:45 IST**, the VM automatically extracts MCX Commodities into `data/incoming/`, and pings your Telegram.
   - **You do nothing.**

2. **Weekly / Monthly (Whenever you choose):**
   - SSH into the VM:
     ```bash
     ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74
     cd fyres_options && source .venv/bin/activate
     python merge_to_archive.py
     ```
   - All pending days merge into the master files and move to `data/processed/`.

3. **Pulling to Your Laptop:**
   - From your Mac terminal:
     ```bash
     python3 download_from_oracle.py --host 129.154.240.74 --key ~/.ssh/oracle_vm.key --target archive
     ```


---

## 8. Troubleshooting & Real Setup Issues Solved (Easy Language)

Here is every issue encountered during the real setup, why it happened in plain language, and the exact command or fix that solved it:

### 1. Extra Quotes Error (`login.py: No such file or directory`)
* **What happened:** Running `python '"/Users/.../login.py"'` gave `[Errno 2] No such file or directory`.
* **Why:** Having double quotes inside single quotes made Python look for a file whose name literally contained quote characters.
* **Exact Command That Fixed It:**
  ```bash
  python login.py
  ```

---

### 2. Hundreds of `-300 Invalid symbol provided` Errors in Terminal
* **What happened:** Stock options printed lots of warnings and retried 4 times for symbols like `BAJAJFINSV26NOV2550PE` and `BAJFINANCE26NOV2400CE`.
* **Why:**
  1. The cached symbol list on disk was outdated (from September), so the code fell back to guessing strike prices around ₹2,500.
  2. `call_with_retry` retried each non-existent symbol 4 times with backoff delays.
  3. The regex missed `&` in `M&M`.
* **What Fixed It:**
  - Updated `futures_symbols.py` and `mcx_symbols.py` to auto-download fresh symbol masters daily.
  - Removed the fake ₹2,500 strike fallback in `stock_symbols.py` and added `&` support.
  - Updated `fyers_common.py` so `code: -300` aborts immediately without retrying.

---

### 3. Telegram Summary Said `PARTIAL`
* **What happened:** Even though 481,584 rows downloaded for Stocks and MCX, Telegram showed `Status: PARTIAL`.
* **Why:** `futures_collector.py` didn't allow overwriting `indices/futures.parquet` when re-running on the same date, throwing `Refusing to overwrite`.
* **What Fixed It:** Enabled `overwrite=True` in `futures_collector.py` and updated `send_to_telegram.py` to print exact error details whenever an issue happens.

---

### 4. SSH Key Move Error on Mac (`is not a directory`)
* **What happened:** Running `mv ~/Downloads/ssh-key-*.key ~/.ssh/oracle_vm.key` gave `is not a directory`.
* **Why:** Using the `*` wildcard made Mac's `mv` command think you were moving multiple files into a folder instead of renaming one file.
* **Exact Commands That Fixed It:**
  ```bash
  cp /Users/archanachauhan/Downloads/ssh-key-2026-11-26.key ~/.ssh/oracle_vm.key
  chmod 400 ~/.ssh/oracle_vm.key
  ```

---

### 5. SSH `Permission denied (publickey)` Using `ubuntu@`
* **What happened:** `ssh -i ~/.ssh/oracle_vm.key ubuntu@129.154.240.74` failed with `Permission denied`.
* **Why:** The VM was created with **Oracle Linux**, where the default username is **`opc`** (Oracle Public Cloud), not `ubuntu`.
* **Exact Command That Fixed It:**
  ```bash
  ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74
  ```
  *(Also updated `deploy_to_oracle.py`, `download_from_oracle.py`, and `systemd/setup_oracle_vm.sh` to automatically support `opc`).*

---

### 6. `zsh: command not found: python` on Mac
* **What happened:** Running `python deploy_to_oracle.py ...` on Mac gave `command not found: python`.
* **Why:** Modern Macs use `python3` instead of `python`.
* **Exact Command That Fixed It:**
  ```bash
  python3 deploy_to_oracle.py --host 129.154.240.74 --key ~/.ssh/oracle_vm.key
  ```

---

### 7. Oracle VM Disk Showed 47 GB Instead of 200 GB
* **What happened:** Oracle Cloud Console showed 47 GB storage.
* **Why:** Oracle defaults new Linux instances to 46.6 GB (rounded to 47 GB) if custom size isn't set.
* **Why It's Fine & How to Expand Anytime:** 47 GB is already enough for ~4–5 years of compressed Parquet archives (~3–5 GB/year). To expand to 200 GB anytime, edit the Boot Volume size in Oracle Console to `200`, then run:
  ```bash
  sudo /usr/libexec/oci-growfs -y
  ```

---

### 8. Terminal Froze / Spun Forever During `pip install`
* **What happened:** `pip install -r requirements.txt` hung for over an hour on the 1 GB RAM VM running Python 3.9.25.
* **Why:**
  1. Without extra virtual memory (swap), unpacking large libraries on 1 GB RAM freezes the VM.
  2. Default Python 3.9 forced `pip` into endless dependency backtracking.
  3. `requirements.txt` had overly strict version pins.
* **Exact Commands That Fixed It:**
  1. Create a 4 GB Swapfile **before** installing packages:
     ```bash
     sudo dd if=/dev/zero of=/swapfile bs=1M count=4096
     sudo chmod 600 /swapfile
     sudo mkswap /swapfile
     sudo swapon /swapfile
     echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab
     ```
  2. Install Python 3.11 (or use `uv`) and install with `--no-cache-dir --prefer-binary`:
     ```bash
     sudo dnf install -y python3.11
     python3.11 -m venv .venv
     source .venv/bin/activate
     pip install --no-cache-dir --prefer-binary -r requirements.txt
     ```

---

### 9. Final Commands That Completed & Verified Setup
```bash
./systemd/setup_oracle_vm.sh
python login.py
python production_collector.py --dry-run
```
**Verified Output:**
```text
[DRY RUN SUCCESS] All components, schemas, calendars, and formulas verified.
```


---

## 9. Copy-Paste Command Cheat Sheet (All Scenarios)

All commands below use your exact Oracle VM IP (`129.154.240.74`), SSH key (`~/.ssh/oracle_vm.key`), and user (`opc`), so you can **copy and paste directly** into your Terminal.

### A. Connect & Deploy (Run from your Mac)
```bash
# 1. Log into your Oracle VM
ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74

# 2. Upload any updated code/config from Mac to Oracle VM (takes ~2s)
cd "/Users/archanachauhan/Downloads/fyres_options_working copy"
python3 deploy_to_oracle.py --host 129.154.240.74 --key ~/.ssh/oracle_vm.key
```

---

### B. Check Saved Data & Row Counts (Run from your Mac — 1 line!)
```bash
# 1. List all incoming daily folders and file sizes
ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74 "ls -lhR ~/fyres_options/data/incoming/"

# 2. List all merged yearly master archives
ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74 "ls -lhR ~/fyres_options/archive/"

# 3. View your daily Audit Summary Table (Date, Status, Rows)
ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74 "cat ~/fyres_options/archive/audit_calendar.csv"

# 4. Check exact row counts & columns inside every incoming Parquet file
ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74 'cd ~/fyres_options && .venv/bin/python -c "import pandas as pd, glob; [print(f\"{f}: {len(pd.read_parquet(f)):,} rows ({len(pd.read_parquet(f).columns)} cols)\") for f in sorted(glob.glob(\"data/incoming/date=*/*/*.parquet\"))]"'
```

---

### C. Check Timers & Watch Live Logs (Run from your Mac or inside VM)
```bash
# 1. Check when the next automatic Equity & MCX runs will trigger
ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74 "systemctl list-timers | grep fyers"

# 2. Check Equity service status
ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74 "sudo systemctl status fyers-equity.service"

# 3. Watch live Equity extraction logs (press Ctrl+C to stop watching)
ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74 "tail -f ~/fyres_options/logs/equity_systemd.log"

# 4. Watch live MCX extraction logs (press Ctrl+C to stop watching)
ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74 "tail -f ~/fyres_options/logs/mcx_systemd.log"

# 5. View the last 50 lines of detailed collector logs
ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74 "tail -n 50 ~/fyres_options/logs/production_collector.log"
```

---

### D. Run or Backfill Data Manually (Inside the VM)
First, enter the VM and activate Python:
```bash
ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74
cd ~/fyres_options && source .venv/bin/activate
```

Then run whichever scenario you need:
```bash
# 1. Dry-Run Simulation (checks everything without calling live data or writing files)
python production_collector.py --dry-run

# 2. Collect today's data across ALL segments (Indices + Stocks + Spot + MCX)
python production_collector.py

# 3. Collect ONLY Equity (Indices + Stocks + Spot) for today
python production_collector.py --segment equity

# 4. Collect ONLY MCX Commodities for today
python production_collector.py --segment mcx

# 5. Backfill a specific missed date (e.g., 2026-11-26)
python production_collector.py --date 2026-11-26

# 6. Backfill a range of missed dates
python production_collector.py --start-date 2026-11-20 --end-date 2026-11-26

# 7. Trigger the official background service immediately (runs in background)
sudo systemctl start fyers-equity.service
sudo systemctl start fyers-mcx.service

# 8. Audit & Auto-Backfill any missing/partial trading days
python check_gaps.py --from 2026-11-25
python check_gaps.py --from 2026-11-25 --fill
```

---

### E. Merge Daily Data into Yearly Master Archives (Inside the VM)
```bash
ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74
cd ~/fyres_options && source .venv/bin/activate

# 1. Preview what will be merged (safe simulation, makes no changes)
python merge_to_archive.py --dry-run

# 2. Merge all incoming days into archive/, move daily folders to data/processed/, and safely prune processed folders > 60 days old
python merge_to_archive.py
```

---

### F. Download Data from Oracle VM to Your Mac (Run from your Mac)
```bash
cd "/Users/archanachauhan/Downloads/fyres_options_working copy"

# 1. Download merged yearly Master Archives
python3 download_from_oracle.py --host 129.154.240.74 --key ~/.ssh/oracle_vm.key --target archive

# 2. Download unmerged daily Incoming folders
python3 download_from_oracle.py --host 129.154.240.74 --key ~/.ssh/oracle_vm.key --target incoming

# 3. Download processed daily folders
python3 download_from_oracle.py --host 129.154.240.74 --key ~/.ssh/oracle_vm.key --target processed

# 4. Upload a specific date folder from Mac to Oracle VM (e.g., if extracted locally)
# Replace 2026-11-26 (and subfolder like indices/ or remove subfolder to sync whole date)
ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74 "mkdir -p ~/fyres_options/data/incoming/date=2026-11-26/indices" && \
rsync -avzP --exclude "*.zip" \
  -e "ssh -i ~/.ssh/oracle_vm.key" \
  "/Users/archanachauhan/Downloads/fyres_options_working copy/data/incoming/date=2026-11-26/indices/" \
  opc@129.154.240.74:/home/opc/fyres_options/data/incoming/date=2026-11-26/indices/
```

---

### G. System Health, Auth & Telegram Tests
```bash
# 1. Check VM Disk Space & RAM/Swap usage
ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74 "df -h / && free -h"

# 2. Test automated FYERS TOTP login
ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74 "cd ~/fyres_options && .venv/bin/python login.py"

# 3. Send a test notification to Telegram
ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74 "cd ~/fyres_options && .venv/bin/python send_to_telegram.py"
```


---

## 10. How to Investigate Any Flag (`⚠️` or `🚨`) in Telegram

Whenever Telegram shows a warning (`⚠️ PARTIAL`, low candle count) or crash alert (`🚨`), use these exact 1-line commands from your **Mac terminal** to find the root cause in seconds:

### 1. Flag: `⚠️ PARTIAL` or `⚠️ failed_contracts` or `🚨 FAILED`
```bash
# Step A: Check the exact error recorded in the ingestion journal
ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74 "tail -n 3 ~/fyres_options/archive/ingestion_journal.jsonl"

# Step B: Show the last 30 ERROR / FAILED lines from the collector log
ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74 "grep -E 'ERROR|FAILED|CRITICAL' ~/fyres_options/logs/production_collector.log | tail -n 30"
```

### 2. Flag: `🚨 Equity/MCX Runner Failed` or `🚨 Pipeline Crashed`
```bash
# Check Equity shell log
ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74 "tail -n 40 ~/fyres_options/logs/equity_systemd.log"

# Check MCX shell log
ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74 "tail -n 40 ~/fyres_options/logs/mcx_systemd.log"
```
* **If it failed during `login.py`:** Check `.env` credentials (`FY_ID`, `PIN`, `TOTP_SECRET`, `APP_SECRET`) and test manually:
  `ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74 "cd ~/fyres_options && .venv/bin/python login.py"`

### 3. Flag: `⚠️ Candle Count Low` (e.g., `Nifty 50 Spot: 210/375`)
* **Check if it was a half-day / Muhurat trading session** (if yes, ignore — data is complete).
* **Otherwise, check for rate limits or failed contracts:**
  ```bash
  ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74 "grep -E '429|FAILED' ~/fyres_options/logs/production_collector.log | tail -n 30"
  ```
* **To repair/re-download only missing parts without wasting API quota (`--resume` skips finished files & resumes checkpoints):**
  ```bash
  ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74 "cd ~/fyres_options && source .venv/bin/activate && python production_collector.py --date YYYY-MM-DD --resume"
  ```

### 4. Flag: No Telegram Message Arrived After 17:45 IST (Equity) or 23:55 IST (MCX)
```bash
# Check timer schedule and service status
ssh -i ~/.ssh/oracle_vm.key opc@129.154.240.74 "systemctl list-timers | grep fyers; sudo systemctl status fyers-equity.service"
```
