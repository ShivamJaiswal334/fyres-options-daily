#!/usr/bin/env bash
set -euo pipefail

# Project root directory
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${SCRIPT_DIR}"

# Ensure logs directory exists and log both to file and journald
mkdir -p logs
exec > >(tee -a logs/equity_systemd.log) 2>&1

# Activate virtual environment
if [ -d .venv ]; then
    source .venv/bin/activate
fi

# Load environment variables safely
if [ -f .env ]; then
    set -a
    source .env
    set +a
fi

# Fail-safe error trap: notify Telegram if login.py or runner crashes before Python handles it
on_error() {
    local exit_code=$1
    local line_no=$2
    echo "ERROR: run_equity.sh failed at line ${line_no} (exit code ${exit_code})"
    python send_to_telegram.py --error \
        --title "Equity Runner Failed" \
        --context "run_equity.sh line ${line_no} (exit ${exit_code})" \
        --message "Shell script aborted! Check ~/fyres_options/logs/equity_systemd.log on Oracle VM." || true
    exit "${exit_code}"
}
trap 'on_error $? $LINENO' ERR

echo "=========================================================="
echo "Starting Equity Extraction (Indices + Stocks + Spot): $(date)"
echo "=========================================================="

# Authenticate or ensure fresh daily token (TOTP automated)
python login.py

# Run Equity Extraction (Indices + Stocks + Spot)
python production_collector.py --segment equity

echo "Equity Extraction Complete: $(date)"
