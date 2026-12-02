#!/usr/bin/env bash
set -euo pipefail

# Project root directory
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${SCRIPT_DIR}"

# Ensure logs directory exists and log both to file and journald
mkdir -p logs
exec > >(tee -a logs/mcx_systemd.log) 2>&1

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
    echo "ERROR: run_mcx.sh failed at line ${line_no} (exit code ${exit_code})"
    python send_to_telegram.py --error \
        --title "MCX Runner Failed" \
        --context "run_mcx.sh line ${line_no} (exit ${exit_code})" \
        --message "Shell script aborted! Check ~/fyres_options/logs/mcx_systemd.log on Oracle VM." || true
    exit "${exit_code}"
}
trap 'on_error $? $LINENO' ERR

echo "=========================================================="
echo "Starting MCX Commodity Extraction: $(date)"
echo "=========================================================="

# Authenticate or ensure fresh daily token (TOTP automated)
python login.py

# Run MCX Commodity Extraction
python production_collector.py --segment mcx

echo "MCX Commodity Extraction Complete: $(date)"
