#!/usr/bin/env bash
# ==============================================================================
# One-Click Setup Script for Oracle Cloud Always Free VM (Ubuntu)
# Configures 4GB Swap, installs systemd timers, and prepares project dirs.
# ==============================================================================
set -euo pipefail

echo "=========================================================="
echo "Configuring Oracle Cloud VM for FYERS Data Pipeline"
echo "=========================================================="

# 1. 4 GB Swap Space (Essential for 1 GB RAM VM to prevent OOM)
if [ ! -f /swapfile ]; then
    echo "[1/4] Creating 4 GB Swapfile on NVMe SSD..."
    sudo fallocate -l 4G /swapfile || sudo dd if=/dev/zero of=/swapfile bs=1M count=4096
    sudo chmod 600 /swapfile
    sudo mkswap /swapfile
    sudo swapon /swapfile
    echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab
    echo "Swapfile created and enabled."
else
    echo "[1/4] Swapfile already exists."
fi

# 2. Prepare directories and execution permissions
echo "[2/4] Preparing directories and setting execution permissions..."
mkdir -p logs data/incoming data/processed archive cache
chmod +x run_equity.sh run_mcx.sh

# 3. Copy systemd units and adapt to current user and directory
echo "[3/4] Installing systemd services and timers for user $(whoami)..."
CURRENT_USER=$(whoami)
PROJECT_DIR=$(pwd)

sed -e "s|User=ubuntu|User=${CURRENT_USER}|g" \
    -e "s|/home/ubuntu/fyres_options|${PROJECT_DIR}|g" \
    systemd/fyers-equity.service | sudo tee /etc/systemd/system/fyers-equity.service > /dev/null

sudo cp systemd/fyers-equity.timer /etc/systemd/system/

sed -e "s|User=ubuntu|User=${CURRENT_USER}|g" \
    -e "s|/home/ubuntu/fyres_options|${PROJECT_DIR}|g" \
    systemd/fyers-mcx.service | sudo tee /etc/systemd/system/fyers-mcx.service > /dev/null

sudo cp systemd/fyers-mcx.timer /etc/systemd/system/

sudo systemctl daemon-reload
sudo systemctl enable --now fyers-equity.timer
sudo systemctl enable --now fyers-mcx.timer

echo "[4/4] Active Systemd Timers:"
systemctl list-timers | grep fyers || true

echo "=========================================================="
echo "Oracle VM Setup Complete! Timers are active."
echo "=========================================================="
