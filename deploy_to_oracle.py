"""Deploy FYERS Data Pipeline directly from Laptop to Oracle Cloud VM (No Git).

Copies all code, configs, calendars, and systemd units directly to your
Oracle VM over secure SSH/rsync.
"""

from __future__ import annotations

import argparse
import os
import subprocess
from pathlib import Path

DEFAULT_REMOTE_USER = "opc"
DEFAULT_REMOTE_DIR = "/home/opc/fyres_options"


def main():
    parser = argparse.ArgumentParser(description="Upload project files directly to Oracle VM (Git-Free)")
    parser.add_argument("--host", help="Oracle VM Public IP Address")
    parser.add_argument("--key", default="~/.ssh/id_rsa", help="Path to SSH private key (default: ~/.ssh/id_rsa)")
    parser.add_argument("--user", default=DEFAULT_REMOTE_USER, help="Remote SSH user (default: ubuntu)")
    parser.add_argument("--dest", default=DEFAULT_REMOTE_DIR, help="Remote destination directory")
    args = parser.parse_args()

    host = args.host or os.getenv("ORACLE_VM_HOST")
    if not host:
        host = input("Enter Oracle VM Public IP: ").strip()

    key = str(Path(args.key).expanduser().resolve())
    if not Path(key).exists():
        key = input(f"SSH key not found at {key}. Enter path to private key: ").strip()
        key = str(Path(key).expanduser().resolve())

    # Local project directory
    local_dir = str(Path(__file__).parent.resolve()) + "/"

    print(f"\n[DEPLOY] Syncing files to {args.user}@{host}:{args.dest} ...\n")

    cmd = [
        "rsync",
        "-avzP",
        "--delete",
        "--exclude", ".venv",
        "--exclude", "venv",
        "--exclude", "__pycache__",
        "--exclude", "*.pyc",
        "--exclude", ".git",
        "--exclude", "data/incoming",
        "--exclude", "data/processed",
        "--exclude", "archive",
        "--exclude", "cache",
        "--exclude", "logs",
        "--exclude", "fyers_access_token.json",
        "--exclude", "fyersApi.log",
        "--exclude", "fyersRequests.log",
        "--exclude", ".DS_Store",
        "-e", f"ssh -i '{key}' -o StrictHostKeyChecking=no",
        local_dir,
        f"{args.user}@{host}:{args.dest}/",
    ]

    ret = subprocess.call(cmd)
    if ret == 0:
        print("\n[SUCCESS] All files copied directly to Oracle VM.")
        print(f"You can now SSH into your VM: ssh -i '{key}' {args.user}@{host}")
    else:
        print(f"\n[ERROR] Sync failed with exit code {ret}.")


if __name__ == "__main__":
    main()
