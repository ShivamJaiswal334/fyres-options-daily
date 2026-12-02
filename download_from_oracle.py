"""Oracle Cloud to Local Machine Downloader.

Run this script on your laptop/Mac to pull historical data, yearly archives,
or logs directly from your Oracle Always Free VM.

Features:
- Transfers via rsync/sftp over secure SSH.
- Resumes interrupted transfers automatically.
- Allows selective download of Archives, Processed Data, Incoming Data, or Logs.

Usage:
  python download_from_oracle.py --host <VM_IP> --key ~/.ssh/id_rsa --target archive
  python download_from_oracle.py (interactive mode)
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path

DEFAULT_REMOTE_USER = "opc"
DEFAULT_REMOTE_DIR = "/home/opc/fyres_options"


def run_rsync(
    remote_host: str,
    key_path: str,
    remote_path: str,
    local_path: str,
    remote_user: str = DEFAULT_REMOTE_USER,
) -> int:
    """Execute rsync with progress and resume support."""
    key_path_expanded = str(Path(key_path).expanduser().resolve())
    Path(local_path).mkdir(parents=True, exist_ok=True)

    ssh_cmd = f"ssh -i '{key_path_expanded}' -o StrictHostKeyChecking=no"
    source = f"{remote_user}@{remote_host}:{remote_path}"

    cmd = [
        "rsync",
        "-avzP",
        "-e",
        ssh_cmd,
        source,
        str(local_path),
    ]

    print(f"\n[SYNC] Starting transfer from {source} -> {local_path} ...\n")
    return subprocess.call(cmd)


def main():
    parser = argparse.ArgumentParser(description="Download FYERS data from Oracle VM to Local Machine")
    parser.add_argument("--host", help="Oracle VM Public IP Address")
    parser.add_argument("--key", default="~/.ssh/id_rsa", help="Path to SSH private key (default: ~/.ssh/id_rsa)")
    parser.add_argument("--user", default=DEFAULT_REMOTE_USER, help="Remote SSH user (default: ubuntu)")
    parser.add_argument("--remote-dir", default=DEFAULT_REMOTE_DIR, help="Remote project directory")
    parser.add_argument(
        "--target",
        choices=["archive", "processed", "incoming", "logs", "all"],
        help="Target data segment to download",
    )
    parser.add_argument("--dest", default="./downloaded_data", help="Local destination directory")
    args = parser.parse_args()

    host = args.host or os.getenv("ORACLE_VM_HOST")
    if not host:
        host = input("Enter Oracle VM Public IP: ").strip()

    key = args.key
    if not Path(key).expanduser().exists():
        key = input(f"SSH key not found at {key}. Enter path to private key: ").strip()

    target = args.target
    if not target:
        print("\nSelect data to download:")
        print("  1) Master Yearly Archives (archive/)")
        print("  2) Processed Daily Historical Data (data/processed/)")
        print("  3) Incoming Daily Data (data/incoming/)")
        print("  4) Logs & Audit Journals (logs/ + archive/audit_calendar.csv)")
        print("  5) Everything")
        choice = input("Enter choice [1-5]: ").strip()
        target = {
            "1": "archive",
            "2": "processed",
            "3": "incoming",
            "4": "logs",
            "5": "all",
        }.get(choice, "archive")

    dest_base = Path(args.dest)
    dest_base.mkdir(parents=True, exist_ok=True)

    if target == "archive":
        remote_src = f"{args.remote_dir}/archive/"
        local_dst = dest_base / "archive"
        run_rsync(host, key, remote_src, str(local_dst), args.user)

    elif target == "processed":
        remote_src = f"{args.remote_dir}/data/processed/"
        local_dst = dest_base / "data/processed"
        run_rsync(host, key, remote_src, str(local_dst), args.user)

    elif target == "incoming":
        remote_src = f"{args.remote_dir}/data/incoming/"
        local_dst = dest_base / "data/incoming"
        run_rsync(host, key, remote_src, str(local_dst), args.user)

    elif target == "logs":
        # Pull logs and journals
        remote_logs = f"{args.remote_dir}/logs/"
        local_logs = dest_base / "logs"
        run_rsync(host, key, remote_logs, str(local_logs), args.user)

        remote_journal = f"{args.remote_dir}/archive/audit_calendar.csv"
        local_archive = dest_base / "archive"
        run_rsync(host, key, remote_journal, str(local_archive), args.user)

    elif target == "all":
        remote_src = f"{args.remote_dir}/"
        local_dst = dest_base
        run_rsync(host, key, remote_src, str(local_dst), args.user)

    print("\n[COMPLETE] Download finished successfully.")


if __name__ == "__main__":
    main()
