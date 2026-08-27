import os
from pathlib import Path
import requests
from dotenv import load_dotenv

load_dotenv()


BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")


def find_latest_file():
    pq_files = list(Path(".").rglob("*.pq"))
    parquet_files = list(Path(".").rglob("*.parquet"))

    files = pq_files + parquet_files

    if not files:
        raise FileNotFoundError("No .pq or .parquet file found")

    return max(files, key=lambda file: file.stat().st_mtime)


def send_to_telegram(file_path):
    if not BOT_TOKEN:
        raise ValueError("TELEGRAM_BOT_TOKEN is not configured")

    if not CHAT_ID:
        raise ValueError("TELEGRAM_CHAT_ID is not configured")

    # Example path:
    # data/date=2026-08-25/options.parquet
    date_folder = file_path.parent.name
    extraction_date = date_folder.replace("date=", "")

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendDocument"

    with open(file_path, "rb") as file:
        response = requests.post(
            url,
            data={
                "chat_id": CHAT_ID,
                "caption": (
                    "✅ Fyers data extraction completed\n\n"
                    f"📅 Date: {extraction_date}\n"
                    f"📁 File: {file_path.name}"
                )
            },
            files={
                "document": (
                    f'fyres_options_{extraction_date}.parquet',
                    file
                )
            },
            timeout=300
        )

    response.raise_for_status()

    print(f"Successfully sent: {file_path.name}")


if __name__ == "__main__":
    latest_file = find_latest_file()

    print(f"Latest file found: {latest_file}")

    send_to_telegram(latest_file)