"""Shared FYERS primitives and rate-limiting framework used across collectors.

Provides:
- Thread-safe sliding-window rate limiter (45 req/min, 4 req/sec).
- HTTP 429 Shield: 65s cooldown sleep without burning retry attempts.
- FyersModel client instantiation.
- Atomic Parquet & CSV writers with read-back row verification.
"""

from __future__ import annotations

import fcntl
import json
import logging
import os
import tempfile
import threading
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Callable

import pandas as pd
from fyers_apiv3 import fyersModel

import config

logger = logging.getLogger(__name__)

IST = config.IST
APP_ID = config.APP_ID
APP_TYPE = config.APP_TYPE
MAX_RETRIES = config.MAX_RETRIES
INITIAL_RETRY_DELAY = config.INITIAL_RETRY_DELAY_SECONDS


# ============================================================
# RATE LIMITER (SLIDING-WINDOW TOKEN BUCKET)
# ============================================================

class FyersRateLimiter:
    """Sliding-window token bucket rate limiter for FYERS API.

    Enforces:
    - Max 45 calls per 60 seconds (FYERS Free Tier hard cap is 50/min).
    - Max 4 calls per 1 second (burst protection).
    - Automatic sleep backoff before making requests.
    """

    def __init__(
        self,
        max_per_minute: int = config.RATE_LIMIT_PER_MINUTE,
        max_per_second: int = config.RATE_LIMIT_BURST_PER_SEC,
    ):
        self.max_per_minute = max_per_minute
        self.max_per_second = max_per_second
        self.timestamps: list[float] = []
        self._lock = threading.Lock()

    def acquire(self) -> None:
        """Block until an API call slot is available within rate limits."""
        with self._lock:
            while True:
                now = time.monotonic()
                # Clean timestamps older than 60 seconds
                self.timestamps = [t for t in self.timestamps if now - t < 60.0]

                # Check 1-second burst limit
                recent_1s = [t for t in self.timestamps if now - t < 1.0]
                if len(recent_1s) >= self.max_per_second:
                    sleep_needed = 1.0 - (now - recent_1s[0]) + 0.05
                    if sleep_needed > 0:
                        time.sleep(sleep_needed)
                        continue

                # Check 60-second limit
                if len(self.timestamps) >= self.max_per_minute:
                    sleep_needed = 60.0 - (now - self.timestamps[0]) + 0.5
                    if sleep_needed > 0:
                        logger.info(
                            "Rate limiter active: %d calls in last 60s. Sleeping %.1fs...",
                            len(self.timestamps), sleep_needed
                        )
                        time.sleep(sleep_needed)
                        continue

                # Available slot found
                self.timestamps.append(time.monotonic())
                break


# Global shared rate limiter instance
default_rate_limiter = FyersRateLimiter()


# ============================================================
# FYERS CLIENT
# ============================================================

def create_fyers_client(token_file: Path | None = None) -> fyersModel.FyersModel:
    """Build a FyersModel from the saved daily token."""
    token_file = Path(token_file) if token_file else config.TOKEN_FILE

    if not token_file.exists():
        raise FileNotFoundError(
            f"Token file not found: {token_file}\n"
            "Run 'python login.py' first to authenticate."
        )

    with token_file.open("r", encoding="utf-8") as handle:
        token_data = json.load(handle)

    access_token = token_data.get("access_token")
    if not access_token:
        raise RuntimeError(
            f"access_token missing from {token_file}\n"
            "Run 'python login.py' to generate a fresh token."
        )

    token_date = datetime.fromtimestamp(token_file.stat().st_mtime, tz=IST).date()
    today_ist = datetime.now(IST).date()
    if token_date != today_ist:
        logger.warning(
            "Token saved on %s (today is %s IST). FYERS tokens expire daily — "
            "run 'python login.py' if requests fail.",
            token_date, today_ist,
        )

    app_id = os.getenv("APP_ID") or APP_ID
    app_type = os.getenv("APP_TYPE") or APP_TYPE
    if not app_id:
        raise RuntimeError("APP_ID missing from environment / .env file.")

    client_id = f"{app_id}-{app_type}"
    return fyersModel.FyersModel(
        client_id=client_id,
        token=access_token,
        is_async=False,
        log_path="",
    )


# ============================================================
# RETRY / NO-DATA / 429 SHIELD POLICY
# ============================================================

class NoDataAvailable(RuntimeError):
    """Definitive 'no data' answer from FYERS. Not retried."""


def is_no_data_response(response: Any) -> bool:
    """True if FYERS says this request had no trades or symbol is invalid/not found."""
    if not isinstance(response, dict):
        return False

    status = str(response.get("s", "")).lower()
    message = str(response.get("message", "")).lower()
    code = response.get("code")

    if status == "no_data":
        return True
    if "no data" in message or "no candle" in message:
        return True
    # If FYERS rejects symbol as invalid or non-existent, never retry — abort attempt immediately
    if code in (-300, 300) or "invalid symbol" in message or "symbol not found" in message:
        return True
    return False


def is_rate_limited_response(response: Any) -> bool:
    """True if FYERS returned an HTTP 429 / Rate Limit exceeded signal."""
    if not isinstance(response, dict):
        return False

    code = response.get("code")
    message = str(response.get("message", "")).lower()

    if code in (429, -429):
        return True
    if "rate limit" in message or "too many requests" in message or "limit exceeded" in message:
        return True
    return False


def call_with_retry(
    function: Callable[[], Any],
    description: str,
    require_ok: bool = True,
    limiter: FyersRateLimiter | None = None,
) -> Any:
    """Call a FYERS function with rate limiting, 429 shield, and exponential retry.

    - Acquires token from rate limiter before execution.
    - If HTTP 429 is received, sleeps 65s (shield) WITHOUT consuming a retry attempt.
    - If NoDataAvailable is received, raises immediately without retry.
    - Other failures retry up to MAX_RETRIES with exponential backoff.
    """
    active_limiter = limiter or default_rate_limiter
    last_error = None
    attempt = 1

    while attempt <= MAX_RETRIES:
        active_limiter.acquire()
        try:
            response = function()

            if isinstance(response, dict):
                # Check HTTP 429 Rate Limit Shield
                if is_rate_limited_response(response):
                    logger.warning(
                        "FYERS 429 Rate Limit Shield triggered on %s. Message: %s. "
                        "Cooling down for %ds...",
                        description, response.get("message"), config.RATE_LIMIT_429_SLEEP_SEC,
                    )
                    time.sleep(config.RATE_LIMIT_429_SLEEP_SEC)
                    continue  # Retry without incrementing attempt

                if require_ok and response.get("s") != "ok":
                    if is_no_data_response(response):
                        raise NoDataAvailable(response.get("message") or "no data")
                    raise RuntimeError(response)

            return response

        except NoDataAvailable:
            raise

        except Exception as error:  # noqa: BLE001
            err_str = str(error).lower()
            if "invalid symbol" in err_str or "symbol not found" in err_str or "-300" in err_str:
                raise NoDataAvailable(str(error)) from error
            if "429" in err_str or "rate limit" in err_str:
                logger.warning(
                    "FYERS 429 exception on %s: %s. Cooling down for %ds...",
                    description, error, config.RATE_LIMIT_429_SLEEP_SEC,
                )
                time.sleep(config.RATE_LIMIT_429_SLEEP_SEC)
                continue

            last_error = error
            logger.warning(
                "%s failed (attempt %d/%d): %s",
                description, attempt, MAX_RETRIES, error,
            )
            if attempt < MAX_RETRIES:
                delay = INITIAL_RETRY_DELAY * (2 ** (attempt - 1))
                logger.info("Retrying in %.1fs...", delay)
                time.sleep(delay)
            attempt += 1

    raise RuntimeError(
        f"{description} failed after {MAX_RETRIES} attempts: {last_error}"
    )


# ============================================================
# CANDLE HELPERS
# ============================================================

def candle_datetime(epoch_seconds: int) -> datetime:
    """Convert a FYERS candle epoch to an IST-aware datetime."""
    return datetime.fromtimestamp(epoch_seconds, tz=IST)


# ============================================================
# ATOMIC WRITERS
# ============================================================

def atomic_write_parquet(df: pd.DataFrame, output_file: Path, *, overwrite: bool = False) -> Path:
    """Write DataFrame to Parquet atomically with read-back row verification."""
    output_file = Path(output_file)
    output_file.parent.mkdir(parents=True, exist_ok=True)

    if output_file.exists() and not overwrite:
        raise FileExistsError(f"Refusing to overwrite: {output_file}")

    temp_file = output_file.with_suffix(output_file.suffix + ".tmp")
    df.to_parquet(temp_file, engine="pyarrow", index=False, compression="zstd")

    try:
        read_back = pd.read_parquet(temp_file, engine="pyarrow")
        if len(read_back) != len(df):
            raise RuntimeError(f"Read-back row count mismatch: wrote {len(df)}, got {len(read_back)}")
        temp_file.replace(output_file)
    except Exception:
        temp_file.unlink(missing_ok=True)
        raise

    return output_file


def atomic_write_csv(df: pd.DataFrame, output_file: Path, *, overwrite: bool = False) -> Path:
    """Write DataFrame to CSV atomically with read-back row verification."""
    output_file = Path(output_file)
    output_file.parent.mkdir(parents=True, exist_ok=True)

    if output_file.exists() and not overwrite:
        raise FileExistsError(f"Refusing to overwrite: {output_file}")

    temp_file = output_file.with_suffix(output_file.suffix + ".tmp")
    df.to_csv(temp_file, index=False)

    try:
        read_back = pd.read_csv(temp_file)
        if len(read_back) != len(df):
            raise RuntimeError(f"Read-back row count mismatch: wrote {len(df)}, got {len(read_back)}")
        temp_file.replace(output_file)
    except Exception:
        temp_file.unlink(missing_ok=True)
        raise

    return output_file


# ============================================================
# RESUME & CHECKPOINT HELPERS
# ============================================================

def existing_parquet_row_count(path: Path) -> int:
    """Return row count of an existing Parquet file using metadata only, or 0."""
    path = Path(path)
    if not path.exists() or path.stat().st_size == 0:
        return 0
    try:
        import pyarrow.parquet as pq
        return int(pq.read_metadata(path).num_rows)
    except Exception:
        return 0


def existing_csv_row_count(path: Path) -> int:
    """Return data row count of an existing CSV file, or 0."""
    path = Path(path)
    if not path.exists() or path.stat().st_size == 0:
        return 0
    try:
        with path.open("r", encoding="utf-8", errors="replace") as handle:
            count = sum(1 for _ in handle)
        return max(0, count - 1)
    except Exception:
        return 0


def _checkpoint_paths(output_dir: Path, name: str) -> tuple[Path, Path]:
    return output_dir / f".ckpt_{name}.parquet", output_dir / f".ckpt_{name}_done.txt"


def load_option_checkpoint(output_dir: Path, name: str) -> tuple[list[dict], set[str]]:
    """Load saved option rows and all attempted tickers (including no_data) from checkpoint."""
    ckpt_parquet, ckpt_done = _checkpoint_paths(output_dir, name)
    rows: list[dict] = []
    done_tickers: set[str] = set()

    if ckpt_parquet.exists() and ckpt_parquet.stat().st_size > 0:
        try:
            df = pd.read_parquet(ckpt_parquet)
            rows = df.to_dict("records")
            if "Ticker" in df.columns:
                done_tickers.update(df["Ticker"].astype(str).tolist())
        except Exception as exc:
            logger.warning("Could not read checkpoint %s: %s", ckpt_parquet, exc)

    if ckpt_done.exists():
        try:
            done_tickers.update(
                line.strip()
                for line in ckpt_done.read_text(encoding="utf-8").splitlines()
                if line.strip()
            )
        except Exception as exc:
            logger.warning("Could not read done-tickers checkpoint %s: %s", ckpt_done, exc)

    return rows, done_tickers


def save_option_checkpoint(rows: list[dict], done_tickers: set[str], output_dir: Path, name: str) -> None:
    """Atomically persist intermediate option rows and attempted tickers."""
    output_dir.mkdir(parents=True, exist_ok=True)
    ckpt_parquet, ckpt_done = _checkpoint_paths(output_dir, name)

    if rows:
        df = pd.DataFrame(rows, columns=config.COLUMNS[:13])
        df["Date"] = pd.to_datetime(df["Date"]).dt.date
        df["Expiry"] = pd.to_datetime(df["Expiry"]).dt.date
        for col in ["Open", "High", "Low", "Close", "Volume", "OpenInterest", "Strike"]:
            df[col] = pd.to_numeric(df[col], errors="coerce")
        atomic_write_parquet(df, ckpt_parquet, overwrite=True)

    if done_tickers:
        tmp_done = ckpt_done.with_suffix(".tmp")
        tmp_done.write_text("\n".join(sorted(done_tickers)) + "\n", encoding="utf-8")
        tmp_done.replace(ckpt_done)


def clear_option_checkpoint(output_dir: Path, name: str) -> None:
    """Remove checkpoint files after final Parquet is verified."""
    ckpt_parquet, ckpt_done = _checkpoint_paths(output_dir, name)
    ckpt_parquet.unlink(missing_ok=True)
    ckpt_done.unlink(missing_ok=True)


@contextmanager
def pipeline_lock(owner: str, lock_path: Path | None = None):
    """Prevent collector and DuckDB archive merger from running concurrently on 1 GB RAM."""
    target = Path(lock_path) if lock_path else Path(tempfile.gettempdir()) / "fyers_pipeline.lock"
    target.parent.mkdir(parents=True, exist_ok=True)
    handle = target.open("a+", encoding="utf-8")
    try:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            handle.seek(0)
            holder = handle.read().strip() or "unknown process"
            raise RuntimeError(
                f"Cannot start {owner}: '{holder}' is currently running. "
                "Wait for it to finish to protect the 1 GB RAM VM."
            ) from exc

        handle.seek(0)
        handle.truncate()
        handle.write(f"{owner} (pid={os.getpid()})\n")
        handle.flush()
        yield target
    finally:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        handle.close()
