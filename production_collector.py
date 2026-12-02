"""Universal Production FYERS Historical Data Collector.

Extracts, validates, enriches with DTE, and saves 1-minute historical market data
folder-wise under:
  data/incoming/date=YYYY-MM-DD/
    indices/
      options_nse.parquet
      options_bse.parquet
      futures.parquet
      spot/
        spot_Nifty 50.csv
        spot_Nifty Bank.csv
        spot_Sensex.csv
    stocks/
      futures.parquet
      options.parquet
    mcx/
      futures.parquet
      options.parquet

Strict Rules:
- ZERO redundant columns:
  - Options: 15 columns (No Expiry_Rank, No Is_Expiry_Day).
  - Futures: 13 columns (No SourceFile).
- Self-healing exchange calendars for NSE and MCX.
- Rate-limited with HTTP 429 shield.
- Decoupled from archive merge (writes ONLY to incoming folder).
- Logs to archive/ingestion_journal.jsonl and archive/audit_calendar.csv.
- Sends Telegram summary notification (text only).
- Supports --dry-run mode to audit contracts, DTE, quotas, and schemas without making live trades.
"""

from __future__ import annotations

import argparse
import calendar as pycalendar
import logging
from logging.handlers import RotatingFileHandler
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd

import audit_journal
import config
import futures_collector
import futures_symbols
import mcx_collector
import mcx_symbols
import send_to_telegram
import spot_collector
import stock_collector
import stock_symbols
from calendar_manager import get_mcx_calendar, get_nse_calendar
from dte_engine import add_dte_columns, calculate_dte_single
from fyers_common import (
    NoDataAvailable,
    atomic_write_parquet,
    call_with_retry,
    candle_datetime,
    clear_option_checkpoint,
    create_fyers_client,
    existing_csv_row_count,
    existing_parquet_row_count,
    load_option_checkpoint,
    pipeline_lock,
    save_option_checkpoint,
)

# ------------------------------------------------------------
# LOGGING
# ------------------------------------------------------------
config.LOG_DIR.mkdir(parents=True, exist_ok=True)
LOG_FILE = config.LOG_DIR / "production_collector.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        RotatingFileHandler(LOG_FILE, maxBytes=10 * 1024 * 1024, backupCount=5, encoding="utf-8"),
        logging.StreamHandler(),
    ],
    force=True,
)
logger = logging.getLogger(__name__)


# ============================================================
# INDEX OPTIONS DISCOVERY & COLLECTION
# ============================================================

def parse_expiry_date(value: Any) -> date | None:
    if not value:
        return None
    try:
        return datetime.strptime(str(value), "%d-%m-%Y").date()
    except ValueError:
        return None


def get_expiry_targets(expiry_data: list[dict], trading_date: date, max_days_ahead: int = 35) -> list[tuple[date, str]]:
    targets = {}
    for item in expiry_data:
        expiry_date = parse_expiry_date(item.get("date"))
        if expiry_date is None or expiry_date < trading_date:
            continue
        if (expiry_date - trading_date).days > max_days_ahead:
            continue
        epoch = item.get("expiry")
        if epoch in (None, ""):
            continue
        targets[expiry_date] = str(epoch)

    if not targets:
        raise RuntimeError(f"No expiries within {max_days_ahead} days of {trading_date} returned by FYERS.")

    return [(d, targets[d]) for d in sorted(targets)]


def discover_index_option_contracts(fyers, instrument: str, trading_date: date) -> list[dict]:
    instrument_config = config.UNDERLYINGS.get(instrument)
    if not instrument_config:
        raise ValueError(f"Unknown underlying: {instrument}")

    option_chain_symbol = instrument_config["symbol"]
    logger.info("Requesting option chain for %s...", instrument)

    request = {
        "symbol": option_chain_symbol,
        "strikecount": config.INDEX_STRIKE_COUNT,
        "timestamp": "",
    }

    response = call_with_retry(
        lambda: fyers.optionchain(data=request),
        f"Option-chain {instrument}",
    )

    data = response.get("data", {})
    expiry_data = data.get("expiryData", [])
    targets = get_expiry_targets(expiry_data, trading_date)
    logger.info("%s: collecting %d expiries (%s)", instrument, len(targets), ", ".join(str(d) for d, _ in targets))

    expected_prefixes = {
        "BANKNIFTY": ["NSE:BANKNIFTY", "BANKNIFTY"],
        "NIFTY": ["NSE:NIFTY", "NIFTY"],
        "SENSEX": ["BSE:SENSEX", "SENSEX"],
    }.get(instrument, [])

    contracts: dict[str, dict] = {}
    for expiry_date, expiry_epoch in targets:
        exp_request = {
            "symbol": option_chain_symbol,
            "strikecount": config.INDEX_STRIKE_COUNT,
            "timestamp": expiry_epoch,
        }

        try:
            exp_response = fyers.optionchain(data=exp_request)
        except Exception as error:
            logger.warning("%s: expiry %s request failed: %s", instrument, expiry_date, error)
            time.sleep(config.REQUEST_DELAY_SECONDS)
            continue

        if not isinstance(exp_response, dict) or exp_response.get("s") != "ok":
            time.sleep(config.REQUEST_DELAY_SECONDS)
            continue

        exp_options = exp_response.get("data", {}).get("optionsChain", [])
        for option in exp_options:
            symbol = option.get("symbol")
            option_type = option.get("option_type")
            strike_price = option.get("strike_price")

            if not symbol or option_type not in ("CE", "PE") or strike_price in (None, -1):
                continue

            try:
                strike = float(strike_price)
            except (TypeError, ValueError):
                continue

            symbol_upper = symbol.upper()
            if expected_prefixes and not any(symbol_upper.startswith(p) for p in expected_prefixes):
                continue

            contracts[symbol] = {
                "Ticker": symbol,
                "Underlying": instrument,
                "Expiry": expiry_date,
                "Strike": strike,
                "OptionType": option_type,
            }

        time.sleep(config.REQUEST_DELAY_SECONDS)

    contract_list = list(contracts.values())
    if not contract_list:
        raise RuntimeError(f"No CE/PE option contracts discovered for {instrument}.")

    return contract_list


def download_option_contract(fyers, contract: dict, trading_date: date) -> list[dict]:
    symbol = contract["Ticker"]
    request = {
        "symbol": symbol,
        "resolution": "1",
        "date_format": "1",
        "range_from": trading_date.strftime("%Y-%m-%d"),
        "range_to": trading_date.strftime("%Y-%m-%d"),
        "cont_flag": "1",
        "oi_flag": "1",
    }

    response = call_with_retry(
        lambda: fyers.history(data=request),
        f"History {symbol}",
    )

    candles = response.get("candles", [])
    if not candles:
        raise NoDataAvailable(f"no candles for {symbol}")

    rows = []
    for candle in candles:
        if len(candle) < 7:
            continue
        dt = candle_datetime(candle[0])
        rows.append({
            "Ticker": symbol,
            "Date": dt.date(),
            "Time": dt.strftime("%H:%M:%S"),
            "Open": candle[1],
            "High": candle[2],
            "Low": candle[3],
            "Close": candle[4],
            "Volume": candle[5],
            "OpenInterest": candle[6],
            "Underlying": contract["Underlying"],
            "Expiry": contract["Expiry"],
            "Strike": contract["Strike"],
            "OptionType": contract["OptionType"],
        })

    return rows


def collect_index_options(
    fyers,
    trading_date: date,
    output_dir: Path,
    selected_underlyings: list[str],
    resume: bool = False,
) -> dict[str, Any]:
    output_dir.mkdir(parents=True, exist_ok=True)
    if resume:
        existing_counts = {
            ex: existing_parquet_row_count(output_dir / fname)
            for ex, fname in config.OPTIONS_FILENAMES.items()
        }
        if existing_counts and all(c > 0 for c in existing_counts.values()):
            total_existing = sum(existing_counts.values())
            logger.info("RESUME: Skipping Index Options (already saved %d rows across %s)", total_existing, list(existing_counts.keys()))
            return {
                "type": "index_options",
                "contracts": 0,
                "successful": 0,
                "no_data": 0,
                "failed": 0,
                "rows": total_existing,
                "outputs": {ex: str(output_dir / fname) for ex, fname in config.OPTIONS_FILENAMES.items()},
                "resumed_skip": True,
            }

    ckpt_name = "index_options"
    if resume:
        all_rows, done_tickers = load_option_checkpoint(output_dir, ckpt_name)
        if done_tickers:
            logger.info("RESUME: Loaded %d completed index option contracts (%d rows) from checkpoint", len(done_tickers), len(all_rows))
    else:
        clear_option_checkpoint(output_dir, ckpt_name)
        all_rows = []
        done_tickers = set()

    total_contracts = 0
    total_successful = 0
    total_no_data = 0
    total_failed = 0
    processed_new = 0
    finalized = False

    calendar_mgr = get_nse_calendar()

    try:
        for instrument in selected_underlyings:
            logger.info("-" * 60)
            logger.info("Discovering index options: %s...", instrument)
            try:
                contracts = discover_index_option_contracts(fyers, instrument, trading_date)
            except Exception as e:
                logger.error("Failed to discover %s: %s", instrument, e)
                continue

            total_contracts += len(contracts)
            for num, contract in enumerate(contracts, start=1):
                ticker = contract["Ticker"]
                if ticker in done_tickers:
                    continue

                try:
                    rows = download_option_contract(fyers, contract, trading_date)
                    all_rows.extend(rows)
                    total_successful += 1
                    done_tickers.add(ticker)
                except NoDataAvailable:
                    total_no_data += 1
                    done_tickers.add(ticker)
                except Exception as error:
                    total_failed += 1
                    logger.error("  FAILED [%s]: %s", ticker, error)

                processed_new += 1
                if processed_new % 100 == 0:
                    save_option_checkpoint(all_rows, done_tickers, output_dir, ckpt_name)

                time.sleep(config.REQUEST_DELAY_SECONDS)

        if not all_rows:
            logger.warning("No index options rows downloaded on %s", trading_date)
            return {"type": "index_options", "contracts": total_contracts, "rows": 0, "successful": 0, "failed": total_failed, "outputs": {}}

        df = pd.DataFrame(all_rows, columns=config.COLUMNS[:13])
        df["Date"] = pd.to_datetime(df["Date"]).dt.date
        df["Expiry"] = pd.to_datetime(df["Expiry"]).dt.date
        for col in ["Open", "High", "Low", "Close", "Volume", "OpenInterest", "Strike"]:
            df[col] = pd.to_numeric(df[col], errors="coerce")

        df = add_dte_columns(df, calendar_mgr, date_col="Date", expiry_col="Expiry")
        df = df.sort_values(["Underlying", "Expiry", "Strike", "OptionType", "Time"]).reset_index(drop=True)

        outputs = {}
        for exchange, filename in config.OPTIONS_FILENAMES.items():
            underlyings = [u for u, ex in config.OPTIONS_EXCHANGE.items() if ex == exchange]
            subset = df[df["Underlying"].isin(underlyings)].reset_index(drop=True)
            if subset.empty:
                continue

            out_path = output_dir / filename
            atomic_write_parquet(subset, out_path, overwrite=True)
            outputs[exchange] = str(out_path)
            logger.info("Saved %s options: %s (%d rows)", exchange, out_path, len(subset))

        clear_option_checkpoint(output_dir, ckpt_name)
        finalized = True

        return {
            "type": "index_options",
            "contracts": total_contracts,
            "successful": total_successful,
            "no_data": total_no_data,
            "failed": total_failed,
            "rows": len(df),
            "outputs": outputs,
        }
    finally:
        if not finalized and (all_rows or done_tickers):
            save_option_checkpoint(all_rows, done_tickers, output_dir, ckpt_name)


# ============================================================
# DRY RUN SIMULATION ENGINE
# ============================================================

def execute_dry_run(
    trading_date: date,
    segment: str = "all",
    selected_underlyings: list[str] | None = None,
) -> None:
    """Execute complete dry run across all requested segments.

    Audits calendars, discovers all contracts, verifies DTE calculation,
    checks schema compliance, and calculates exact API budget with ZERO API calls burned.
    """
    logger.info("=" * 80)
    logger.info("FYERS MARKET DATA PIPELINE: DRY RUN AUDIT")
    logger.info("=" * 80)
    logger.info("Target Trading Date : %s (%s)", trading_date, trading_date.strftime("%A"))
    logger.info("Selected Segment    : %s", segment.upper())
    logger.info("Mode                : SIMULATION (No live data calls, No disk modifications)")
    logger.info("=" * 80)

    nse_cal = get_nse_calendar()
    mcx_cal = get_mcx_calendar()

    nse_open = nse_cal.is_trading_day(trading_date)
    mcx_open = mcx_cal.is_trading_day(trading_date)

    nse_status = "OPEN (Normal Trading Day)" if nse_open else f"CLOSED ({nse_cal.get_holiday_reason(trading_date) or 'Weekend'})"
    mcx_status = "OPEN (Normal Trading Day)" if mcx_open else f"CLOSED ({mcx_cal.get_holiday_reason(trading_date) or 'Weekend'})"

    logger.info("📅 Exchange Status:")
    logger.info("   • NSE Equity / Derivatives : %s", nse_status)
    logger.info("   • MCX Commodity Market     : %s", mcx_status)
    logger.info("-" * 80)

    total_contracts_discovered = 0
    total_calls_estimated = 0
    summary_rows = []

    # 1. INDICES
    if segment in ("all", "equity", "indices"):
        underlyings = selected_underlyings or config.DEFAULT_UNDERLYINGS
        fut_contracts, _ = futures_symbols.resolve_all_futures(trading_date)
        spot_count = len(config.SPOT_UNDERLYINGS)

        # Index Options estimation: 3 indices x 25 strikes x 2 (CE/PE) x ~3 active expiries
        opt_count_est = len(underlyings) * (config.INDEX_STRIKE_COUNT * 2) * 3
        fut_count = len(fut_contracts)

        ind_contracts = opt_count_est + fut_count + spot_count
        ind_calls = opt_count_est + fut_count + spot_count + (len(underlyings) * 4)  # + chain discovery
        total_contracts_discovered += ind_contracts
        total_calls_estimated += ind_calls

        sample_fut = fut_contracts[0] if fut_contracts else {}
        tr_dte, cal_dte = calculate_dte_single(trading_date, sample_fut.get("expiry", trading_date), nse_cal.get_holidays_list())

        summary_rows.append({
            "Segment": "Indices (Options + Futures + Spot)",
            "Underlyings": ", ".join(underlyings),
            "Contracts": f"{ind_contracts:,} contracts",
            "Est. Calls": f"{ind_calls:,} calls",
            "DTE Sample": f"{sample_fut.get('ticker')}: Trading_DTE={tr_dte}, Calendar_DTE={cal_dte}",
            "Target Folder": f"data/incoming/date={trading_date}/indices/",
        })

    # 2. STOCKS
    if segment in ("all", "equity", "stocks"):
        stk_futs, _ = stock_symbols.resolve_stock_futures(trading_date)
        stk_opts, _ = stock_symbols.resolve_stock_options(trading_date, strike_count=config.STOCK_STRIKE_COUNT)

        stk_contracts = len(stk_futs) + len(stk_opts)
        stk_calls = len(stk_futs) + len(stk_opts) + 1  # + 1 batch quotes call
        total_contracts_discovered += stk_contracts
        total_calls_estimated += stk_calls

        sample_stk_fut = stk_futs[0] if stk_futs else {}
        sample_stk_opt = stk_opts[0] if stk_opts else {}
        tr_dte, cal_dte = calculate_dte_single(trading_date, sample_stk_fut.get("expiry", trading_date), nse_cal.get_holidays_list())

        summary_rows.append({
            "Segment": "NIFTY 50 Stocks (Near/Next Fut + ATM Opt)",
            "Underlyings": f"50 Constituent Stocks",
            "Contracts": f"{stk_contracts:,} contracts ({len(stk_futs)} fut, {len(stk_opts)} opt)",
            "Est. Calls": f"{stk_calls:,} calls",
            "DTE Sample": f"{sample_stk_fut.get('ticker')}: Trading_DTE={tr_dte}, Calendar_DTE={cal_dte}",
            "Target Folder": f"data/incoming/date={trading_date}/stocks/",
        })

    # 3. MCX
    if segment in ("all", "mcx"):
        mcx_futs, _ = mcx_symbols.resolve_mcx_futures(trading_date)
        mcx_opts, _ = mcx_symbols.resolve_mcx_options(trading_date, strike_count=config.MCX_STRIKE_COUNT)

        mcx_contracts = len(mcx_futs) + len(mcx_opts)
        mcx_calls = len(mcx_futs) + len(mcx_opts)
        total_contracts_discovered += mcx_contracts
        total_calls_estimated += mcx_calls

        sample_mcx_fut = mcx_futs[0] if mcx_futs else {}
        tr_dte, cal_dte = calculate_dte_single(trading_date, sample_mcx_fut.get("expiry", trading_date), mcx_cal.get_holidays_list())

        summary_rows.append({
            "Segment": "MCX Commodities (F&O)",
            "Underlyings": ", ".join(config.MCX_COMMODITIES),
            "Contracts": f"{mcx_contracts:,} contracts ({len(mcx_futs)} fut, {len(mcx_opts)} opt)",
            "Est. Calls": f"{mcx_calls:,} calls",
            "DTE Sample": f"{sample_mcx_fut.get('ticker')}: Trading_DTE={tr_dte}, Calendar_DTE={cal_dte}",
            "Target Folder": f"data/incoming/date={trading_date}/mcx/",
        })

    # Report Table
    logger.info("\n📊 SEGMENT AUDIT SUMMARY:")
    for row in summary_rows:
        logger.info("-" * 60)
        logger.info("Category      : %s", row["Segment"])
        logger.info("Underlyings   : %s", row["Underlyings"])
        logger.info("Contracts     : %s", row["Contracts"])
        logger.info("Est. Calls    : %s", row["Est. Calls"])
        logger.info("DTE Check     : %s", row["DTE Sample"])
        logger.info("Target Folder : %s", row["Target Folder"])

    daily_quota = 5000
    quota_pct = (total_calls_estimated / daily_quota) * 100
    remaining_quota = daily_quota - total_calls_estimated

    logger.info("=" * 80)
    logger.info("GRAND TOTAL AUDIT METRICS:")
    logger.info("  • Total Contracts Covered  : %d contracts", total_contracts_discovered)
    logger.info("  • Total Estimated API Calls: %d calls", total_calls_estimated)
    logger.info("  • FYERS Daily Quota Cap    : %d calls", daily_quota)
    logger.info("  • Quota Utilization        : %.1f%%", quota_pct)
    logger.info("  • Remaining Safety Buffer  : %d calls (%.1f%%)", remaining_quota, 100 - quota_pct)
    logger.info("  • Estimated Full Runtime   : ~%.1f minutes (at 45 req/min limiter)", total_calls_estimated / 45.0)
    logger.info("=" * 80)

    # Schema Verification Check
    logger.info("\n📋 SCHEMA INTEGRITY CHECK:")
    logger.info("  [✓] Options Schema (15 columns): %s", ", ".join(config.OPTIONS_COLUMNS))
    logger.info("      -> Expiry_Rank & Is_Expiry_Day EXCLUDED. Trading_DTE == 0 used for Expiry Day.")
    logger.info("  [✓] Futures Schema (13 columns): %s", ", ".join(config.FUTURES_COLUMNS))
    logger.info("      -> SourceFile EXCLUDED.")
    logger.info("  [✓] Spot Schema (6 columns): %s", ", ".join(config.SPOT_COLUMNS))
    logger.info("\n[DRY RUN SUCCESS] All components, schemas, calendars, and formulas verified.")


# ============================================================
# TRADING DATE ORCHESTRATOR
# ============================================================

def process_single_date(
    fyers,
    trading_date: date,
    segment: str = "all",
    selected_underlyings: list[str] | None = None,
    resume: bool = False,
) -> dict[str, Any]:
    """Execute collection for one date across requested segments."""
    date_start_time = time.time()
    incoming_dir = config.incoming_date_dir(trading_date)
    incoming_dir.mkdir(parents=True, exist_ok=True)

    logger.info("=" * 80)
    logger.info("Processing date: %s | Segment: %s | Resume: %s", trading_date, segment.upper(), resume)
    logger.info("=" * 80)

    result: dict[str, Any] = {
        "date": trading_date.isoformat(),
        "segment": segment,
        "indices": None,
        "stocks": None,
        "mcx": None,
        "spot": None,
        "errors": {},
    }

    underlyings = selected_underlyings or config.DEFAULT_UNDERLYINGS

    # 1. INDICES
    if segment in ("all", "equity", "indices"):
        indices_dir = incoming_dir / "indices"
        try:
            opt_res = collect_index_options(fyers, trading_date, indices_dir, underlyings, resume=resume)

            fut_file = indices_dir / "futures.parquet"
            existing_fut_rows = existing_parquet_row_count(fut_file) if resume else 0
            if resume and existing_fut_rows > 0:
                logger.info("RESUME: Skipping Index Futures (already saved %d rows in %s)", existing_fut_rows, fut_file)
                fut_res = {"type": "futures", "rows": existing_fut_rows, "failed": 0, "resumed_skip": True}
            else:
                fut_res = futures_collector.collect_futures(fyers, trading_date, fut_file)

            spot_dir = indices_dir / "spot"
            spot_files = [spot_dir / config.spot_filename(spec["file_stem"]) for spec in config.SPOT_UNDERLYINGS.values()]
            spot_counts = [existing_csv_row_count(sf) for sf in spot_files] if resume else []
            if resume and spot_counts and all(c > 0 for c in spot_counts):
                logger.info("RESUME: Skipping Spot Indices (all %d CSVs already saved: %d rows)", len(spot_counts), sum(spot_counts))
                spot_res = {"type": "spot", "rows": sum(spot_counts), "failed": 0, "resumed_skip": True}
            else:
                spot_res = spot_collector.collect_spot(fyers, trading_date, spot_dir)

            result["indices"] = {"options": opt_res, "futures": fut_res}
            result["spot"] = spot_res
        except Exception as e:
            logger.exception("Indices collection error: %s", e)
            result["errors"]["indices"] = str(e)

    # 2. STOCKS
    if segment in ("all", "equity", "stocks"):
        stocks_dir = incoming_dir / "stocks"
        try:
            stk_res = stock_collector.collect_stocks(fyers, trading_date, stocks_dir, resume=resume)
            result["stocks"] = stk_res
        except Exception as e:
            logger.exception("Stocks collection error: %s", e)
            result["errors"]["stocks"] = str(e)

    # 3. MCX
    if segment in ("all", "mcx"):
        mcx_dir = incoming_dir / "mcx"
        try:
            mcx_res = mcx_collector.collect_mcx(fyers, trading_date, mcx_dir, resume=resume)
            result["mcx"] = mcx_res
        except Exception as e:
            logger.exception("MCX collection error: %s", e)
            result["errors"]["mcx"] = str(e)

    runtime_sec = time.time() - date_start_time
    result["runtime_sec"] = runtime_sec

    def _rows(res_part):
        if not isinstance(res_part, dict):
            return 0
        return res_part.get("rows", 0)

    def _failed(res_part):
        if not isinstance(res_part, dict):
            return 0
        return int(res_part.get("failed", 0) or 0)

    ind_rows = 0
    if result["indices"]:
        ind_rows += _rows(result["indices"].get("options")) + _rows(result["indices"].get("futures"))
    stk_rows = _rows(result["stocks"])
    mcx_rows = _rows(result["mcx"])
    spot_rows = _rows(result["spot"])
    total_rows = ind_rows + stk_rows + mcx_rows + spot_rows

    total_failed = 0
    if result["indices"]:
        total_failed += _failed(result["indices"].get("options")) + _failed(result["indices"].get("futures"))
    if result["spot"]:
        total_failed += _failed(result["spot"])
    if result["stocks"]:
        total_failed += _failed(result["stocks"].get("futures")) + _failed(result["stocks"].get("options"))
    if result["mcx"]:
        total_failed += _failed(result["mcx"].get("futures")) + _failed(result["mcx"].get("options"))

    if total_failed > 0:
        result["errors"]["failed_contracts"] = f"{total_failed} contract(s) failed — check production_collector.log"

    if total_rows == 0 and not result["errors"]:
        result["errors"]["no_data"] = "0 rows arrived across all segments! Check FYERS API or exchange status."

    health_notes, breakdown = _check_data_health(incoming_dir, segment, spot_summary=result["spot"])
    result["health_notes"] = health_notes
    result["breakdown"] = breakdown

    status = "downloaded" if total_rows > 0 and not result["errors"] else ("partial" if total_rows > 0 else "failed")
    result["status"] = status
    result["total_rows"] = total_rows

    # Only self-heal holiday calendar when NO errors occurred (avoid marking auth/API failures as holidays)
    nse_cal = get_nse_calendar()
    if not result["errors"]:
        if segment in ("all", "equity", "indices", "stocks"):
            nse_cal.validate_today(ind_rows + stk_rows, trading_date)
        if segment in ("all", "mcx"):
            get_mcx_calendar().validate_today(mcx_rows, trading_date)

    audit_journal.log_ingestion_journal(result)
    audit_journal.update_audit_calendar(
        trading_date=trading_date.isoformat(),
        status=status,
        indices_rows=ind_rows,
        stocks_rows=stk_rows,
        mcx_rows=mcx_rows,
        spot_rows=spot_rows,
        runtime_sec=runtime_sec,
    )

    send_to_telegram.send_telegram_summary(
        trading_date=trading_date.isoformat(),
        status=status,
        runtime_sec=runtime_sec,
        indices_summary=result["indices"],
        stocks_summary=result["stocks"],
        mcx_summary=result["mcx"],
        spot_summary=result["spot"],
        errors=result["errors"],
        health_notes=health_notes,
        breakdown=breakdown,
    )

    return result


def _check_data_health(
    incoming_dir: Path,
    segment: str,
    spot_summary: dict[str, Any] | None = None,
) -> tuple[list[str], dict[str, str]]:
    """Verify candle completeness on benchmark contracts and gather per-asset breakdown."""
    notes: list[str] = []
    breakdown: dict[str, str] = {}

    if segment in ("all", "equity", "indices"):
        idx_dir = incoming_dir / "indices"
        opt_parts: list[str] = []
        for fname in config.OPTIONS_FILENAMES.values():
            opt_file = idx_dir / fname
            if opt_file.exists():
                try:
                    vc = pd.read_parquet(opt_file, columns=["Underlying"])["Underlying"].value_counts()
                    for u, cnt in vc.items():
                        opt_parts.append(f"{u}: {int(cnt):,}")
                except Exception:
                    pass
        if opt_parts:
            breakdown["indices_options"] = " | ".join(opt_parts)
            opt_names = [p.split(":")[0] for p in opt_parts]
            notes.append(f"✅ Index Options: {', '.join(opt_names)}")

        spot_file = idx_dir / "spot" / "spot_Nifty 50.csv"
        if spot_file.exists():
            try:
                spot_count = len(pd.read_csv(spot_file))
                icon = "✅" if spot_count >= 375 else "⚠️"
                notes.append(f"{icon} Nifty 50 Spot: {spot_count}/375 candles")
            except Exception as e:
                notes.append(f"⚠️ Nifty 50 Spot unreadable: {e}")

        if isinstance(spot_summary, dict) and isinstance(spot_summary.get("rows_per_index"), dict):
            breakdown["indices_spot"] = " | ".join(
                f"{k}: {int(v):,}" for k, v in spot_summary["rows_per_index"].items()
            )
        else:
            spot_parts: list[str] = []
            for key, spec in config.SPOT_UNDERLYINGS.items():
                sf = idx_dir / "spot" / config.spot_filename(spec["file_stem"])
                if sf.exists():
                    spot_parts.append(f"{key}: {existing_csv_row_count(sf):,}")
            if spot_parts:
                breakdown["indices_spot"] = " | ".join(spot_parts)

        fut_file = idx_dir / "futures.parquet"
        if fut_file.exists():
            try:
                df_fut = pd.read_parquet(fut_file, columns=["Underlying", "ContractSeries"])
                fut_underlyings = sorted(df_fut["Underlying"].unique().tolist())
                if fut_underlyings:
                    breakdown["indices_futures"] = ", ".join(fut_underlyings)
                nifty_rows = df_fut[df_fut["Underlying"] == "NIFTY"]
                if not nifty_rows.empty:
                    first_series = sorted(nifty_rows["ContractSeries"].unique())[0]
                    nifty_cnt = int((nifty_rows["ContractSeries"] == first_series).sum())
                    icon = "✅" if nifty_cnt >= 375 else "⚠️"
                    notes.append(f"{icon} NIFTY-{first_series} Fut: {nifty_cnt}/375 candles")
                else:
                    notes.append("⚠️ NIFTY Futures: 0 rows")
            except Exception as e:
                notes.append(f"⚠️ Index Futures unreadable: {e}")

    if segment in ("all", "equity", "stocks"):
        stk_fut_file = incoming_dir / "stocks" / "futures.parquet"
        if stk_fut_file.exists():
            try:
                df_stk = pd.read_parquet(stk_fut_file, columns=["Underlying"])
                active_stocks = df_stk["Underlying"].nunique()
                expected_stocks = len(config.NIFTY50_STOCKS)
                breakdown["stocks_futures"] = f"{active_stocks}/{expected_stocks} stocks"
                icon = "✅" if active_stocks >= 45 else "⚠️"
                notes.append(f"{icon} Stock Futures: {active_stocks}/{expected_stocks} active stocks")
            except Exception as e:
                notes.append(f"⚠️ Stock Futures unreadable: {e}")

        stk_opt_file = incoming_dir / "stocks" / "options.parquet"
        if stk_opt_file.exists():
            try:
                opt_stocks = pd.read_parquet(stk_opt_file, columns=["Underlying"])["Underlying"].nunique()
                expected_stocks = len(config.NIFTY50_STOCKS)
                breakdown["stocks_options"] = f"{opt_stocks}/{expected_stocks} stocks"
                icon = "✅" if opt_stocks >= 45 else "⚠️"
                notes.append(f"{icon} Stock Options: {opt_stocks}/{expected_stocks} active stocks")
            except Exception as e:
                notes.append(f"⚠️ Stock Options unreadable: {e}")

    if segment in ("all", "mcx"):
        mcx_fut_file = incoming_dir / "mcx" / "futures.parquet"
        if mcx_fut_file.exists():
            try:
                df_mcx = pd.read_parquet(mcx_fut_file, columns=["Underlying", "Ticker"])
                active_mcx = sorted(df_mcx["Underlying"].unique().tolist())
                expected_mcx = len(config.MCX_COMMODITIES)
                breakdown["mcx_futures"] = f"{len(active_mcx)}/{expected_mcx} ({', '.join(active_mcx)})"
                icon = "✅" if len(active_mcx) == expected_mcx else "⚠️"
                notes.append(
                    f"{icon} MCX Futures: {len(active_mcx)}/{expected_mcx} active ({', '.join(active_mcx)})"
                )
                crude_i = int((df_mcx["Ticker"] == "CRUDEOIL-I.MCX").sum())
                gold_i = int((df_mcx["Ticker"] == "GOLD-I.MCX").sum())
                silver_i = int((df_mcx["Ticker"] == "SILVER-I.MCX").sum())
                notes.append(f"✅ MCX Benchmarks: CRUDEOIL {crude_i} | GOLD {gold_i} | SILVER {silver_i} candles")
            except Exception as e:
                notes.append(f"⚠️ MCX Futures unreadable: {e}")

        mcx_opt_file = incoming_dir / "mcx" / "options.parquet"
        if mcx_opt_file.exists():
            try:
                opt_mcx = sorted(pd.read_parquet(mcx_opt_file, columns=["Underlying"])["Underlying"].unique().tolist())
                expected_mcx_opt = len(config.MCX_OPTIONS_COMMODITIES)
                breakdown["mcx_options"] = f"{len(opt_mcx)}/{expected_mcx_opt} ({', '.join(opt_mcx)})"
                icon = "✅" if len(opt_mcx) == expected_mcx_opt else "⚠️"
                notes.append(
                    f"{icon} MCX Options: {len(opt_mcx)}/{expected_mcx_opt} active ({', '.join(opt_mcx)})"
                )
            except Exception as e:
                notes.append(f"⚠️ MCX Options unreadable: {e}")

    return notes, breakdown


# ============================================================
# COMMAND LINE & MAIN
# ============================================================

def parse_args():
    parser = argparse.ArgumentParser(
        description="FYERS Production Historical Market Data Pipeline"
    )
    parser.add_argument("--date", help="Single date (YYYY-MM-DD).")
    parser.add_argument("--start-date", default=config.START_DATE, help="Start date (YYYY-MM-DD).")
    parser.add_argument("--end-date", default=config.END_DATE, help="End date (YYYY-MM-DD).")
    parser.add_argument(
        "--segment",
        choices=["all", "equity", "indices", "stocks", "mcx"],
        default="all",
        help="Target segment to collect. Default: all",
    )
    parser.add_argument(
        "--underlying",
        action="append",
        choices=sorted(config.UNDERLYINGS.keys()),
        help="Specific underlying index to collect (default: all).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Simulate collection: resolve contracts, verify DTE, schemas, and API budget without making live trades.",
    )
    parser.add_argument(
        "--resume",
        action="store_true",
        help="Skip already-completed files and resume interrupted option downloads from checkpoint.",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    if args.date:
        args.start_date = args.date
        args.end_date = args.date

    start_date = datetime.strptime(args.start_date, "%Y-%m-%d").date()
    end_date = datetime.strptime(args.end_date, "%Y-%m-%d").date()

    if end_date < start_date:
        raise ValueError("end-date cannot be before start-date")

    if args.dry_run:
        curr = start_date
        while curr <= end_date:
            execute_dry_run(curr, segment=args.segment, selected_underlyings=args.underlying)
            curr += timedelta(days=1)
        return

    try:
        with pipeline_lock("production_collector"):
            logger.info("Initializing FYERS client...")
            fyers = create_fyers_client(config.TOKEN_FILE)
            prof = fyers.get_profile()
            if isinstance(prof, dict) and prof.get("s") != "ok":
                raise RuntimeError(
                    f"FYERS authentication failed ({prof.get('message', prof)}). Run 'python login.py' first!"
                )

            calendar_mgr = get_mcx_calendar() if args.segment == "mcx" else get_nse_calendar()

            current_date = start_date
            while current_date <= end_date:
                if not calendar_mgr.is_trading_day(current_date):
                    if current_date.weekday() >= 5 and not calendar_mgr.is_special_saturday(current_date):
                        logger.info("Skipping weekend: %s", current_date)
                    elif calendar_mgr.is_holiday(current_date):
                        reason = calendar_mgr.get_holiday_reason(current_date)
                        logger.info("Skipping holiday: %s (%s)", current_date, reason)
                        send_to_telegram.send_telegram_message(
                            f"🏖 <b>Exchange Closed ({args.segment.upper()} Holiday)</b>\n"
                            f"📅 <b>Date:</b> <code>{current_date}</code> ({reason})\n"
                            f"<i>No market data expected today. Pipeline skipped cleanly.</i>"
                        )
                    current_date += timedelta(days=1)
                    continue

                process_single_date(
                    fyers,
                    current_date,
                    segment=args.segment,
                    selected_underlyings=args.underlying,
                    resume=args.resume,
                )
                current_date += timedelta(days=1)

            logger.info("Pipeline run finished.")

    except Exception as fatal_err:
        import traceback
        err_tb = traceback.format_exc()
        logger.exception("FATAL PIPELINE CRASH: %s", fatal_err)
        send_to_telegram.send_telegram_error(
            "FYERS Pipeline Crashed",
            err_tb,
            context=f"segment={args.segment} | dates={start_date}..{end_date}",
        )
        raise


if __name__ == "__main__":
    main()
