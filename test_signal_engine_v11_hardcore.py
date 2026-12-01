#!/usr/bin/env python3
"""
HARDCORE DEEP STRESS-TEST SUITE FOR daily_signal_engine_v11.py
==============================================================
Tests EVERY indicator, gate, threshold, messy synthetic market regime,
corrupted-data edge case, strategy state machine, TargetMonitor ladder,
Moonbag ratchet, blind-stop LTP fallback, multi-threaded atomic close guard,
and runs a 40-day x 4-index A/B stress benchmark (OLD vs NEW engine).

100% OFFLINE & SAFE:
  - Never connects to Angel One, PostgreSQL, or Telegram.
  - Redirects SQLite/JSON/log files to a temporary directory.
  - Run directly inside your Live_trade_angel folder:
        python test_signal_engine_v11_hardcore.py
        python test_signal_engine_v11_hardcore.py --strict   # fail exit code on audit warnings too
"""
from __future__ import annotations

import argparse
import importlib
import logging
import math
import os
import shutil
import sys
import tempfile
import threading
import time
import types
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

IST = ZoneInfo("Asia/Kolkata")


# ==============================================================================
#  SAFE OFFLINE HARNESS & MODULE LOADER
# ==============================================================================
def load_engine_safely(engine_dir: str):
    """Import daily_signal_engine_v11 with all external I/O safely isolated."""
    os.environ["SIGNAL_STATE_PG_ENABLED"] = "false"
    os.environ["PAPER_LEDGER_ENABLED"] = "false"
    os.environ["TRADING_MODE"] = "paper"
    os.environ["TRADING_ENABLED"] = "false"
    os.environ["ALLOW_ORDER_SUBMISSION"] = "false"
    os.environ["OLLAMA_ENABLED"] = "false"
    os.environ["SIGNAL_BOT_TOKEN"] = ""
    os.environ["LIVE_BOT_CHANNEL_ID"] = ""
    os.environ["ANGEL_API_KEY"] = ""
    os.environ["TRADE_LOTS"] = "1"

    tmp_dir = Path(tempfile.mkdtemp(prefix="black_v11_hardcore_"))

    # Graceful offline stubs if aiohttp / python-dotenv are absent in a minimal env
    try:
        import aiohttp  # noqa: F401
    except ImportError:
        aio_mod = types.ModuleType("aiohttp")
        aio_mod.ClientSession = MagicMock()
        sys.modules["aiohttp"] = aio_mod

    try:
        import dotenv  # noqa: F401
    except ImportError:
        dot_mod = types.ModuleType("dotenv")
        dot_mod.load_dotenv = lambda *a, **k: False
        sys.modules["dotenv"] = dot_mod

    # Provide safe stub modules for trading_live.* to guarantee zero broker/DB side effects
    tl_pkg = types.ModuleType("trading_live")
    tl_pkg.__path__ = []

    shared_store = types.ModuleType("trading_live.shared_store")
    shared_store.read_snapshot = lambda *a, **k: None
    shared_store._connect = MagicMock()

    engine_hooks = types.ModuleType("trading_live.engine_hooks")
    engine_hooks.live_management_requested = lambda: False
    engine_hooks.live_execution_requested = lambda: False
    engine_hooks.submit_engine_entry = MagicMock(return_value={"status": "SKIPPED"})
    engine_hooks.submit_engine_exit = MagicMock(return_value=True)
    engine_hooks.sync_engine_stop = MagicMock(return_value=True)

    lot_config = types.ModuleType("trading_live.lot_config")
    lot_config.configured_live_lots = lambda idx, fallback=1: fallback

    sys.modules["trading_live"] = tl_pkg
    sys.modules["trading_live.shared_store"] = shared_store
    sys.modules["trading_live.engine_hooks"] = engine_hooks
    sys.modules["trading_live.lot_config"] = lot_config

    if engine_dir not in sys.path:
        sys.path.insert(0, engine_dir)

    if "daily_signal_engine_v11" in sys.modules:
        del sys.modules["daily_signal_engine_v11"]

    # Redirect engine_errors.log into tmp_dir during import so CWD stays spotless
    orig_fh = logging.FileHandler

    def _tmp_file_handler(filename, *args, **kwargs):
        return orig_fh(str(tmp_dir / Path(filename).name), *args, **kwargs)

    with patch.object(logging, "FileHandler", side_effect=_tmp_file_handler):
        eng = importlib.import_module("daily_signal_engine_v11")

    # Quiet noisy INFO logs during stress loops while keeping test output crisp
    eng._log.setLevel(logging.CRITICAL)

    # Redirect local ledger / SQLite files to throwaway temp dir
    eng.DATA_DIR = tmp_dir
    eng.SIGNALS_LOG = tmp_dir / "signals_log_v11.json"
    eng.DB_PATH = tmp_dir / "black_trading_ledger.db"
    eng._init_db()

    # Silence Telegram queue completely
    eng._to_vip = lambda text: None
    eng._to_free = lambda text: None
    return eng, tmp_dir


# ==============================================================================
#  SYNTHETIC MESSY MARKET DATA GENERATORS
# ==============================================================================
def make_ist_dt(hh: int, mm: int, day: int = 1) -> datetime:
    """Return a weekday IST datetime (Tuesday 2026-12-01 by default)."""
    return datetime(2026, 12, day, hh, mm, 0, tzinfo=IST)


def build_ohlcv_from_closes(
    closes: np.ndarray,
    start_dt: datetime,
    bar_minutes: int = 5,
    base_vol: float = 10000.0,
    vol_spikes: dict[int, float] | None = None,
    wick_scale: float = 0.0012,
    rng: np.random.Generator | None = None,
) -> pd.DataFrame:
    """Build structurally valid, messy OHLCV bars from a target close path."""
    rng = rng or np.random.default_rng(42)
    n = len(closes)
    opens = np.empty(n)
    highs = np.empty(n)
    lows = np.empty(n)
    vols = np.empty(n)
    timestamps = []

    for i in range(n):
        c = float(closes[i])
        o = float(closes[i - 1]) if i > 0 else c - rng.normal(0, c * 0.0005)
        body_hi = max(o, c)
        body_lo = min(o, c)
        up_wick = abs(rng.normal(0, c * wick_scale))
        dn_wick = abs(rng.normal(0, c * wick_scale))
        h = body_hi + up_wick
        lo = max(1.0, body_lo - dn_wick)

        v = max(100.0, base_vol * (0.7 + 0.6 * rng.random()))
        if vol_spikes and i in vol_spikes:
            v *= vol_spikes[i]

        opens[i] = round(o, 2)
        highs[i] = round(h, 2)
        lows[i] = round(lo, 2)
        vols[i] = round(v, 1)
        timestamps.append(start_dt + timedelta(minutes=bar_minutes * i))

    return pd.DataFrame(
        {
            "timestamp": pd.to_datetime(timestamps, utc=True),
            "open": opens,
            "high": highs,
            "low": lows,
            "close": np.round(closes, 2),
            "volume": vols,
            "is_complete": True,
            "quality_status": "VALID",
        }
    )


def attach_session_vwap_shadow(
    df: pd.DataFrame,
    futures_basis: float = 65.0,
    valid: bool = True,
    force_session_distance: float | None = None,
    valid_bars: int = 40,
    index_key: str = "NIFTY",
) -> pd.DataFrame:
    """Compute realistic futures-session VWAP metadata and attach to df.attrs."""
    df = df.copy()
    if not valid:
        df.attrs["session_vwap_shadow"] = {
            "valid": False,
            "reason": "insufficient_valid_volume_bars",
            "valid_bar_count": valid_bars,
        }
        df.attrs["index_key"] = index_key
        return df

    tp = (df["high"] + df["low"] + df["close"]) / 3.0 + futures_basis
    vol = df["volume"].clip(lower=1.0)
    session_vwap = float((tp * vol).sum() / vol.sum())
    latest_fut_close = float(df["close"].iloc[-1]) + futures_basis
    dist = (
        float(force_session_distance)
        if force_session_distance is not None
        else (latest_fut_close - session_vwap)
    )
    df.attrs["session_vwap_shadow"] = {
        "valid": True,
        "reason": "valid",
        "vwap": session_vwap,
        "distance": dist,
        "direction": "BULLISH" if dist > 0 else "BEARISH",
        "latest_close": latest_fut_close,
        "latest_timestamp": df["timestamp"].iloc[-1].isoformat(),
        "token": "FUT_SIM",
        "expiry": "2026-12-31",
        "bar_count": max(valid_bars, len(df)),
        "valid_bar_count": max(valid_bars, len(df)),
        "positive_volume_bar_count": max(valid_bars, len(df)),
        "volume_sum": float(vol.sum()),
        "coverage_pct": 98.5,
    }
    df.attrs["index_key"] = index_key
    return df


def generate_full_session_path(
    archetype: str,
    start_spot: float = 25800.0,
    bars: int = 75,
    seed: int = 101,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Generate messy 75-bar (5-min, 09:15 -> 15:30) synthetic session series."""
    rng = np.random.default_rng(seed)
    closes = np.zeros(bars)
    pcr = np.ones(bars)
    gex = np.zeros(bars)
    vix = np.full(bars, 14.5)
    price = start_spot

    for i in range(bars):
        if archetype == "BULL_WITH_PULLBACKS":
            drift = 5.5
            noise = rng.normal(0, 7.0)
            if i in (12, 13, 30, 31, 52, 53):
                drift = -18.0
                noise = rng.normal(-4.0, 3.0)
            price += drift + noise
            pcr[i] = 0.75 + 0.05 * math.sin(i / 8.0)
            gex[i] = -95.0 + rng.normal(0, 15.0)
            vix[i] = 14.2

        elif archetype == "BEAR_WATERFALL":
            drift = -6.0
            noise = rng.normal(0, 8.0)
            if i in (14, 15, 36, 37, 54, 55):
                drift = +17.0
                noise = rng.normal(3.0, 3.0)
            price += drift + noise
            pcr[i] = 1.34 + 0.04 * math.cos(i / 7.0)
            gex[i] = -130.0 + rng.normal(0, 20.0)
            vix[i] = 16.5

        elif archetype == "MORNING_UP_EVENING_DOWN":
            if i <= 24:
                price += 8.5 + rng.normal(0, 5.0)
                pcr[i] = 1.15 + 0.008 * i
                gex[i] = -85.0
                vix[i] = 14.0
            elif i <= 46:
                price += 9.0 * math.sin(i * 1.1) + rng.normal(0, 4.0)
                pcr[i] = 1.35
                gex[i] = +140.0
                vix[i] = 13.8
            else:
                price += -14.0 + rng.normal(0, 6.0)
                pcr[i] = max(0.85, 1.35 - 0.018 * (i - 46))
                gex[i] = -110.0
                vix[i] = 16.2

        elif archetype == "MORNING_DOWN_EVENING_UP":
            if i <= 24:
                price += -8.5 + rng.normal(0, 5.0)
                pcr[i] = 0.68
                gex[i] = -90.0
                vix[i] = 15.8
            elif i <= 46:
                price += 8.0 * math.sin(i * 1.2) + rng.normal(0, 4.0)
                pcr[i] = 0.66
                gex[i] = +130.0
                vix[i] = 15.0
            else:
                price += 14.5 + rng.normal(0, 6.0)
                pcr[i] = min(1.25, 0.66 + 0.02 * (i - 46))
                gex[i] = -105.0
                vix[i] = 14.5

        elif archetype == "POS_GEX_PINNED_CHOP":
            target = start_spot + 22.0 * math.sin(i * 0.55) + rng.normal(0, 6.0)
            price = 0.55 * price + 0.45 * target
            pcr[i] = 1.02 + 0.15 * math.sin(i * 0.4)
            gex[i] = +190.0 + rng.normal(0, 20.0)
            vix[i] = 13.5

        elif archetype == "OPENING_WHIPSAW_TRAP":
            if i <= 3:
                price += 22.0 + rng.normal(0, 4.0)
                gex[i] = +110.0
            elif i <= 8:
                price += -14.0 + rng.normal(0, 5.0)
                gex[i] = +120.0
            else:
                target = start_spot + 18.0 * math.sin(i * 0.7) + rng.normal(0, 8.0)
                price = 0.5 * price + 0.5 * target
                gex[i] = +135.0
            pcr[i] = 0.95 + 0.1 * math.cos(i)
            vix[i] = 15.5

        elif archetype == "HIGH_VIX_PANIC":
            price += -7.0 + rng.normal(0, 32.0)
            pcr[i] = 0.62
            gex[i] = -220.0
            vix[i] = 30.2

        else:
            raise ValueError(f"Unknown archetype: {archetype}")

        closes[i] = max(1000.0, price)

    return closes, pcr, gex, vix


# ==============================================================================
#  REFERENCE OLD-ENGINE SCORER (FOR A/B COMPARISON IN SUITE 6)
# ==============================================================================
def score_old_v11_reference(candles: pd.DataFrame, snap: dict) -> tuple[float, str]:
    """Exact pre-upgrade v11 scoring math for side-by-side A/B stress comparison."""
    c = candles["close"].astype(float)
    spot = snap["spot"]
    vix = snap["vix"]
    pcr = snap["pcr"]
    gex = snap["net_gex"]

    delta = c.diff()
    gain = delta.where(delta > 0, 0).rolling(14, min_periods=5).mean()
    loss = (-delta.where(delta < 0, 0)).rolling(14, min_periods=5).mean()
    rsi = float((100 - 100 / (1 + gain / (loss + 1e-9))).iloc[-1])

    ema12 = c.ewm(span=12, adjust=False).mean()
    ema26 = c.ewm(span=26, adjust=False).mean()
    macd = ema12 - ema26
    macd_h = float((macd - macd.ewm(span=9, adjust=False).mean()).iloc[-1])

    bb_mid = c.rolling(20, min_periods=5).mean()
    bb_std = c.rolling(20, min_periods=5).std() + 1e-9
    bb_pos = float(((c - (bb_mid - 2 * bb_std)) / (4 * bb_std)).clip(0, 1).iloc[-1])

    vol = candles.get("volume", pd.Series([1] * len(c))).astype(float).replace(0, 1)
    _slen = min(len(c), 75)
    vwap = (c.iloc[-_slen:] * vol.iloc[-_slen:]).cumsum() / vol.iloc[-_slen:].cumsum()
    rolling_vwap = float(vwap.iloc[-1])
    vwap_dist = float((c.iloc[-_slen:] - vwap).iloc[-1])

    ma5 = float(c.rolling(5).mean().iloc[-1])
    ma20 = float(c.rolling(20).mean().iloc[-1])

    score = 0.0
    score += 0.6 if macd_h > 0 else -0.6
    score += 0.5 if ma5 > ma20 else -0.5
    if rsi > 58:
        score += 0.3
    elif rsi < 42:
        score -= 0.3
    if rsi > 75:
        score -= 0.2
    elif rsi < 25:
        score += 0.2
    score += 0.2 if bb_pos > 0.6 else (-0.2 if bb_pos < 0.4 else 0)
    score += 0.2 if vwap_dist > 0 else -0.2

    if snap.get("_age_s", 0) <= 300:
        if pcr > 1.2:
            score += 0.30
        if pcr < 0.8:
            score -= 0.30
        if gex > 0:
            score += 0.20
        if gex < 0:
            score -= 0.20

    if vix > 28:
        score *= 0.60
    elif vix > 20:
        score *= 0.75

    base_prob = float(np.clip(score / 1.6, -1.0, 1.0))
    raw_dir = "CE" if base_prob > 0 else "PE"

    shadow = candles.attrs.get("session_vwap_shadow", {})
    if shadow.get("valid") and shadow.get("valid_bar_count", 0) >= 15:
        r_dir = "BULLISH" if spot > rolling_vwap else "BEARISH"
        s_dir = "BULLISH" if shadow["distance"] > 0 else "BEARISH"
        bias = "BULLISH" if raw_dir == "CE" else "BEARISH"
        if r_dir == s_dir:
            prob = min(1.0, base_prob * 1.12) if r_dir == bias else base_prob * 0.70
        else:
            prob = base_prob * 0.80 if s_dir != bias else min(1.0, base_prob * 1.05)
    else:
        prob = base_prob

    return prob, ("CE" if prob > 0 else "PE")


# ==============================================================================
#  TEST RUNNER INFRASTRUCTURE
# ==============================================================================
class HardcoreTestRunner:
    def __init__(self):
        self.passed = 0
        self.failed = 0
        self.audit_warnings: list[str] = []
        self.failures: list[str] = []

    def check(self, name: str, cond: bool, detail: str = ""):
        if cond:
            self.passed += 1
            print(f"  [PASS] {name}" + (f" ({detail})" if detail else ""))
        else:
            self.failed += 1
            msg = f"{name}" + (f" -> {detail}" if detail else "")
            self.failures.append(msg)
            print(f"  [FAIL] {msg}")

    def audit(self, name: str, cond: bool, detail: str = ""):
        """Audit check that exposes real structural weaknesses in engine math."""
        if cond:
            self.passed += 1
            print(f"  [PASS] [AUDIT] {name}" + (f" ({detail})" if detail else ""))
        else:
            msg = f"{name} -> {detail}"
            self.audit_warnings.append(msg)
            print(f"  [WARN] [VULNERABILITY EXPOSED] {msg}")

    def section(self, title: str):
        print("\n" + "=" * 78)
        print(f"  {title}")
        print("=" * 78)


# ==============================================================================
#  SUITE 1: INDICATOR & GATE MATH VERIFICATION
# ==============================================================================
def run_suite_1_math_and_gates(eng, tr: HardcoreTestRunner):
    tr.section("SUITE 1: INDICATOR & GATE MATH VERIFICATION")

    # 1A. Dual-Anchor VWAP Gate (all branches + negative clamp bug fix)
    p, ok, r = eng.apply_dual_vwap_gate("CE", 25900, 25800, 25850, +120.0, 0.95, 25)
    tr.check("Dual-VWAP CE agreement boost clamped <= 1.0", ok and p == 1.0 and "boost_bullish" in r, f"p={p}, r={r}")

    p, ok, r = eng.apply_dual_vwap_gate("PE", 25700, 25800, 25750, -120.0, -0.95, 25)
    tr.check("Dual-VWAP PE agreement boost clamped >= -1.0 (old -1.12 bug fixed)", ok and p == -1.0 and "boost_bearish" in r, f"p={p}, r={r}")

    p, ok, r = eng.apply_dual_vwap_gate("PE", 25900, 25800, 25850, +80.0, -0.80, 25)
    tr.check("Dual-VWAP PE against BOTH bullish VWAPs cuts by 50%", ok and abs(p - (-0.40)) < 1e-6 and r == "dual_vwap_agreement_against_signal", f"p={p}")

    p, ok, r = eng.apply_dual_vwap_gate("CE", 25700, 25800, 25750, -80.0, +0.80, 25)
    tr.check("Dual-VWAP CE against BOTH bearish VWAPs cuts by 50%", ok and abs(p - 0.40) < 1e-6 and r == "dual_vwap_agreement_against_signal", f"p={p}")

    p, ok, r = eng.apply_dual_vwap_gate("CE", 25850, 25800, 25900, -40.0, +0.80, 25)
    tr.check("Dual-VWAP divergence (session bearish vs CE) cuts by 30% (x0.70)", ok and abs(p - 0.56) < 1e-6 and r == "session_vwap_divergence_penalty", f"p={p}")

    p, ok, r = eng.apply_dual_vwap_gate("CE", 25750, 25800, 25820, +35.0, +0.80, 25)
    tr.check("Dual-VWAP trusts futures session_distance over spot-basis skew", ok and abs(p - 0.84) < 1e-6 and r == "session_vwap_aligned_rolling_divergence", f"p={p}, r={r}")

    p, ok, r = eng.apply_dual_vwap_gate("CE", 25900, 25800, 25850, +50.0, +0.80, 10)
    tr.check("Dual-VWAP warmup fallback (<15 bars) returns base_prob", ok and abs(p - 0.80) < 1e-6 and r == "session_vwap_fallback_warming_up", f"p={p}, r={r}")

    # 1B. Pure PCR & GEX Isolation (build series with RSI strictly in 50..68 so RSI>75 fade doesn't mix in)
    start_dt = make_ist_dt(9, 15)
    saw_up = np.array([25700 + 3.0 * i + (14.0 if i % 2 == 0 else -8.0) for i in range(40)], dtype=float)
    saw_dn = np.array([25900 - 3.0 * i + (-14.0 if i % 2 == 0 else 8.0) for i in range(40)], dtype=float)
    mild_df = attach_session_vwap_shadow(build_ohlcv_from_closes(saw_up, start_dt), valid=False)
    mild_dn_df = attach_session_vwap_shadow(build_ohlcv_from_closes(saw_dn, start_dt), valid=False)

    res_pcr_100 = eng.TechnicalBrain.analyze(mild_df, {"spot": float(mild_df["close"].iloc[-1]), "vix": 22.0, "pcr": 1.00, "net_gex": 0.0, "_age_s": 10})
    res_pcr_125 = eng.TechnicalBrain.analyze(mild_df, {"spot": float(mild_df["close"].iloc[-1]), "vix": 22.0, "pcr": 1.25, "net_gex": 0.0, "_age_s": 10})
    res_pcr_135 = eng.TechnicalBrain.analyze(mild_df, {"spot": float(mild_df["close"].iloc[-1]), "vix": 22.0, "pcr": 1.35, "net_gex": 0.0, "_age_s": 10})
    res_pcr_075 = eng.TechnicalBrain.analyze(mild_df, {"spot": float(mild_df["close"].iloc[-1]), "vix": 22.0, "pcr": 0.75, "net_gex": 0.0, "_age_s": 10})
    res_pcr_065 = eng.TechnicalBrain.analyze(mild_df, {"spot": float(mild_df["close"].iloc[-1]), "vix": 22.0, "pcr": 0.65, "net_gex": 0.0, "_age_s": 10})

    tr.check("PCR=1.25 has ZERO effect (tightened to >1.3)", res_pcr_100["prob"] == res_pcr_125["prob"], f"{res_pcr_100['prob']} vs {res_pcr_125['prob']}, RSI={res_pcr_100['breakdown']['rsi']}")
    tr.check("PCR=0.75 has ZERO effect (tightened to <0.7)", res_pcr_100["prob"] == res_pcr_075["prob"], f"{res_pcr_100['prob']} vs {res_pcr_075['prob']}")
    tr.check("PCR=1.35 nudges prob UP slightly (+0.10 weight)", res_pcr_135["prob"] > res_pcr_100["prob"], f"{res_pcr_100['prob']} -> {res_pcr_135['prob']}")
    tr.check("PCR=0.65 nudges prob DOWN slightly (-0.10 weight)", res_pcr_065["prob"] < res_pcr_100["prob"], f"{res_pcr_100['prob']} -> {res_pcr_065['prob']}")

    # GEX symmetry on non-overbought/non-oversold RSI
    ce_gex0 = eng.TechnicalBrain.analyze(mild_df, {"spot": float(mild_df["close"].iloc[-1]), "vix": 22.0, "pcr": 1.0, "net_gex": 0.0, "_age_s": 10})
    ce_gexp = eng.TechnicalBrain.analyze(mild_df, {"spot": float(mild_df["close"].iloc[-1]), "vix": 22.0, "pcr": 1.0, "net_gex": +100.0, "_age_s": 10})
    ce_gexn = eng.TechnicalBrain.analyze(mild_df, {"spot": float(mild_df["close"].iloc[-1]), "vix": 22.0, "pcr": 1.0, "net_gex": -100.0, "_age_s": 10})

    pe_gex0 = eng.TechnicalBrain.analyze(mild_dn_df, {"spot": float(mild_dn_df["close"].iloc[-1]), "vix": 22.0, "pcr": 1.0, "net_gex": 0.0, "_age_s": 10})
    pe_gexp = eng.TechnicalBrain.analyze(mild_dn_df, {"spot": float(mild_dn_df["close"].iloc[-1]), "vix": 22.0, "pcr": 1.0, "net_gex": +100.0, "_age_s": 10})
    pe_gexn = eng.TechnicalBrain.analyze(mild_dn_df, {"spot": float(mild_dn_df["close"].iloc[-1]), "vix": 22.0, "pcr": 1.0, "net_gex": -100.0, "_age_s": 10})

    tr.check("+GEX chop dampens CE by exact 28% & tags gex_pos_chop_dampen", abs(ce_gexp["prob"] - round(ce_gex0["prob"] * 0.72, 4)) < 0.002 and "gex_pos_chop_dampen" in ce_gexp["vwap_gate_reason"], f"{ce_gex0['prob']} -> {ce_gexp['prob']}")
    tr.check("-GEX boosts CE by exact 10% & tags gex_neg_boost", abs(ce_gexn["prob"] - min(1.0, round(ce_gex0["prob"] * 1.10, 4))) < 0.002 and "gex_neg_boost" in ce_gexn["vwap_gate_reason"], f"{ce_gex0['prob']} -> {ce_gexn['prob']}")
    tr.check("+GEX chop dampens PE by exact 28% (symmetric, non-directional)", abs(abs(pe_gexp["prob"]) - round(abs(pe_gex0["prob"]) * 0.72, 4)) < 0.002 and "gex_pos_chop_dampen" in pe_gexp["vwap_gate_reason"], f"{pe_gex0['prob']} -> {pe_gexp['prob']}")
    tr.check("-GEX boosts PE by exact 10% (symmetric, clamped)", abs(abs(pe_gexn["prob"]) - min(1.0, round(abs(pe_gex0["prob"]) * 1.10, 4))) < 0.002 and "gex_neg_boost" in pe_gexn["vwap_gate_reason"], f"{pe_gex0['prob']} -> {pe_gexn['prob']}")

    # Stale institutional data (> 300s) skips PCR & GEX multiplier
    res_stale = eng.TechnicalBrain.analyze(mild_df, {"spot": float(mild_df["close"].iloc[-1]), "vix": 22.0, "pcr": 1.50, "net_gex": +500.0, "_age_s": 350})
    tr.check("Stale institutional data (>300s) skips PCR weight & GEX multiplier", res_stale["prob"] == ce_gex0["prob"] and "gex_pos" not in res_stale["vwap_gate_reason"], f"stale={res_stale['prob']} vs neutral={ce_gex0['prob']}")

    # Conditional RSI exhaustion fade (vertical rally -> RSI > 80)
    hot_up = np.linspace(25500, 26000, 40)
    hot_df = attach_session_vwap_shadow(build_ohlcv_from_closes(hot_up, start_dt), valid=False)
    hot_neg_gex = eng.TechnicalBrain.analyze(hot_df, {"spot": 26000.0, "vix": 29.0, "pcr": 1.0, "net_gex": -100.0, "_age_s": 10})
    hot_pos_gex = eng.TechnicalBrain.analyze(hot_df, {"spot": 26000.0, "vix": 29.0, "pcr": 1.0, "net_gex": +100.0, "_age_s": 10})
    tr.check("Hot RSI (>75) rally is NOT faded in -GEX, but IS faded+dampened in +GEX",
             hot_neg_gex["breakdown"]["rsi"] > 75 and hot_neg_gex["prob"] > hot_pos_gex["prob"] * 1.35,
             f"RSI={hot_neg_gex['breakdown']['rsi']}, -GEX={hot_neg_gex['prob']}, +GEX={hot_pos_gex['prob']}")

    # Invalid/missing VIX fails closed
    for bad_vix in (0, -5, float("nan"), None):
        r_bad = eng.TechnicalBrain.analyze(mild_df, {"spot": 25760.0, "vix": bad_vix, "pcr": 1.0, "net_gex": 0.0, "_age_s": 5})
        tr.check(f"Invalid VIX={bad_vix} fails closed to HOLD prob=0.0", r_bad["signal_type"] == "HOLD" and r_bad["prob"] == 0.0)


# ==============================================================================
#  SUITE 2: TIME-OF-DAY THRESHOLDS & ENTRY WINDOWS
# ==============================================================================
def run_suite_2_time_thresholds(eng, tr: HardcoreTestRunner):
    tr.section("SUITE 2: TIME-OF-DAY THRESHOLDS & ENTRY WINDOWS")

    expected = [
        (9, 36, True, 0.80, 0.83),
        (10, 6, True, 0.80, 0.83),
        (10, 15, True, 0.80, 0.83),
        (10, 46, True, 0.75, 0.80),
        (12, 15, False, 0.75, 0.80),
        (13, 36, True, 0.78, 0.81),
        (14, 1, True, 0.78, 0.81),
        (14, 31, True, 0.82, 0.85),
        (15, 0, False, 0.82, 0.85),
    ]

    for hh, mm, exp_win, exp_sched, exp_live in expected:
        fake_dt = make_ist_dt(hh, mm)
        with patch.object(eng, "_ist_now", return_value=fake_dt):
            hm = f"{hh:02d}:{mm:02d}"
            win = eng._is_valid_entry_window(hm)
            all_sched_ok = all(abs(eng._effective_prob_threshold(idx, False) - exp_sched) < 1e-6 for idx in eng.INDICES)
            all_live_ok = all(abs(eng._effective_prob_threshold(idx, True) - exp_live) < 1e-6 for idx in eng.INDICES)
            tr.check(
                f"Time {hm} IST | window={exp_win}, sched={exp_sched:.2f}, live={exp_live:.2f}",
                win == exp_win and all_sched_ok and all_live_ok,
                f"got win={win}, sched={eng._effective_prob_threshold('NIFTY', False)}, live={eng._effective_prob_threshold('NIFTY', True)}",
            )


# ==============================================================================
#  SUITE 3: 7 MESSY SYNTHETIC MARKET REGIMES & VULNERABILITY AUDIT
# ==============================================================================
def run_suite_3_messy_regimes(eng, tr: HardcoreTestRunner):
    tr.section("SUITE 3: 7 MESSY SYNTHETIC REGIMES + LIVE VULNERABILITY AUDIT")

    warmup = 25
    scan_schedule = [(9, 36, 4), (10, 6, 10), (10, 46, 18), (13, 36, 52), (14, 1, 57), (14, 31, 63)]

    def replay_archetype(archetype: str, seed: int = 101):
        closes, pcr_s, gex_s, vix_s = generate_full_session_path(archetype, 25800.0, bars=75, seed=seed)
        rng = np.random.default_rng(seed + 999)
        pre = closes[0] + rng.normal(0, 6.0, warmup)
        full_closes = np.concatenate([pre, closes])
        start_dt = make_ist_dt(9, 15) - timedelta(minutes=5 * warmup)
        full_df = build_ohlcv_from_closes(full_closes, start_dt, bar_minutes=5, rng=rng)

        fired_signals = []
        trace = []
        for hh, mm, bar_idx in scan_schedule:
            pos_idx = warmup + bar_idx
            sub_df = full_df.iloc[: pos_idx + 1].copy().reset_index(drop=True)
            today_df = full_df.iloc[warmup : pos_idx + 1].copy().reset_index(drop=True)
            tp = (today_df["high"] + today_df["low"] + today_df["close"]) / 3.0 + 60.0
            vol = today_df["volume"].clip(lower=1.0)
            sess_vwap = float((tp * vol).sum() / vol.sum())
            sess_dist = float(today_df["close"].iloc[-1] + 60.0 - sess_vwap)

            sub_df = attach_session_vwap_shadow(
                sub_df, futures_basis=60.0, valid=True,
                force_session_distance=sess_dist, valid_bars=max(20, len(today_df)), index_key="NIFTY",
            )
            snap = {
                "spot": float(sub_df["close"].iloc[-1]),
                "vix": float(vix_s[bar_idx]),
                "pcr": float(pcr_s[bar_idx]),
                "net_gex": float(gex_s[bar_idx]),
                "_age_s": 5.0,
            }
            with patch.object(eng, "_ist_now", return_value=make_ist_dt(hh, mm)):
                res = eng.TechnicalBrain.analyze(sub_df, snap)
                thresh = eng._effective_prob_threshold("NIFTY", is_live=False)
                passed = res["signal_type"] == "SNIPER" and abs(res["prob"]) >= thresh
                trace.append((f"{hh:02d}:{mm:02d}", res["direction"], res["prob"], thresh, passed, res["vwap_gate_reason"]))
                if passed:
                    fired_signals.append((f"{hh:02d}:{mm:02d}", res["direction"], res["prob"]))
        return fired_signals, trace

    # Core directional & reversal regimes (HARD PASS/FAIL)
    sigs, _ = replay_archetype("BULL_WITH_PULLBACKS", seed=11)
    tr.check("Regime A (Bull w/ Pullbacks & Stale Bear PCR): 0 false PEs, >=2 CEs",
             sum(1 for _, d, _ in sigs if d == "PE") == 0 and sum(1 for _, d, _ in sigs if d == "CE") >= 2,
             f"fired={sigs}")

    sigs, _ = replay_archetype("BEAR_WATERFALL", seed=22)
    tr.check("Regime B (Bear Waterfall w/ Bounces & Stale Bull PCR): 0 false CEs, >=2 PEs",
             sum(1 for _, d, _ in sigs if d == "CE") == 0 and sum(1 for _, d, _ in sigs if d == "PE") >= 2,
             f"fired={sigs}")

    sigs, _ = replay_archetype("MORNING_UP_EVENING_DOWN", seed=33)
    m_ce = [s for s in sigs if s[0] < "12:00" and s[1] == "CE"]
    a_pe = [s for s in sigs if s[0] >= "13:30" and s[1] == "PE"]
    tr.check("Regime C (Morning Up -> Evening Down): catches Morning CE AND Afternoon PE",
             len(m_ce) >= 1 and len(a_pe) >= 1, f"m_ce={len(m_ce)}, a_pe={len(a_pe)}")

    sigs, _ = replay_archetype("MORNING_DOWN_EVENING_UP", seed=44)
    m_pe = [s for s in sigs if s[0] < "12:00" and s[1] == "PE"]
    a_ce = [s for s in sigs if s[0] >= "13:30" and s[1] == "CE"]
    tr.check("Regime D (Morning Crash -> Afternoon V-Squeeze): catches Morning PE AND Afternoon CE",
             len(m_pe) >= 1 and len(a_ce) >= 1, f"m_pe={len(m_pe)}, a_ce={len(a_ce)}")

    # Hardcore Vulnerability Audits (expose real mathematical edge-case flaws!)
    # Audit 1: +GEX Pinned Chop Saturation Bug (1.0 * 0.85 = 0.85 > 0.82!)
    sigs_e, _ = replay_archetype("POS_GEX_PINNED_CHOP", seed=55)
    tr.audit(
        "Audit 1 (+GEX Pinned Chop Saturation): should fire <=1/6 scans",
        len(sigs_e) <= 1,
        f"FIRED {len(sigs_e)}/6 at prob=0.85! (_PROB_NORM=1.6 clips chop to 1.0, and 1.0*0.85=0.85 still clears 0.75-0.82!)",
    )

    # Audit 2: 09:36 Opening Fakeout Saturation Bug
    sigs_f, trace_f = replay_archetype("OPENING_WHIPSAW_TRAP", seed=66)
    open_fired = [s for s in sigs_f if s[0] == "09:36"]
    tr.audit(
        "Audit 2 (09:36 Opening Fakeout in +GEX): should be blocked by 0.80 guard",
        len(open_fired) == 0,
        f"FIRED at 09:36 with prob={trace_f[0][2]} vs thresh={trace_f[0][3]} (same 1.0*0.85=0.85 saturation!)",
    )

    # Audit 3: High-VIX (30.2) Dampening Undone by Post-Norm Multipliers
    sigs_g, trace_g = replay_archetype("HIGH_VIX_PANIC", seed=77)
    max_p = max(abs(t[2]) for t in trace_g)
    tr.audit(
        "Audit 3 (VIX=30.2 Panic Dampening): 0.60x VIX cut should cap prob < 0.80",
        len(sigs_g) == 0 and max_p < 0.80,
        f"FIRED {len(sigs_g)}/6 (max_prob={max_p:.3f}) because Dual-VWAP (1.15x) & -GEX (1.10x) run AFTER VIX cut!",
    )

    # Audit 4: Stale Institutional Data Leak into RSI Exhaustion Fade
    hot_up = np.linspace(25500, 26000, 40)
    hot_df = attach_session_vwap_shadow(build_ohlcv_from_closes(hot_up, make_ist_dt(9, 15)), valid=False)
    r_neu = eng.TechnicalBrain.analyze(hot_df, {"spot": 26000.0, "vix": 22.0, "pcr": 1.0, "net_gex": 0.0, "_age_s": 350})
    r_stale_gex = eng.TechnicalBrain.analyze(hot_df, {"spot": 26000.0, "vix": 22.0, "pcr": 0.50, "net_gex": +500.0, "_age_s": 350})
    tr.audit(
        "Audit 4 (Stale PCR/GEX Leak in RSI>75 Fade): age_s=350 should NOT alter RSI fade",
        r_neu["prob"] == r_stale_gex["prob"],
        f"neutral={r_neu['prob']} vs stale_gex_pcr={r_stale_gex['prob']} (gex_positive/pcr_bear not gated by age_s<=300 before RSI fade!)",
    )


# ==============================================================================
#  SUITE 4: CORRUPTED & ADVERSARIAL DATA TORTURE TEST
# ==============================================================================
def run_suite_4_corrupted_data(eng, tr: HardcoreTestRunner):
    tr.section("SUITE 4: CORRUPTED & ADVERSARIAL DATA TORTURE TEST")

    fetcher = eng.SignalDataFetcher()

    bad_payloads = {
        "spot_samples_quality": {"candle_quality": "spot_samples_not_true_ohlc", "candles": [{"open": 1, "high": 2, "low": 1, "close": 2, "timestamp": "2026-12-01T04:00:00Z"}] * 10},
        "missing_timestamps": {"candles": [{"open": 100, "high": 105, "low": 95, "close": 102}] * 12},
        "inverted_high_low": {"candles": [{"timestamp": f"2026-12-01T04:{i:02d}:00Z", "open": 100, "high": 90, "low": 110, "close": 100} for i in range(12)]},
        "nan_and_neg_prices": {"candles": [{"timestamp": f"2026-12-01T04:{i:02d}:00Z", "open": float("nan"), "high": -5, "low": 0, "close": float("inf")} for i in range(12)]},
        "too_few_bars": {"candles": [{"timestamp": f"2026-12-01T04:{i:02d}:00Z", "open": 100, "high": 105, "low": 95, "close": 102} for i in range(4)]},
        "non_dict_garbage": "corrupted_string_payload",
    }
    for name, payload in bad_payloads.items():
        df_out = fetcher._candles_from_snapshot(payload)
        tr.check(f"_candles_from_snapshot rejects '{name}' safely", isinstance(df_out, pd.DataFrame) and df_out.empty)

    now_ist = make_ist_dt(10, 30)
    with patch.object(eng, "_ist_now", return_value=now_ist):
        r1 = eng._calculate_futures_session_vwap([])
        tr.check("Session VWAP rejects empty rows", not r1["valid"] and r1["reason"] == "missing_futures_data")

        late_rows = [
            {
                "timestamp": (make_ist_dt(9, 40) + timedelta(minutes=i)).astimezone(ZoneInfo("UTC")).isoformat(),
                "open": 25800, "high": 25810, "low": 25795, "close": 25805,
                "volume": 5000, "tick_count": 10, "is_complete": True, "quality_status": "VALID",
            }
            for i in range(25)
        ]
        with patch.object(pd.Timestamp, "now", return_value=pd.Timestamp(make_ist_dt(10, 5)).tz_convert("UTC")):
            r2 = eng._calculate_futures_session_vwap(late_rows)
            tr.check("Session VWAP rejects late-starting history (>09:20)", not r2["valid"] and r2["reason"] == "incomplete_session_history", f"reason={r2['reason']}")

        zero_vol_rows = [
            {
                "timestamp": (make_ist_dt(9, 15) + timedelta(minutes=i)).astimezone(ZoneInfo("UTC")).isoformat(),
                "open": 25800, "high": 25810, "low": 25795, "close": 25805,
                "volume": 0, "tick_count": 10, "is_complete": True, "quality_status": "VALID",
            }
            for i in range(30)
        ]
        with patch.object(pd.Timestamp, "now", return_value=pd.Timestamp(make_ist_dt(9, 45)).tz_convert("UTC")):
            r3 = eng._calculate_futures_session_vwap(zero_vol_rows)
            tr.check("Session VWAP rejects zero-volume bars", not r3["valid"] and r3["reason"] == "insufficient_valid_volume_bars", f"reason={r3['reason']}")

    short_df = build_ohlcv_from_closes(np.linspace(25700, 25750, 12), make_ist_dt(9, 15))
    rw = eng.TechnicalBrain.analyze(short_df, {"spot": 25750.0, "vix": 15.0, "pcr": 1.0, "net_gex": 0.0, "_age_s": 5})
    tr.check("TechnicalBrain returns WARMUP when candles < 20", rw["signal_type"] == "WARMUP")

    flat_df = build_ohlcv_from_closes(np.linspace(25700, 25880, 35), make_ist_dt(9, 15))
    flat_df["volume"] = 0.0
    rf = eng.TechnicalBrain.analyze(flat_df, {"spot": 25880.0, "vix": 15.0, "pcr": 1.0, "net_gex": -50.0, "_age_s": 5})
    tr.check("Flat zero-volume index spot data bypasses vol_surge safely", rf["vol_surge"] is True and rf["direction"] == "CE")

    tr.check("_snapshot_is_fresh rejects None/NaN/future/stale",
             not eng._snapshot_is_fresh({"_age_s": None}, 120)
             and not eng._snapshot_is_fresh({"_age_s": float("nan")}, 120)
             and not eng._snapshot_is_fresh({"_age_s": -5}, 120)
             and not eng._snapshot_is_fresh({"_age_s": 125}, 120)
             and eng._snapshot_is_fresh({"_age_s": 45}, 120))


# ==============================================================================
#  SUITE 5: ALL STRATEGIES, REVERSALS, TARGET MONITOR & ATOMIC CLOSE GUARD
# ==============================================================================
def run_suite_5_strategies_and_monitor(eng, tr: HardcoreTestRunner):
    tr.section("SUITE 5: STRATEGIES, BREAKOUT RETEST, 0DTE, MONITOR & ATOMIC GUARD")

    # 5A. StrategyEngine.sniper
    base_analysis = {"signal_type": "SNIPER", "direction": "CE", "prob": 0.88, "atr": 35.0, "vol_surge": False, "breakdown": {"vix": 15.0}}
    snap = {"spot": 25820.0, "vix": 15.0}
    with patch.object(eng, "_get_expiry", return_value="08 DEC 26"):
        blocked_vol = eng.StrategyEngine.sniper(base_analysis, snap, "NIFTY")
        tr.check("Sniper blocks when vol_surge=False", not blocked_vol["active"])

        base_analysis["vol_surge"] = True
        norm_s = eng.StrategyEngine.sniper(base_analysis, snap, "NIFTY", is_reversal=False)
        rev_s = eng.StrategyEngine.sniper(base_analysis, snap, "NIFTY", is_reversal=True)
        hi_vix_s = eng.StrategyEngine.sniper(base_analysis, {"spot": 25820.0, "vix": 25.0}, "NIFTY", is_reversal=False)

        tr.check("Sniper selects 1-step ITM strike (CE: ATM - gap)", norm_s["active"] and norm_s["strike"] == 25750, f"strike={norm_s['strike']}")
        tr.check("Sniper reversal has tighter SL & delayed trail (0.80 * TP)",
                 rev_s["sl_pts"] < norm_s["sl_pts"] and rev_s["trail_pts"] > norm_s["trail_pts"],
                 f"norm SL/trail={norm_s['sl_pts']}/{norm_s['trail_pts']}, rev={rev_s['sl_pts']}/{rev_s['trail_pts']}")
        tr.check("Sniper VIX=25 scales SL & TP by 1.55x", hi_vix_s["sl_pts"] > norm_s["sl_pts"] and hi_vix_s["tp_pts"] > norm_s["tp_pts"],
                 f"VIX15={norm_s['sl_pts']}/{norm_s['tp_pts']} -> VIX25={hi_vix_s['sl_pts']}/{hi_vix_s['tp_pts']}")

    # 5B. Strong Breakout Retest State Machine
    rows = []
    t0 = make_ist_dt(9, 15)
    for i in range(21):
        rows.append({"timestamp": t0 + timedelta(minutes=i), "open": 25795.0, "high": 25815.0, "low": 25785.0, "close": 25805.0, "volume": 1000.0, "is_complete": True})

    weak_df = pd.DataFrame(rows + [{"timestamp": t0 + timedelta(minutes=21), "open": 25805.0, "high": 25832.0, "low": 25804.0, "close": 25830.0, "volume": 1200.0, "is_complete": True}])
    pending = {}
    bk_weak = eng.StrategyEngine.strong_breakout_retest(weak_df, 25830.0, "NIFTY", pending, now_ts=1000.0)
    tr.check("Strong Breakout rejects weak volume (1.2x < 1.7x)", not bk_weak["active"] and bk_weak["reason"] == "breakout_filters_not_met")

    bk_df = pd.DataFrame(rows + [{"timestamp": t0 + timedelta(minutes=21), "open": 25806.0, "high": 25833.0, "low": 25805.0, "close": 25830.0, "volume": 2400.0, "is_complete": True}])
    bk_det = eng.StrategyEngine.strong_breakout_retest(bk_df, 25830.0, "NIFTY", pending, now_ts=1000.0)
    tr.check("Strong Breakout detects valid UP breakout & arms pending retest",
             bk_det["active"] and bk_det["stage"] == "BREAKOUT_DETECTED" and pending.get("direction") == "UP",
             f"level={bk_det['level']}, vol={bk_det.get('volume_ratio')}x")

    retest_df = pd.concat([bk_df, pd.DataFrame([{"timestamp": t0 + timedelta(minutes=22), "open": 25818.0, "high": 25842.0, "low": 25814.0, "close": 25838.0, "volume": 1800.0, "is_complete": True}])], ignore_index=True)
    bk_conf = eng.StrategyEngine.strong_breakout_retest(retest_df, 25838.0, "NIFTY", pending, now_ts=1180.0)
    tr.check("Strong Breakout confirms UP retest & clears pending state",
             bk_conf["active"] and bk_conf["stage"] == "RETEST_CONFIRMED" and len(pending) == 0,
             f"stage={bk_conf['stage']}, body={bk_conf.get('body_ratio')}")

    pending_exp = {"direction": "DOWN", "level": 25785.0, "created_at": 1000.0}
    bk_exp = eng.StrategyEngine.strong_breakout_retest(retest_df, 25770.0, "NIFTY", pending_exp, now_ts=2000.0)
    tr.check("Strong Breakout expires stale pending retest (>900s)", not bk_exp["active"] and bk_exp["reason"] == "retest_expired" and len(pending_exp) == 0)

    # 5C. Swing, Iron Condor & Breakout Watch
    with patch.object(eng, "_ist_now", return_value=make_ist_dt(14, 0)), patch.object(eng, "_get_expiry", return_value="15 DEC 26"):
        sw_an = {"atr": 35.0, "prob": 0.85, "swing": {"swing_allowed": True, "direction": "CE", "swing_score": 5, "conviction": "EXTREME", "rationale": "Test"}}
        sw = eng.StrategyEngine.swing(sw_an, {"spot": 25800.0, "vix": 15.0}, "NIFTY")
        ic = eng.StrategyEngine.chop_sell(sw_an, {"spot": 25800.0, "vix": 15.0}, "NIFTY")
        bw = eng.StrategyEngine.breakout_watch(bk_df, 25830.0, "NIFTY")
        tr.check("Swing, Iron Condor & Breakout Watch all produce valid structures",
                 sw["active"] and ic["active"] and ic["short_call"] > ic["short_put"] and bw["active"] and bw["bull_break"] >= bw["bear_break"])

    # 5D. TargetMonitor Ladder + Moonbag Ratchet + Blind-Stop + Atomic Close Guard
    mock_fetcher = MagicMock()
    mon = eng.TargetMonitor(mock_fetcher, start_thread=False)

    sig = eng.ActiveSignal(
        signal_id="TEST_LADDER_1", index_key="NIFTY", direction="CE",
        strike=25750, expiry="08 DEC 26", entry_premium=200.0,
        sl_pts=35.0, tp_pts=100.0, trail_pts=50.0, lot_size=65,
        signal_type="JACKPOT", is_free_signal=False,
    )
    mon.register(sig, record_ledger=False, persist_state=False, submit_live_entry=False)

    mock_fetcher.get_option_premium.side_effect = lambda *a, **k: 242.0
    mon._check_one(sig)
    tr.check("TargetMonitor T1 hit trails SL above entry (204.0)", sig.targets[0]["hit"] and sig.sl_price == 204.0, f"SL={sig.sl_price}")

    mock_fetcher.get_option_premium.side_effect = lambda *a, **k: 272.0
    mon._check_one(sig)
    tr.check("TargetMonitor T2 hit locks SL at T1 (240.0)", sig.targets[1]["hit"] and sig.sl_price == 240.0, f"SL={sig.sl_price}")

    mock_fetcher.get_option_premium.side_effect = lambda *a, **k: 286.0
    mon._check_one(sig)
    tr.check("TargetMonitor T2.5 hit locks SL at T2 (270.0)", sig.targets[2]["hit"] and sig.sl_price == 270.0, f"SL={sig.sl_price}")

    mock_fetcher.get_option_premium.side_effect = lambda *a, **k: 305.0
    mon._check_one(sig)
    tr.check("TargetMonitor Final Target triggers Moonbag & locks SL at T2.5 (285.0)",
             sig.moonbag and sig.sl_price == 285.0 and sig.active, f"SL={sig.sl_price}, moonbag={sig.moonbag}")

    moved = sig.ratchet_sl(curr=340.0, atr=20.0, swing_low=315.0)
    tr.check("Moonbag ratchet_sl moves SL UP to 310.0", moved and sig.sl_price == 310.0, f"SL={sig.sl_price}")
    moved_down = sig.ratchet_sl(curr=312.0, atr=30.0, swing_low=250.0)
    tr.check("Moonbag ratchet_sl NEVER lowers SL", not moved_down and sig.sl_price == 310.0, f"SL={sig.sl_price}")

    # Blind-Stop Fallback
    exit_calls = []
    sys.modules["trading_live.engine_hooks"].submit_engine_exit = MagicMock(
        side_effect=lambda s, r, p: (exit_calls.append((s.signal_id, r, p)), True)[1]
    )
    blind_sig = eng.ActiveSignal(
        signal_id="TEST_BLIND_1", index_key="NIFTY", direction="PE",
        strike=25900, expiry="08 DEC 26", entry_premium=180.0,
        sl_pts=35.0, tp_pts=90.0, trail_pts=45.0, lot_size=65,
        signal_type="JACKPOT", is_free_signal=False,
    )
    mon.register(blind_sig, record_ledger=False, persist_state=False, submit_live_entry=False)
    mock_fetcher.get_option_premium.side_effect = lambda *a, side="bid", **k: 0.0 if side == "bid" else 140.0
    mon._check_one(blind_sig)
    tr.check("Blind-Stop grace period (<10s missing bid) holds without panic", blind_sig.active and len(exit_calls) == 0)

    blind_sig._blind_since = time.time() - 12.0
    mon._check_one(blind_sig)
    tr.check("Blind-Stop >=10s falls back to LTP & executes SL exit!",
             not blind_sig.active and len(exit_calls) == 1 and exit_calls[0][1] == "SL",
             f"exit_calls={exit_calls}")

    # Multi-Threaded Atomic Close Guard
    atomic_calls = []

    def slow_exit(s, r, p):
        time.sleep(0.03)
        atomic_calls.append((s.signal_id, r, p))
        return True

    sys.modules["trading_live.engine_hooks"].submit_engine_exit = MagicMock(side_effect=slow_exit)
    race_sig = eng.ActiveSignal(
        signal_id="TEST_ATOMIC_RACE", index_key="SENSEX", direction="CE",
        strike=84000, expiry="08 DEC 26", entry_premium=500.0,
        sl_pts=120.0, tp_pts=300.0, trail_pts=150.0, lot_size=20,
        signal_type="JACKPOT", is_free_signal=False,
    )
    mon.register(race_sig, record_ledger=False, persist_state=False, submit_live_entry=False)
    mock_fetcher.get_option_premium.side_effect = lambda *a, **k: 370.0

    barrier = threading.Barrier(16)
    threads = [threading.Thread(target=lambda: (barrier.wait(), mon._check_one(race_sig))) for _ in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    tr.check("Atomic Close Guard: 16 concurrent SL threads fire STRICTLY 1 broker exit",
             len(atomic_calls) == 1 and not race_sig.active, f"exit_count={len(atomic_calls)}")

    # 5E. End-to-End DailySignalEngine.run_scan(): Reversal Auto-Close & Zero-to-Hero (0DTE)
    with patch.object(eng.SignalDataFetcher, "_auth", return_value=False):
        engine_inst = eng.DailySignalEngine()
    engine_inst.monitor._signals.clear()

    # Use clean directional bearish bars (avoid random seed-42 73% bullish hammer pin-bar on bar 44)
    bear_df = build_ohlcv_from_closes(
        np.linspace(26100, 25650, 45), make_ist_dt(9, 15), vol_spikes={44: 2.2}, wick_scale=0.0002
    )
    bear_df.loc[bear_df.index[-1], ["open", "high", "low", "close"]] = [25662.0, 25664.0, 25648.0, 25650.0]
    bear_df = attach_session_vwap_shadow(
        bear_df,
        futures_basis=50.0, valid=True, force_session_distance=-180.0, valid_bars=40, index_key="NIFTY",
    )
    bear_snap = {"spot": 25650.0, "vix": 15.0, "pcr": 0.65, "net_gex": -120.0, "candles": bear_df, "_age_s": 5.0}

    existing_ce = eng.ActiveSignal(
        signal_id="REV_OPEN_CE", index_key="NIFTY", direction="CE",
        strike=25800, expiry="08 DEC 26", entry_premium=220.0,
        sl_pts=35.0, tp_pts=90.0, trail_pts=45.0, lot_size=65,
        signal_type="JACKPOT", is_free_signal=False,
    )
    engine_inst.monitor.register(existing_ce, record_ledger=False, persist_state=False, submit_live_entry=False)
    engine_inst._last_prob["NIFTY"] = -0.30
    engine_inst._trade_open_time["NIFTY"] = time.time() - 300  # 5m < 15m min hold
    engine_inst._last_reversal_time["NIFTY"] = 0

    engine_inst.fetcher.fetch_vix = MagicMock(return_value=15.0)
    engine_inst.fetcher.get_index_data = MagicMock(side_effect=lambda k: bear_snap if k == "NIFTY" else {"spot": 0.0, "candles": pd.DataFrame(), "_age_s": 5.0})
    engine_inst.fetcher.get_option_premium = MagicMock(return_value=165.0)
    engine_inst.fetcher.get_option_quote = MagicMock(return_value={"entry_eligible": True, "ltp": 165.0, "quote_valid": True, "bid": 164.0, "ask": 165.0})
    engine_inst.fetcher.get_option_greeks = MagicMock(return_value={})
    sys.modules["trading_live.engine_hooks"].submit_engine_exit = MagicMock(return_value=True)

    with patch.object(eng, "_ist_now", return_value=make_ist_dt(10, 46)), \
         patch.object(eng, "_get_expiry", side_effect=lambda idx, trade_type="INTRADAY", **kw: "" if trade_type == "ZERO_TO_HERO" else "08 DEC 26"):
        engine_inst.run_scan("Rev Block Test", stealth_mode=True)
    tr.check("Reversal BLOCKED when existing trade open < 15 mins",
             existing_ce.active and engine_inst.monitor.get_active_direction("NIFTY") == "CE")

    engine_inst._trade_open_time["NIFTY"] = time.time() - 1500
    engine_inst._last_prob["NIFTY"] = -0.40
    with patch.object(eng, "_ist_now", return_value=make_ist_dt(10, 46)), \
         patch.object(eng, "_get_expiry", side_effect=lambda idx, trade_type="INTRADAY", **kw: "" if trade_type == "ZERO_TO_HERO" else "08 DEC 26"):
        engine_inst.run_scan("Rev Flip Test", stealth_mode=True)
    tr.check("Reversal EXECUTES clean CE -> PE flip when hold >= 15m, 2-bar & RSI exhausted",
             (not existing_ce.active) and engine_inst.monitor.get_active_direction("NIFTY") == "PE",
             f"old_active={existing_ce.active}, new_dir={engine_inst.monitor.get_active_direction('NIFTY')}")

    engine_inst.monitor._signals.clear()
    engine_inst._last_sniper.clear()
    with patch.object(eng, "_ist_now", return_value=make_ist_dt(13, 45)), \
         patch.object(eng, "_get_expiry", side_effect=lambda idx, trade_type="INTRADAY", **kw: "01 DEC 26" if trade_type == "ZERO_TO_HERO" else "08 DEC 26"):
        engine_inst.run_scan("0DTE Hero Test", stealth_mode=True)
    active_sigs = [s for s in engine_inst.monitor._signals.values() if s.active]
    tr.check("Zero-to-Hero (0DTE) triggers at 13:45 IST when same-day expiry & prob >= 0.85",
             len(active_sigs) == 1 and active_sigs[0].signal_type == "ZERO_HERO" and active_sigs[0].expiry == "01 DEC 26",
             f"signals={[(s.signal_type, s.expiry, s.strike, s.direction) for s in active_sigs]}")


# ==============================================================================
#  SUITE 6: 40-DAY MESSY SYNTHETIC STRESS BENCHMARK (OLD vs NEW, ALL 4 INDICES)
# ==============================================================================

def run_suite_6_40day_benchmark(eng, tr: HardcoreTestRunner):
    tr.section("SUITE 6: 40-DAY MESSY SYNTHETIC STRESS BENCHMARK (OLD vs NEW)")

    archetypes = [
        ("BULL_WITH_PULLBACKS", 8),
        ("BEAR_WATERFALL", 7),
        ("MORNING_UP_EVENING_DOWN", 7),
        ("MORNING_DOWN_EVENING_UP", 6),
        ("POS_GEX_PINNED_CHOP", 7),
        ("OPENING_WHIPSAW_TRAP", 5),
    ]
    index_starts = {"NIFTY": 25800.0, "BANKNIFTY": 63500.0, "FINNIFTY": 28600.0, "SENSEX": 84200.0}
    old_min_probs = {"NIFTY": 0.60, "BANKNIFTY": 0.68, "FINNIFTY": 0.62, "SENSEX": 0.68}
    scan_schedule = [(9, 36, 4), (10, 6, 10), (10, 46, 18), (13, 36, 52), (14, 1, 57), (14, 31, 63)]
    warmup = 25

    stats = {
        "OLD": {"total": 0, "wins": 0, "pnl_pts": 0.0, "chop_fires": 0, "open_trap_fires": 0, "counter_trend": 0, "rev_afternoon": 0},
        "NEW": {"total": 0, "wins": 0, "pnl_pts": 0.0, "chop_fires": 0, "open_trap_fires": 0, "counter_trend": 0, "rev_afternoon": 0},
    }
    regime_breakdown = {}

    day_num = 0
    for arch, count in archetypes:
        regime_breakdown[arch] = {"OLD_n": 0, "OLD_wr": 0, "OLD_pts": 0.0, "NEW_n": 0, "NEW_wr": 0, "NEW_pts": 0.0}
        for _ in range(count):
            day_num += 1
            for idx_key, base_spot in index_starts.items():
                seed = day_num * 100 + list(index_starts.keys()).index(idx_key)
                closes, pcr_s, gex_s, vix_s = generate_full_session_path(arch, base_spot, bars=75, seed=seed)
                scale = base_spot / 25800.0
                closes = base_spot + (closes - base_spot) * scale

                rng = np.random.default_rng(seed + 777)
                pre = closes[0] + rng.normal(0, 6.0 * scale, warmup)
                full_closes = np.concatenate([pre, closes])
                start_dt = make_ist_dt(9, 15) - timedelta(minutes=5 * warmup)
                full_df = build_ohlcv_from_closes(full_closes, start_dt, bar_minutes=5, rng=rng)

                for hh, mm, bar_idx in scan_schedule:
                    pos_idx = warmup + bar_idx
                    sub_df = full_df.iloc[: pos_idx + 1].copy().reset_index(drop=True)
                    today_df = full_df.iloc[warmup : pos_idx + 1].copy().reset_index(drop=True)
                    tp = (today_df["high"] + today_df["low"] + today_df["close"]) / 3.0 + 60.0 * scale
                    vol = today_df["volume"].clip(lower=1.0)
                    sess_vwap = float((tp * vol).sum() / vol.sum())
                    sess_dist = float(today_df["close"].iloc[-1] + 60.0 * scale - sess_vwap)
                    sub_df = attach_session_vwap_shadow(
                        sub_df, futures_basis=60.0 * scale, valid=True,
                        force_session_distance=sess_dist, valid_bars=max(20, len(today_df)), index_key=idx_key,
                    )
                    spot_now = float(sub_df["close"].iloc[-1])
                    snap = {"spot": spot_now, "vix": float(vix_s[bar_idx]), "pcr": float(pcr_s[bar_idx]), "net_gex": float(gex_s[bar_idx]), "_age_s": 5.0}

                    fwd_idx = min(len(closes) - 1, bar_idx + 6)
                    fwd_move = (closes[fwd_idx] - spot_now) / scale

                    with patch.object(eng, "_ist_now", return_value=make_ist_dt(hh, mm)):
                        new_res = eng.TechnicalBrain.analyze(sub_df, snap)
                        new_thresh = eng._effective_prob_threshold(idx_key, is_live=False)
                        new_fire = new_res["signal_type"] == "SNIPER" and abs(new_res["prob"]) >= new_thresh

                        old_prob, old_dir = score_old_v11_reference(sub_df, snap)
                        now_h = hh + mm / 60.0
                        old_thresh = old_min_probs[idx_key] + (0.07 if now_h >= 14.25 else (0.03 if now_h >= 13.5 else 0.0))
                        old_fire = abs(old_prob) >= max(0.55, old_thresh)

                    for label, fired, direction in (("OLD", old_fire, old_dir), ("NEW", new_fire, new_res["direction"])):
                        if not fired:
                            continue
                        signed_pts = fwd_move if direction == "CE" else -fwd_move
                        win = signed_pts > 0
                        st = stats[label]
                        st["total"] += 1
                        st["wins"] += int(win)
                        st["pnl_pts"] += signed_pts
                        if arch == "POS_GEX_PINNED_CHOP":
                            st["chop_fires"] += 1
                        if arch == "OPENING_WHIPSAW_TRAP" and hh == 9 and mm == 36:
                            st["open_trap_fires"] += 1
                        if (arch == "BULL_WITH_PULLBACKS" and direction == "PE") or (arch == "BEAR_WATERFALL" and direction == "CE"):
                            st["counter_trend"] += 1
                        if (arch == "MORNING_UP_EVENING_DOWN" and hh >= 13 and direction == "PE") or (arch == "MORNING_DOWN_EVENING_UP" and hh >= 13 and direction == "CE"):
                            st["rev_afternoon"] += 1

                        rb = regime_breakdown[arch]
                        rb[f"{label}_n"] += 1
                        rb[f"{label}_wr"] += int(win)
                        rb[f"{label}_pts"] += signed_pts

    print(f"\n  {'METRIC':<34} | {'OLD ENGINE':>14} | {'NEW ENGINE':>14} | {'DELTA':>10}")
    print("  " + "-" * 78)
    for key, label in [
        ("total", "Total Signals Fired (40d x 4 idx)"),
        ("chop_fires", "+GEX Chop Fakeouts Fired"),
        ("open_trap_fires", "09:36 Opening Trap Fires"),
        ("counter_trend", "Counter-Trend Bleed Fires"),
        ("rev_afternoon", "Afternoon Reversals Captured"),
    ]:
        ov, nv = stats["OLD"][key], stats["NEW"][key]
        print(f"  {label:<34} | {ov:>14d} | {nv:>14d} | {nv - ov:>+10d}")

    old_wr = 100.0 * stats["OLD"]["wins"] / max(1, stats["OLD"]["total"])
    new_wr = 100.0 * stats["NEW"]["wins"] / max(1, stats["NEW"]["total"])
    old_exp = stats["OLD"]["pnl_pts"] / max(1, stats["OLD"]["total"])
    new_exp = stats["NEW"]["pnl_pts"] / max(1, stats["NEW"]["total"])
    print(f"  {'Directional Win Rate (30m fwd)':<34} | {old_wr:>13.1f}% | {new_wr:>13.1f}% | {new_wr - old_wr:>+9.1f}%")
    print(f"  {'Expectancy (NIFTY-eq pts/trade)':<34} | {old_exp:>+14.2f} | {new_exp:>+14.2f} | {new_exp - old_exp:>+10.2f}")

    print(f"\n  {'REGIME BREAKDOWN':<26} | {'OLD (n / WR / exp)':>22} | {'NEW (n / WR / exp)':>22}")
    print("  " + "-" * 76)
    for arch, rb in regime_breakdown.items():
        owr = 100.0 * rb["OLD_wr"] / max(1, rb["OLD_n"])
        oex = rb["OLD_pts"] / max(1, rb["OLD_n"])
        nwr = 100.0 * rb["NEW_wr"] / max(1, rb["NEW_n"])
        nex = rb["NEW_pts"] / max(1, rb["NEW_n"])
        print(f"  {arch:<26} | {rb['OLD_n']:>3d} / {owr:>4.1f}% / {oex:>+6.1f} | {rb['NEW_n']:>3d} / {nwr:>4.1f}% / {nex:>+6.1f}")

    print()
    tr.check("NEW engine slashes +GEX chop fakeouts vs OLD", stats["NEW"]["chop_fires"] < stats["OLD"]["chop_fires"],
             f"OLD={stats['OLD']['chop_fires']} -> NEW={stats['NEW']['chop_fires']}")
    tr.check("NEW engine slashes counter-trend fires vs OLD", stats["NEW"]["counter_trend"] < stats["OLD"]["counter_trend"],
             f"OLD={stats['OLD']['counter_trend']} -> NEW={stats['NEW']['counter_trend']}")
    tr.check("NEW engine improves per-trade expectancy vs OLD", new_exp > old_exp,
             f"OLD={old_exp:+.2f} pts -> NEW={new_exp:+.2f} pts")
    tr.check("NEW engine STILL captures afternoon reversals on flip days", stats["NEW"]["rev_afternoon"] >= 20,
             f"captured={stats['NEW']['rev_afternoon']}")


# ==============================================================================
#  SUITE 7: PRICE ACTION GATE, 4 SETUPS, ORB-15M & PAPER-MIRROR SAFETY
# ==============================================================================
def run_suite_7_price_action_and_paper_mirroring(eng, tr: HardcoreTestRunner):
    tr.section("SUITE 7: PRICE ACTION GATE, 4 SETUPS, ORB-15M & PAPER-MIRROR SAFETY")

    def _ts(n: int, hh: int = 9, mm: int = 15, step: int = 5):
        base = make_ist_dt(hh, mm)
        return [pd.Timestamp(base) + pd.Timedelta(minutes=step * i) for i in range(n)]

    # 7A. Dec 1 1:50 PM Exhausted Afternoon Bottom Trap -> dampened < 0.78 & extended=True
    c_t = np.linspace(26100, 25820, 25).tolist() + [25830, 25845, 25835, 25855, 25860]
    o_t = [c_t[0]] + c_t[:-1]
    h_t = [max(o, c) + 8.0 for o, c in zip(o_t, c_t)]
    l_t = [min(o, c) - 8.0 for o, c in zip(o_t, c_t)]
    o_t[-1], c_t[-1], h_t[-1], l_t[-1] = 25848.0, 25856.0, 25858.0, 25825.0
    df_trap = pd.DataFrame({
        "timestamp": _ts(30), "open": o_t, "high": h_t, "low": l_t, "close": c_t, "volume": [1000.0] * 30,
    })
    with patch.object(eng, "_ist_now", return_value=make_ist_dt(13, 50)):
        p_trap, m_trap = eng.apply_price_action_gate(
            df_trap, spot=25856.0, direction="PE", atr=15.0, base_prob=-1.0, index_key="NIFTY"
        )
    tr.check(
        "Dec 1 1:50 PM exhausted bottom trap dampened below 0.78 & flagged extended",
        abs(p_trap) < 0.78 and m_trap["extended"] is True,
        f"prob={p_trap:.4f}, mult={m_trap['mult']}, tags={m_trap['tags']}",
    )

    # 7B. Session VWAP Pullback & Rejection boosts conviction
    c_v = [26020, 26010, 26005, 26002, 25995, 25990, 25985, 25980, 25972, 25965,
           25960, 25955, 25950, 25948, 25945, 25942, 25940, 25945, 25952, 25958,
           25965, 25970, 25973, 25972, 25945]
    o_v = [26025] + c_v[:-1]
    o_v[-1] = 25973
    h_v = [max(o, c) + 4 for o, c in zip(o_v, c_v)]
    l_v = [min(o, c) - 4 for o, c in zip(o_v, c_v)]
    h_v[-2], h_v[-1], l_v[-1] = 25976, 25975, 25943
    df_vwap = pd.DataFrame({
        "timestamp": _ts(25), "open": o_v, "high": h_v, "low": l_v, "close": c_v,
        "volume": [1000.0] * 24 + [1800.0],
    })
    with patch.object(eng, "_ist_now", return_value=make_ist_dt(10, 45)):
        p_v, m_v = eng.apply_price_action_gate(
            df_vwap, spot=25945.0, direction="PE", atr=15.0, base_prob=-0.74,
            index_key="NIFTY", session_vwap=25975.0, rolling_vwap=25974.0,
        )
    tr.check(
        "Session VWAP Pullback & Rejection detects setup & boosts prob",
        abs(p_v) > 0.78 and m_v["setup"] == "VWAP_PULLBACK",
        f"prob={p_v:.4f}, setup={m_v['setup']}",
    )

    # 7C. Liquidity Sweep penalizes trapped breakout chaser & rewards fade
    df_sw = df_vwap.copy()
    df_sw.loc[df_sw.index[-1], ["open", "high", "low", "close"]] = [26025.0, 26055.0, 26018.0, 26020.0]
    with patch.object(eng, "_ist_now", return_value=make_ist_dt(10, 45)):
        p_sw_ce, m_sw_ce = eng.apply_price_action_gate(
            df_sw, spot=26020.0, direction="CE", atr=15.0, base_prob=0.85, index_key="NIFTY", gex_positive=True
        )
        p_sw_pe, m_sw_pe = eng.apply_price_action_gate(
            df_sw, spot=26020.0, direction="PE", atr=15.0, base_prob=-0.75, index_key="NIFTY", gex_positive=True
        )
    tr.check(
        "Liquidity Sweep penalizes opposing CE trap & tags fade PE setup",
        "pa_trap_bear_sweep_against" in m_sw_ce["tags"]
        and p_sw_ce < 0.75
        and m_sw_pe["setup"] == "LIQUIDITY_SWEEP",
        f"ce={p_sw_ce:.4f}, pe={p_sw_pe:.4f}, pe_setup={m_sw_pe['setup']}",
    )

    # 7D. Tight Compression Breakout detects coil expansion & boosts
    c_g = [26000] * 19 + [26002, 26003, 26001, 26004, 26003, 26028]
    o_g = [25998] * 19 + [26000, 26001, 26000, 26002, 26002, 26004]
    h_g = [26020] * 19 + [26006, 26006, 26005, 26007, 26006, 26030]
    l_g = [25980] * 19 + [25998, 25999, 25998, 26000, 25999, 26003]
    df_comp = pd.DataFrame({
        "timestamp": _ts(25), "open": o_g, "high": h_g, "low": l_g, "close": c_g,
        "volume": [1000.0] * 24 + [1900.0],
    })
    with patch.object(eng, "_ist_now", return_value=make_ist_dt(10, 45)):
        p_comp, m_comp = eng.apply_price_action_gate(
            df_comp, spot=26028.0, direction="CE", atr=30.0, base_prob=0.75, index_key="NIFTY"
        )
    tr.check(
        "Tight Compression Breakout detects coil expansion & boosts prob",
        m_comp["setup"] == "COMPRESSION_BREAKOUT" and p_comp > 0.80,
        f"prob={p_comp:.4f}, setup={m_comp['setup']}",
    )

    # 7E. Extended-move defensive SL (0.85x) & earlier trail (40%) in StrategyEngine.sniper()
    with patch.object(eng, "_get_expiry", return_value="08 DEC 26"):
        norm_sn = eng.StrategyEngine.sniper(
            {"signal_type": "SNIPER", "direction": "PE", "prob": -0.85, "atr": 25.0, "vol_surge": True, "pa_meta": {"extended": False}},
            {"spot": 25900.0, "vix": 15.0}, "NIFTY",
        )
        ext_sn = eng.StrategyEngine.sniper(
            {"signal_type": "SNIPER", "direction": "PE", "prob": -0.85, "atr": 25.0, "vol_surge": True, "pa_meta": {"extended": True, "setup": "VWAP_PULLBACK"}},
            {"spot": 25900.0, "vix": 15.0}, "NIFTY",
        )
    tr.check(
        "Extended PA trade tightens SL & pulls breakeven trail earlier",
        ext_sn["sl_pts"] < norm_sn["sl_pts"] and ext_sn["trail_pts"] < norm_sn["trail_pts"],
        f"norm=({norm_sn['sl_pts']},{norm_sn['trail_pts']}) -> ext=({ext_sn['sl_pts']},{ext_sn['trail_pts']})",
    )

    # 7F. Strong Breakout anchors to 15-min Opening Range (ORB_15M)
    o_e, h_e, l_e, c_e = [26000.0] * 25, [26018.0] * 25, [25985.0] * 25, [26005.0] * 25
    h_e[0], l_e[0] = 26020.0, 25980.0
    h_e[6] = 26060.0
    c_e[23] = 26015.0
    o_e[24], h_e[24], l_e[24], c_e[24] = 26016.0, 26032.0, 26015.0, 26030.0
    df_orb = pd.DataFrame({
        "timestamp": _ts(25), "open": o_e, "high": h_e, "low": l_e, "close": c_e,
        "volume": [1000.0] * 24 + [2200.0], "is_complete": [True] * 25,
    })
    with patch.object(eng, "_ist_now", return_value=make_ist_dt(11, 20)):
        bk_orb = eng.StrategyEngine.strong_breakout_retest(df_orb, spot=26030.0, index_key="NIFTY", pending={}, now_ts=1000.0)
    tr.check(
        "Strong Breakout detects 15-Min ORB level breakout (level_source=ORB_15M)",
        bk_orb["stage"] == "BREAKOUT_DETECTED" and bk_orb.get("level_source") == "ORB_15M" and bk_orb["level"] == 26020.0,
        f"stage={bk_orb['stage']}, source={bk_orb.get('level_source')}, level={bk_orb['level']}",
    )

    # 7G. Paper-Mirroring live_executed safety: rejected live entry closes paper-only without broker exit
    orig_entry = sys.modules["trading_live.engine_hooks"].submit_engine_entry
    orig_exit = sys.modules["trading_live.engine_hooks"].submit_engine_exit
    orig_sync = sys.modules["trading_live.engine_hooks"].sync_engine_stop
    broker_exits = []
    broker_syncs = []
    try:
        sys.modules["trading_live.engine_hooks"].submit_engine_entry = MagicMock(
            side_effect=RuntimeError("LIVE ENTRY REJECTED signal=REJ_PAPER_1: Pre-trade risk rejected")
        )
        sys.modules["trading_live.engine_hooks"].submit_engine_exit = MagicMock(
            side_effect=lambda s, r, p: (broker_exits.append(s.signal_id), True)[1]
        )
        sys.modules["trading_live.engine_hooks"].sync_engine_stop = MagicMock(
            side_effect=lambda s: (broker_syncs.append(s.signal_id), True)[1]
        )

        sl_fetcher = MagicMock()
        sl_fetcher.get_option_premium.return_value = 90.0
        mon_paper = eng.TargetMonitor(sl_fetcher, start_thread=False)
        sig_rej = eng.ActiveSignal(
            "REJ_PAPER_1", "NIFTY", "PE", 25950, "01 DEC 26", 150.0, 35.0, 90.0, 45.0, 65, "ZERO_HERO"
        )
        mon_paper.register(sig_rej, record_ledger=False, persist_state=False, submit_live_entry=True)
        mon_paper._check_one(sig_rej)
        tr.check(
            "Rejected live entry sets live_executed=False & closes paper SL without broker calls",
            sig_rej.live_executed is False and sig_rej.active is False and len(broker_exits) == 0 and len(broker_syncs) == 0,
            f"live_executed={sig_rej.live_executed}, active={sig_rej.active}, exits={broker_exits}",
        )

        # 7H. Accepted live entry sets live_executed=True & fires broker exit on SL
        sys.modules["trading_live.engine_hooks"].submit_engine_entry = MagicMock(return_value={"status": "FILLED"})
        sig_live = eng.ActiveSignal(
            "LIVE_OK_1", "NIFTY", "CE", 26000, "08 DEC 26", 150.0, 35.0, 90.0, 45.0, 65, "JACKPOT"
        )
        mon_paper.register(sig_live, record_ledger=False, persist_state=False, submit_live_entry=True)
        mon_paper._check_one(sig_live)
        tr.check(
            "Accepted live entry sets live_executed=True & fires broker exit on SL",
            sig_live.live_executed is True and sig_live.active is False and broker_exits == ["LIVE_OK_1"],
            f"live_executed={sig_live.live_executed}, exits={broker_exits}",
        )
    finally:
        sys.modules["trading_live.engine_hooks"].submit_engine_entry = orig_entry
        sys.modules["trading_live.engine_hooks"].submit_engine_exit = orig_exit
        sys.modules["trading_live.engine_hooks"].sync_engine_stop = orig_sync

    # 7I. Paper-mirroring env flag unlocks _paper_ledger_enabled() in live mode
    with patch.dict(os.environ, {
        "PAPER_LEDGER_ENABLED": "true",
        "PAPER_MIRROR_IN_LIVE": "true",
        "TRADING_MODE": "live",
        "TRADING_ENABLED": "true",
        "ALLOW_ORDER_SUBMISSION": "true",
    }):
        mirror_on = eng._paper_ledger_enabled()
    with patch.dict(os.environ, {
        "PAPER_LEDGER_ENABLED": "true",
        "PAPER_MIRROR_IN_LIVE": "false",
        "TRADING_MODE": "live",
        "TRADING_ENABLED": "true",
        "ALLOW_ORDER_SUBMISSION": "true",
    }):
        mirror_off = eng._paper_ledger_enabled()
    tr.check(
        "_paper_ledger_enabled() honors PAPER_MIRROR_IN_LIVE in live mode",
        mirror_on is True and mirror_off is False,
        f"mirror_on={mirror_on}, mirror_off={mirror_off}",
    )
# ==============================================================================
#  MAIN ENTRY
# ==============================================================================
def main():
    parser = argparse.ArgumentParser(description="Hardcore stress test for daily_signal_engine_v11.py")
    parser.add_argument("--engine-dir", default=".", help="Directory containing daily_signal_engine_v11.py")
    parser.add_argument("--strict", action="store_true", help="Exit non-zero if vulnerability audit warnings exist")
    args = parser.parse_args()

    print("=" * 78)
    print("  BLACK v11 — HARDCORE DEEP STRESS-TEST SUITE")
    print("=" * 78)
    eng, tmp_dir = load_engine_safely(args.engine_dir)
    tr = HardcoreTestRunner()

    try:
        run_suite_1_math_and_gates(eng, tr)
        run_suite_2_time_thresholds(eng, tr)
        run_suite_3_messy_regimes(eng, tr)
        run_suite_4_corrupted_data(eng, tr)
        run_suite_5_strategies_and_monitor(eng, tr)
        run_suite_6_40day_benchmark(eng, tr)
        run_suite_7_price_action_and_paper_mirroring(eng, tr)
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)

    print("\n" + "=" * 78)
    print(f"  FINAL VERDICT: {tr.passed} PASSED | {tr.failed} FAILED | {len(tr.audit_warnings)} AUDIT WARNINGS")
    print("=" * 78)
    if tr.audit_warnings:
        print("  REAL ENGINE VULNERABILITIES EXPOSED BY STRESS TEST:")
        for w in tr.audit_warnings:
            print(f"    [!] {w}")
    if tr.failures:
        print("  FAILURES:")
        for f in tr.failures:
            print(f"    - {f}")
        sys.exit(1)
    if args.strict and tr.audit_warnings:
        sys.exit(2)
    print("  ALL FUNCTIONAL & SAFETY CHECKS PASSED.")


if __name__ == "__main__":
    main()
