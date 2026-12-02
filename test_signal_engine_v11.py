"""
Comprehensive Offline Regression & Structural Test Suite for daily_signal_engine_v11.py
=======================================================================================
Verifies the entire signal engine structure without touching live PostgreSQL, Angel One,
or Telegram:
  1. TechnicalBrain & Indicator Baseline (ensures 5m/MACD-slope/ADX regressions stay out)
  2. Dual-Anchor VWAP Gate (spot vs futures session VWAP agreement/divergence)
  3. Price Action 5-Pillar + 4-Setup Gate (candle quality, ORB, sweep, compression, PM cap)
  4. StrategyEngine (Sniper, Reversal SL/trail tightening, Extended-move tightening, Breakout Retest)
  5. ActiveSignal & TargetMonitor (Target 1 -> T2 -> T2.5 -> Moonbag ATR/step ratchet -> Atomic SL close)
  6. Portfolio Correlated Risk Guard (max 2 concurrent slots: 1 {NIFTY,SENSEX} + 1 {BANKNIFTY,FINNIFTY})
  7. Time Window & Cutoff Enforcement (10:05-11:05, 13:36-14:35, 15:00 cutoff, stale snapshot guard)
  8. State Serialization & Crash-Recovery Payload Round-Trip

Run:
    python test_signal_engine_v11.py
"""

from __future__ import annotations
import math
import os
import sys
import time
import unittest
from datetime import datetime, timedelta
from unittest.mock import patch
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

# Force offline/paper safety flags before importing the engine
os.environ["SIGNAL_STATE_PG_ENABLED"] = "false"
os.environ["PAPER_LEDGER_ENABLED"] = "false"
os.environ["TRADING_MODE"] = "paper"
os.environ["TRADING_ENABLED"] = "false"
os.environ["ALLOW_ORDER_SUBMISSION"] = "false"
os.environ["OLLAMA_ENABLED"] = "false"

import daily_signal_engine_v11 as eng

IST = ZoneInfo("Asia/Kolkata")


def _make_trend_candles(
    n: int = 60,
    start: float = 24000.0,
    step: float = 8.0,
    vol: float = 1500.0,
    session_dt: datetime | None = None,
) -> pd.DataFrame:
    """Build deterministic trending OHLCV candles with valid timestamps."""
    base_dt = session_dt or datetime(2026, 12, 3, 9, 15, tzinfo=IST)
    rows = []
    px = start
    for i in range(n):
        ts = base_dt + timedelta(minutes=i)
        o = px
        c = px + step
        hi = max(o, c) + abs(step) * 0.25 + 1.0
        lo = min(o, c) - abs(step) * 0.15 - 0.5
        rows.append(
            {
                "timestamp": pd.Timestamp(ts).tz_convert("UTC"),
                "open": round(o, 2),
                "high": round(hi, 2),
                "low": round(lo, 2),
                "close": round(c, 2),
                "volume": vol if i < n - 1 else vol * 1.8,  # volume surge on latest bar
                "futures_volume": vol if i < n - 1 else vol * 1.8,
                "is_complete": True,
            }
        )
        px = c
    df = pd.DataFrame(rows)
    df.attrs["index_key"] = "NIFTY"
    return df


class DummyFetcher:
    """In-memory quote provider for TargetMonitor & Strategy tests."""

    def __init__(self, quote_price: float = 150.0, bid_price: float = 149.5):
        self.quote_price = quote_price
        self.bid_price = bid_price
        self.vix = 14.5

    def fetch_vix(self) -> float:
        return self.vix

    def get_option_premium(
        self, index_key: str, strike: int, direction: str, target_expiry: str = "", *, side: str = "ask"
    ) -> float:
        if side == "bid":
            return float(self.bid_price)
        return float(self.quote_price)

    def get_option_quote(self, index_key: str, strike: int, direction: str, target_expiry: str) -> dict:
        return {
            "found": True,
            "entry_eligible": True,
            "reason": "ok",
            "ltp": float(self.quote_price),
            "bid": float(self.bid_price),
            "ask": float(self.quote_price),
            "quote_valid": True,
            "snapshot_age_s": 2.0,
        }


class TestSignalEngineStructure(unittest.TestCase):

    def test_01_baseline_architecture_clean(self):
        """Ensure reverted 5m resampler / ADX / MACD-slope regressions are absent."""
        self.assertFalse(
            hasattr(eng, "_ensure_5m_candles"),
            "_ensure_5m_candles must NOT exist in CURRENT_LIVE baseline",
        )
        df = _make_trend_candles(60, start=24000.0, step=10.0)
        snap = {"spot": float(df["close"].iloc[-1]), "vix": 14.0, "pcr": 1.35, "net_gex": -120.0, "_age_s": 5.0}
        res = eng.TechnicalBrain.analyze(df, snap)
        self.assertNotIn("adx", res["breakdown"])
        self.assertNotIn("eff_ratio", res["breakdown"])
        self.assertEqual(res["direction"], "CE")
        self.assertGreaterEqual(res["prob"], 0.75)
        self.assertEqual(res["signal_type"], "SNIPER")

    def test_02_missing_vix_and_warmup_fail_closed(self):
        """Missing/zero VIX or <20 candles must safely return HOLD / WARMUP."""
        df = _make_trend_candles(60)
        res_no_vix = eng.TechnicalBrain.analyze(df, {"spot": 24400.0, "vix": 0.0, "_age_s": 5.0})
        self.assertEqual(res_no_vix["signal_type"], "HOLD")
        self.assertEqual(res_no_vix["prob"], 0.0)

        short_df = _make_trend_candles(12)
        res_warmup = eng.TechnicalBrain.analyze(short_df, {"spot": 24100.0, "vix": 14.0, "_age_s": 5.0})
        self.assertEqual(res_warmup["signal_type"], "WARMUP")

    def test_03_dual_vwap_gate_logic(self):
        """Verify boost on dual VWAP alignment and penalty on divergence."""
        # Bullish CE with both rolling & session VWAP bullish -> 1.15x boost
        prob_boost, ok, reason = eng.apply_dual_vwap_gate(
            signal_type="CE",
            spot_price=24200.0,
            rolling_vwap=24100.0,
            session_vwap=24120.0,
            session_distance=80.0,
            base_prob=0.70,
            futures_valid_bars=25,
        )
        self.assertTrue(ok)
        self.assertAlmostEqual(prob_boost, 0.805, places=3)
        self.assertIn("agreement_boost", reason)

        # Bullish CE while session VWAP is bearish -> 0.70x divergence penalty
        prob_pen, _, reason_pen = eng.apply_dual_vwap_gate(
            signal_type="CE",
            spot_price=24200.0,
            rolling_vwap=24100.0,
            session_vwap=24250.0,
            session_distance=-50.0,
            base_prob=0.70,
            futures_valid_bars=25,
        )
        self.assertAlmostEqual(prob_pen, 0.49, places=3)
        self.assertIn("divergence_penalty", reason_pen)

    def test_04_price_action_gate_setups_and_pm_cap(self):
        """Verify PA gate rewards clean breakouts and caps exhausted afternoon moves."""
        morning_dt = datetime(2026, 12, 3, 10, 15, tzinfo=IST)
        df_morning = _make_trend_candles(40, start=24000.0, step=6.0, session_dt=morning_dt)
        spot_m = float(df_morning["close"].iloc[-1])

        with patch.object(eng, "_ist_now", return_value=morning_dt + timedelta(minutes=40)):
            adj_m, meta_m = eng.apply_price_action_gate(
                candles=df_morning,
                spot=spot_m,
                direction="CE",
                atr=25.0,
                base_prob=0.72,
                index_key="NIFTY",
            )
        self.assertTrue(meta_m["enabled"])
        self.assertGreater(adj_m, 0.72)
        self.assertIn("pa_candle_ok", meta_m["tags"])

        # Afternoon exhausted move with stalling candle -> hard cap <= 0.78x
        pm_dt = datetime(2026, 12, 3, 13, 45, tzinfo=IST)
        df_pm = _make_trend_candles(40, start=24000.0, step=10.0, session_dt=datetime(2026, 12, 3, 9, 15, tzinfo=IST))
        # Make final candle a weak stalling bar inside prior high
        df_pm.loc[df_pm.index[-1], "open"] = df_pm["close"].iloc[-2]
        df_pm.loc[df_pm.index[-1], "close"] = df_pm["close"].iloc[-2] - 1.0
        df_pm.loc[df_pm.index[-1], "high"] = df_pm["close"].iloc[-2] + 2.0
        df_pm.loc[df_pm.index[-1], "low"] = df_pm["close"].iloc[-2] - 3.0
        spot_pm = float(df_pm["close"].iloc[-1])

        with patch.object(eng, "_ist_now", return_value=pm_dt):
            adj_pm, meta_pm = eng.apply_price_action_gate(
                candles=df_pm,
                spot=spot_pm,
                direction="CE",
                atr=25.0,
                base_prob=0.85,
                index_key="NIFTY",
            )
        self.assertTrue(meta_pm["extended"])
        self.assertLessEqual(meta_pm["mult"], 0.78)
        self.assertIn("pa_pm_hard_cap", meta_pm["tags"])

    def test_05_strategy_sniper_reversal_and_extended_tightening(self):
        """Verify 1-step ITM strike selection and SL/trail adjustments for reversal & extended moves."""
        analysis = {
            "signal_type": "SNIPER",
            "direction": "CE",
            "prob": 0.82,
            "atr": 20.0,
            "vol_surge": True,
            "pa_meta": {"extended": False, "setup": "ORB_RETEST"},
        }
        snap = {"spot": 24112.0, "vix": 15.0}

        with patch.object(eng, "_get_expiry", return_value="10 DEC 26"):
            normal = eng.StrategyEngine.sniper(analysis, snap, "NIFTY", is_reversal=False)
            rev = eng.StrategyEngine.sniper(analysis, snap, "NIFTY", is_reversal=True)

            analysis_ext = dict(analysis, pa_meta={"extended": True, "setup": None})
            ext = eng.StrategyEngine.sniper(analysis_ext, snap, "NIFTY", is_reversal=False)

        self.assertTrue(normal["active"])
        # Spot 24112 -> ATM 24100 -> 1-step ITM CE = 24050
        self.assertEqual(normal["strike"], 24050)
        self.assertLess(rev["sl_pts"], normal["sl_pts"])
        self.assertGreater(rev["trail_pts"], normal["trail_pts"])
        self.assertLess(ext["sl_pts"], normal["sl_pts"])
        self.assertLess(ext["trail_pts"], normal["trail_pts"])

    def test_06_strong_breakout_retest_two_stage_lifecycle(self):
        """Verify strong_breakout_retest detects breakout first, then confirms on shallow retest."""
        df = _make_trend_candles(25, start=24000.0, step=1.0, vol=1000.0)
        # Flatten prior 20 bars into a tight range [24000..24025]
        for i in range(len(df) - 1):
            df.loc[i, "open"] = 24010.0
            df.loc[i, "high"] = 24025.0
            df.loc[i, "low"] = 24000.0
            df.loc[i, "close"] = 24015.0
            df.loc[i, "volume"] = 1000.0

        # Bar -1: Strong bullish breakout above 24025 on 2.5x volume
        df.loc[len(df) - 1, "open"] = 24022.0
        df.loc[len(df) - 1, "close"] = 24036.0
        df.loc[len(df) - 1, "high"] = 24038.0
        df.loc[len(df) - 1, "low"] = 24021.0
        df.loc[len(df) - 1, "volume"] = 2500.0

        pending = {}
        t0 = 1_700_000_000.0
        st1 = eng.StrategyEngine.strong_breakout_retest(df, 24036.0, "NIFTY", pending, t0)
        self.assertTrue(st1["active"])
        self.assertEqual(st1["stage"], "BREAKOUT_DETECTED")
        self.assertEqual(st1["direction"], "UP")
        self.assertEqual(st1["level"], 24025.0)

        # Append a retest candle that dips into 24025 tolerance and closes strong above it
        retest_row = pd.DataFrame(
            [
                {
                    "timestamp": df["timestamp"].iloc[-1] + pd.Timedelta(minutes=1),
                    "open": 24026.0,
                    "high": 24039.0,
                    "low": 24024.5,
                    "close": 24037.0,
                    "volume": 1800.0,
                    "futures_volume": 1800.0,
                    "is_complete": True,
                }
            ]
        )
        df2 = pd.concat([df, retest_row], ignore_index=True)
        st2 = eng.StrategyEngine.strong_breakout_retest(df2, 24037.0, "NIFTY", pending, t0 + 120.0)
        self.assertTrue(st2["active"])
        self.assertEqual(st2["stage"], "RETEST_CONFIRMED")
        self.assertEqual(pending, {})

    def test_07_target_ladder_moonbag_and_atomic_sl_exit(self):
        """Verify Target 1 -> T2 -> T2.5 -> Final Target Moonbag -> SL ratchet -> Atomic Exit."""
        fetcher = DummyFetcher(quote_price=100.0, bid_price=100.0)
        monitor = eng.TargetMonitor(fetcher, start_thread=False)

        sig = eng.ActiveSignal(
            signal_id="TEST_NIFTY_24000CE_1",
            index_key="NIFTY",
            direction="CE",
            strike=24000,
            expiry="10 DEC 26",
            entry_premium=100.0,
            sl_pts=35.0,
            tp_pts=100.0,
            trail_pts=50.0,
            lot_size=65,
            signal_type="JACKPOT",
        )
        monitor.register(sig, record_ledger=False, persist_state=False, submit_live_entry=False)

        with patch.object(eng, "_to_vip"), patch.object(eng, "_update_signal_exit") as mock_exit:
            # Hit Target 1 (140.0) -> SL trails above entry
            fetcher.bid_price = 141.0
            monitor._check_one(sig)
            self.assertTrue(sig.targets[0]["hit"])
            self.assertTrue(sig.trailed)
            self.assertGreater(sig.sl_price, 100.0)

            # Hit Target 2 (170.0) -> SL moves to T1 (140.0)
            fetcher.bid_price = 171.0
            monitor._check_one(sig)
            self.assertTrue(sig.targets[1]["hit"])
            self.assertEqual(sig.sl_price, 140.0)

            # Hit Target 2.5 (185.0) -> SL moves to T2 (170.0)
            fetcher.bid_price = 186.0
            monitor._check_one(sig)
            self.assertTrue(sig.targets[2]["hit"])
            self.assertEqual(sig.sl_price, 170.0)

            # Hit Final Target (200.0) -> Enters Moonbag mode, stays ACTIVE, SL locks at T2.5 (185.0)
            fetcher.bid_price = 202.0
            monitor._check_one(sig)
            self.assertTrue(sig.targets[3]["hit"])
            self.assertTrue(sig.moonbag)
            self.assertTrue(sig.active)
            self.assertEqual(sig.sl_price, 185.0)

            # Price rallies to 235.0 (+33 pts above peak 202) -> Premium step ratchet raises SL to 210.0
            with patch.object(monitor, "_load_moonbag_atr_swing", return_value=(None, None, None)):
                fetcher.bid_price = 235.0
                monitor._check_one(sig)
            self.assertEqual(sig.sl_price, 210.0)

            # Price drops to 209.0 -> Atomic trailed SL exit fires ONCE
            fetcher.bid_price = 209.0
            monitor._check_one(sig)
            self.assertFalse(sig.active)
            self.assertEqual(mock_exit.call_count, 1)
            self.assertEqual(mock_exit.call_args[0][4], "TRAILED_SL_PROFIT")

            # Subsequent tick must NOT double-fire exit
            monitor._check_one(sig)
            self.assertEqual(mock_exit.call_count, 1)

    def test_08_correlated_slot_cap_and_time_windows(self):
        """Verify max 2 concurrent slots across peer groups and valid entry windows."""
        fetcher = DummyFetcher()
        monitor = eng.TargetMonitor(fetcher, start_thread=False)

        s_nifty = eng.ActiveSignal("S1", "NIFTY", "CE", 24000, "10 DEC 26", 100.0, 35.0, 90.0, 45.0, 65, "JACKPOT")
        monitor.register(s_nifty, record_ledger=False, persist_state=False, submit_live_entry=False)

        # Peer SENSEX must be blocked while NIFTY is open; BANKNIFTY is allowed
        self.assertFalse(monitor.can_open_correlated_slot("SENSEX"))
        self.assertTrue(monitor.can_open_correlated_slot("BANKNIFTY"))

        s_bnf = eng.ActiveSignal("S2", "BANKNIFTY", "PE", 52000, "10 DEC 26", 200.0, 75.0, 180.0, 90.0, 30, "JACKPOT")
        monitor.register(s_bnf, record_ledger=False, persist_state=False, submit_live_entry=False)

        # Now at 2 active slots -> FINNIFTY must also be blocked
        self.assertFalse(monitor.can_open_correlated_slot("FINNIFTY"))

        # Time windows & freshness guards
        self.assertFalse(eng._is_valid_entry_window("09:36"))
        self.assertTrue(eng._is_valid_entry_window("10:06"))
        self.assertFalse(eng._is_valid_entry_window("12:15"))
        self.assertTrue(eng._is_valid_entry_window("14:01"))
        self.assertFalse(eng._is_valid_entry_window("15:01"))

        self.assertTrue(eng._snapshot_is_fresh({"_age_s": 30}, 120))
        self.assertFalse(eng._snapshot_is_fresh({"_age_s": 150}, 120))
        self.assertFalse(eng._snapshot_is_fresh({}, 120))

    def test_09_pg_payload_state_restoration(self):
        """Verify ActiveSignal state (including Moonbag & hit targets) restores accurately."""
        dummy_engine = eng.DailySignalEngine.__new__(eng.DailySignalEngine)
        payload = {
            "signal_id": "NIFTY_24050CE_1796200000",
            "index_key": "NIFTY",
            "direction": "CE",
            "strike": 24050,
            "expiry": "10 DEC 26",
            "entry_premium": 120.0,
            "sl_price": 195.0,
            "tp_price": 220.0,
            "trail_trigger": 170.0,
            "tp_pts": 100.0,
            "lot_size": 65,
            "signal_type": "JACKPOT",
            "is_free_signal": False,
            "trailed": True,
            "active": True,
            "live_executed": True,
            "created_at": time.time() - 600,
            "moonbag": True,
            "peak": 235.0,
            "targets": [
                {"name": "Target 1", "price": 160.0, "hit": True},
                {"name": "Target 2", "price": 190.0, "hit": True},
                {"name": "Target 2.5 Lock", "price": 205.0, "hit": True},
                {"name": "Final Target", "price": 220.0, "hit": True},
            ],
        }
        restored = dummy_engine._restore_signal_from_pg_payload(payload)
        self.assertEqual(restored.signal_id, payload["signal_id"])
        self.assertEqual(restored.sl_price, 195.0)
        self.assertTrue(restored.moonbag)
        self.assertEqual(restored.peak, 235.0)
        self.assertTrue(all(t["hit"] for t in restored.targets))


if __name__ == "__main__":
    unittest.main(verbosity=2)
