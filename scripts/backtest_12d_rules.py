#!/usr/bin/env python3
"""
Read-only 12-Day PostgreSQL Ablation Backtest (Real Option Ticks, 1 Lot)
Tests 3 candidate rules individually and combined against CURRENT_LIVE:
  1. CURRENT_LIVE   : 10:05-14:35 | current PA gate | 2-slot cap | no daily stop
  2. +GAP_EXHAUST   : Adds gap-aware exhaustion using max(day_open, prev_close)
  3. +CUTOFF_1415   : Closes afternoon entry window at 14:15 IST (instead of 14:35)
  4. +DAY_STOP_4500 : Stops new entries once realized daily P&L <= -₹4,500 or 2 SL hits
  5. ALL_3_COMBINED : All 3 rules together

Zero lookahead bias: daily stop only counts trades whose exit_utc <= current scan_utc.
Reuses loaders and tick simulator from scripts/backtest_10d_pg.py.
"""
from __future__ import annotations

import argparse
import os
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import daily_signal_engine_v11 as eng
from scripts import backtest_10d_pg as bt

IST = ZoneInfo("Asia/Kolkata")
UTC = ZoneInfo("UTC")

eng._log.setLevel(50)

_ORIG_PA_GATE = eng.apply_price_action_gate


def make_gap_aware_pa_wrapper():
    def _wrapped(
        candles: pd.DataFrame,
        spot: float,
        direction: str,
        atr: float,
        base_prob: float,
        index_key: str = "",
        session_vwap=None,
        rolling_vwap=None,
        gex_positive: bool = False,
    ):
        adj_prob, meta = _ORIG_PA_GATE(
            candles=candles,
            spot=spot,
            direction=direction,
            atr=atr,
            base_prob=base_prob,
            index_key=index_key,
            session_vwap=session_vwap,
            rolling_vwap=rolling_vwap,
            gex_positive=gex_positive,
        )
        prev_close = candles.attrs.get("prev_close") if candles is not None else None
        if prev_close is None or prev_close <= 0 or not np.isfinite(prev_close):
            return adj_prob, meta

        signed_gap_pct = ((float(spot) - float(prev_close)) / float(prev_close)) * 100.0
        chasing_gap_pct = signed_gap_pct if direction == "CE" else -signed_gap_pct
        base_cap = 1.05 if index_key in {"BANKNIFTY", "FINNIFTY"} else 0.85

        tags = list(meta.get("tags", []))
        tag_set = set(tags)
        is_clean_bk = (
            bool(tag_set & {"pa_breakout_high", "pa_breakout_low"})
            and not bool(tag_set & {"pa_counter_candle", "pa_wick_reject"})
        )

        now_ist = eng._ist_now()
        now_h = now_ist.hour + now_ist.minute / 60.0
        mult = float(meta.get("mult", 1.0))
        extended = bool(meta.get("extended", False))

        if now_h >= 13.0 and chasing_gap_pct >= base_cap:
            extended = True
            if not is_clean_bk:
                mult = min(mult, 0.78)
                tags.append(f"pa_gap_pm_cap({chasing_gap_pct:.2f}%)")
        elif now_h < 13.0 and chasing_gap_pct >= (base_cap * 1.25):
            extended = True
            if not is_clean_bk:
                mult = min(mult, 0.79)
                tags.append(f"pa_gap_am_cap({chasing_gap_pct:.2f}%)")

        if mult != float(meta.get("mult", 1.0)) or extended != bool(meta.get("extended", False)):
            min_mult = float(os.getenv("PRICE_ACTION_MIN_MULT", "0.65"))
            max_mult = float(os.getenv("PRICE_ACTION_MAX_MULT", "1.15"))
            mult = float(np.clip(mult, min_mult, max_mult))
            adj_prob = float(np.clip(float(base_prob) * mult, -1.0, 1.0))
            meta = {**meta, "mult": round(mult, 4), "extended": extended, "tags": tags}

        return adj_prob, meta

    return _wrapped


def get_prev_close(df_all: pd.DataFrame, session_date: date) -> float | None:
    if df_all is None or df_all.empty:
        return None
    ts_ist = df_all["timestamp"].dt.tz_convert(IST)
    prior = df_all[ts_ist.dt.date < session_date]
    if prior.empty:
        return None
    val = float(prior["close"].iloc[-1])
    return val if np.isfinite(val) and val > 0 else None


def make_scan_times(session_date: date, end_hm: str, step_min: int = 5) -> list[datetime]:
    out = []
    cur = datetime(session_date.year, session_date.month, session_date.day, 10, 5, tzinfo=IST)
    end = datetime(session_date.year, session_date.month, session_date.day, 14, 35, tzinfo=IST)
    while cur <= end:
        hm = cur.strftime("%H:%M")
        if ("10:05" <= hm <= "11:05") or ("13:36" <= hm <= end_hm):
            out.append(cur)
        cur += timedelta(minutes=step_min)
    return out


def run_rule_variant_for_day(
    variant: str,
    session_date: date,
    candles_by_idx: dict[str, pd.DataFrame],
    prev_close_by_idx: dict[str, float | None],
    vwap_by_idx: dict[str, pd.DataFrame],
    tick_map: dict,
    day_vix: float,
    step_min: int = 5,
    verbose: bool = False,
) -> dict:
    gap_exhaust = variant in {"+GAP_EXHAUST", "ALL_3_COMBINED"}
    end_hm = "14:15" if variant in {"+CUTOFF_1415", "ALL_3_COMBINED"} else "14:35"
    day_stop = variant in {"+DAY_STOP_4500", "ALL_3_COMBINED"}

    scan_times = make_scan_times(session_date, end_hm=end_hm, step_min=step_min)
    active_until: dict[str, pd.Timestamp] = {}
    last_entry_utc: dict[str, pd.Timestamp] = {}
    trades: list[dict] = []

    os.environ["PRICE_ACTION_GATE_ENABLED"] = "true"
    pa_fn = make_gap_aware_pa_wrapper() if gap_exhaust else _ORIG_PA_GATE

    with patch.object(eng, "apply_price_action_gate", side_effect=pa_fn):
        for scan_ist in scan_times:
            scan_utc = pd.Timestamp(scan_ist).tz_convert(UTC)
            hm = scan_ist.strftime("%H:%M")

            for k in list(active_until.keys()):
                if scan_utc >= active_until[k]:
                    del active_until[k]

            # Zero-lookahead daily circuit breaker: inspect only already-closed trades
            if day_stop:
                closed_so_far = [t for t in trades if t["exit_utc"] <= scan_utc]
                realized_pnl = sum(t["inr"] for t in closed_so_far)
                sl_hits_so_far = sum(1 for t in closed_so_far if t["outcome"] == "SL_HIT")
                if realized_pnl <= -4500 or sl_hits_so_far >= 2:
                    continue

            for idx_key, cfg in eng.INDICES.items():
                if idx_key in active_until:
                    continue
                if (
                    idx_key in last_entry_utc
                    and (scan_utc - last_entry_utc[idx_key]).total_seconds() < eng.SNIPER_COOLDOWN_MIN * 60
                ):
                    continue
                if len(active_until) >= 2:
                    continue
                peer = {"NIFTY", "SENSEX"} if idx_key in {"NIFTY", "SENSEX"} else {"BANKNIFTY", "FINNIFTY"}
                if set(active_until.keys()) & peer:
                    continue

                df_all = candles_by_idx.get(idx_key)
                if df_all is None or df_all.empty:
                    continue

                sub = df_all[df_all["timestamp"] <= scan_utc].tail(400).copy()
                if len(sub) < 25:
                    continue

                vdf = vwap_by_idx.get(idx_key)
                vix_val = day_vix
                shadow = {"valid": False, "reason": "no_vwap_row"}
                if vdf is not None and not vdf.empty:
                    vsub = vdf[vdf["ts"] <= scan_utc]
                    if not vsub.empty:
                        vr = vsub.iloc[-1]
                        if pd.notna(vr.get("india_vix")) and float(vr["india_vix"]) > 0:
                            vix_val = float(vr["india_vix"])
                        if bool(vr.get("shadow_valid")) and pd.notna(vr.get("session_vwap")):
                            shadow = {
                                "valid": True,
                                "reason": "valid",
                                "vwap": float(vr["session_vwap"]),
                                "distance": float(vr["session_distance"]) if pd.notna(vr.get("session_distance")) else 0.0,
                                "direction": str(vr.get("session_direction") or ""),
                                "valid_bar_count": int(vr["futures_valid_bars"]) if pd.notna(vr.get("futures_valid_bars")) else 20,
                            }

                sub.attrs["session_vwap_shadow"] = shadow
                sub.attrs["index_key"] = idx_key
                sub.attrs["prev_close"] = prev_close_by_idx.get(idx_key)
                spot = float(sub["close"].iloc[-1])
                snap = {"spot": spot, "vix": vix_val, "pcr": 1.0, "net_gex": 0.0, "_age_s": 5.0}

                with patch.object(eng, "_ist_now", return_value=scan_ist):
                    an = eng.TechnicalBrain.analyze(sub, snap)
                    th = eng._effective_prob_threshold(idx_key, is_live=True)

                if an["signal_type"] != "SNIPER" or abs(an["prob"]) < th:
                    continue

                with patch.object(eng, "_ist_now", return_value=scan_ist), \
                     patch.object(eng, "_get_expiry", return_value="SIM"):
                    sniper = eng.StrategyEngine.sniper(an, snap, idx_key)

                if not sniper.get("active"):
                    continue

                strike = int(sniper["strike"])
                direction = str(sniper["direction"])

                hero_exp = bt.resolve_expiry_from_ticks(tick_map, idx_key, strike, direction, session_date, same_day_only=True)
                is_hero = bool(hero_exp) and abs(an["prob"]) >= 0.85 and ("12:30" <= hm <= "14:45")

                if is_hero:
                    expiry = hero_exp
                    df_opt = tick_map.get((idx_key, strike, direction, expiry))
                    if df_opt is None or df_opt.empty:
                        continue
                    sub_opt = df_opt[df_opt["ts"] >= scan_utc]
                    if sub_opt.empty:
                        continue
                    r0 = sub_opt.iloc[0]
                    ep = float(r0["ask"]) if (bool(r0["quote_valid"]) and r0["ask"] > 0) else float(r0["ltp"])
                    if ep <= 0:
                        continue
                    sl_pts = max(round(ep * 0.4, 1), 1.0)
                    tp_pts = round(ep * 1.5, 1)
                    kind = "0DTE"
                else:
                    expiry = bt.resolve_expiry_from_ticks(tick_map, idx_key, strike, direction, session_date, same_day_only=False)
                    if expiry is None:
                        continue
                    sl_pts = float(sniper["sl_pts"])
                    tp_pts = float(sniper["tp_pts"])
                    kind = "JACKPOT"

                sim = bt.simulate_trade(
                    tick_map=tick_map,
                    index_key=idx_key,
                    strike=strike,
                    direction=direction,
                    expiry=expiry,
                    entry_utc=scan_utc,
                    sl_pts=sl_pts,
                    tp_pts=tp_pts,
                    lot_size=cfg["lot"],
                    session_date=session_date,
                )
                if sim["status"] != "OK":
                    continue

                active_until[idx_key] = sim["exit_utc"]
                last_entry_utc[idx_key] = scan_utc
                trade = {
                    "date": str(session_date),
                    "hm": hm,
                    "index": idx_key,
                    "kind": kind,
                    "strike": strike,
                    "direction": direction,
                    "prob": an["prob"],
                    "tags": an.get("pa_meta", {}).get("tags", []),
                    **sim,
                }
                trades.append(trade)
                if verbose:
                    print(
                        f"    [{variant:14s}] {hm}->{sim['exit_hm']} {idx_key:9s} {kind:7s} "
                        f"{strike} {direction} | ₹{sim['entry']:>6.1f}->₹{sim['exit']:>6.1f} | "
                        f"₹{sim['inr']:>+7,d} [{sim['outcome']}]"
                    )

    pnl = sum(t["inr"] for t in trades)
    wins = sum(1 for t in trades if t["inr"] > 0)
    return {"trades": trades, "count": len(trades), "wins": wins, "pnl": pnl}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--days", type=int, default=12)
    parser.add_argument("--step", type=int, default=5)
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()

    dates = bt.get_available_dates(args.days)
    if not dates:
        print("No trading days found.")
        return

    variants = ("CURRENT_LIVE", "+GAP_EXHAUST", "+CUTOFF_1415", "+DAY_STOP_4500", "ALL_3_COMBINED")
    totals = {v: {"trades": [], "pnl": 0, "wins": 0, "count": 0} for v in variants}

    print(f"\n=== {len(dates)}-DAY RULE ABLATION BACKTEST ({dates[0]} -> {dates[-1]}, REAL OPTION TICKS, 1 LOT) ===")
    header = (
        f"{'DATE':<10} | {'CURRENT_LIVE':>16} | {'+GAP_EXHAUST':>16} | "
        f"{'+CUTOFF_1415':>16} | {'+DAY_STOP_4500':>16} | {'ALL_3_COMBINED':>16}"
    )
    print(header)
    print("-" * len(header))

    for d in dates:
        candles_by_idx = {idx: bt.load_candles(idx, d) for idx in eng.INDICES}
        prev_close_by_idx = {idx: get_prev_close(candles_by_idx[idx], d) for idx in eng.INDICES}
        vwap_by_idx = {idx: bt.load_vwap_history(idx, d) for idx in eng.INDICES}
        tick_map = bt.load_day_option_ticks(d)
        day_vix = bt.load_vix_median(d)

        cells = []
        for v in variants:
            r = run_rule_variant_for_day(
                v, d, candles_by_idx, prev_close_by_idx, vwap_by_idx, tick_map, day_vix,
                step_min=args.step, verbose=args.verbose,
            )
            totals[v]["trades"].extend(r["trades"])
            totals[v]["pnl"] += r["pnl"]
            totals[v]["wins"] += r["wins"]
            totals[v]["count"] += r["count"]
            cells.append(f"{r['count']:2d}t ₹{r['pnl']:>+8,d}")

        print(f"{str(d):<10} | " + " | ".join(f"{c:>16}" for c in cells))

    print("=" * len(header))
    print("\n=== SUMMARY (REAL OPTION TICKS, 1 LOT | EST. NET AFTER ₹80/TRADE CHARGES) ===")
    print(
        f"{'VARIANT':<16} | {'TRADES':>6} | {'WIN%':>6} | {'GROSS P&L':>10} | "
        f"{'NET(~₹80)':>10} | {'PF':>5} | {'MAX DD':>10} | {'AVG/TRD':>8}"
    )
    print("-" * 92)

    for v in variants:
        tr = totals[v]["trades"]
        n = len(tr)
        wins = totals[v]["wins"]
        wr = (wins / n * 100.0) if n else 0.0
        gross = totals[v]["pnl"]
        net_after_fee = gross - (n * 80)
        gw = sum(t["inr"] for t in tr if t["inr"] > 0)
        gl = abs(sum(t["inr"] for t in tr if t["inr"] < 0))
        pf = (gw / gl) if gl > 0 else (99.9 if gw > 0 else 0.0)
        eq = peak = max_dd = 0
        for t in tr:
            eq += t["inr"]
            peak = max(peak, eq)
            max_dd = min(max_dd, eq - peak)
        avg = round(gross / n) if n else 0
        print(
            f"{v:<16} | {n:>6d} | {wr:>5.1f}% | ₹{gross:>+9,d} | "
            f"₹{net_after_fee:>+9,d} | {pf:>5.2f} | ₹{max_dd:>+9,d} | ₹{avg:>+7,d}"
        )


if __name__ == "__main__":
    main()
