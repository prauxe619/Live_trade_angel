#!/usr/bin/env python3
"""
Read-only 10-day PostgreSQL Backtest (Real Option Ticks, 1 Lot)
Compares 3 configurations side-by-side:
  1. OLD_BASELINE  : 09:35 start, PA=OFF, 4 indices unconstrained (true pre-update engine)
  2. NEW_DEPLOYED  : 10:05 start, PA=ON (current soft gate + pm hard cap), 2-slot correlated cap
  3. NEW_STRICT_PA : 10:05 start, PA=ON + blocks counter-candle / wick-reject / inside-OR entries, 2-slot cap

Fixes vs old 2-day replay:
  - Enforces active-position guard (never opens a duplicate trade on an index while already in a trade)
  - Enforces exact 2-slot correlated cap on NEW variants ({NIFTY, SENSEX} + {BANKNIFTY, FINNIFTY})
  - Automatically loads last N trading days with both candles + option ticks in PostgreSQL
  - Uses minute-by-minute futures VWAP + VIX (when present) and real bid/ask option_ticks fills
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

os.environ.setdefault("SIGNAL_STATE_PG_ENABLED", "false")
os.environ.setdefault("PAPER_LEDGER_ENABLED", "false")
os.environ.setdefault("TRADING_MODE", "paper")
os.environ.setdefault("TRADING_ENABLED", "false")
os.environ.setdefault("ALLOW_ORDER_SUBMISSION", "false")
os.environ.setdefault("OLLAMA_ENABLED", "false")

import daily_signal_engine_v11 as eng
from trading_live.shared_store import _connect

IST = ZoneInfo("Asia/Kolkata")
UTC = ZoneInfo("UTC")

eng._log.setLevel(50)  # silence noisy engine logs during multi-day replay


def get_available_dates(days: int) -> list[date]:
    with _connect() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT c.d
            FROM (
                SELECT (ts AT TIME ZONE 'Asia/Kolkata')::date AS d, COUNT(*) AS cnt
                FROM market_ohlcv_candles
                WHERE is_complete = TRUE AND UPPER(quality_status) = 'VALID'
                GROUP BY 1
                HAVING COUNT(*) >= 300
            ) c
            INNER JOIN (
                SELECT (ts AT TIME ZONE 'Asia/Kolkata')::date AS d, COUNT(*) AS cnt
                FROM option_ticks
                GROUP BY 1
                HAVING COUNT(*) >= 5000
            ) o ON c.d = o.d
            ORDER BY c.d DESC
            LIMIT %s
            """,
            (days,),
        )
        rows = [r[0] for r in cur.fetchall()]
    rows.sort()
    return rows


def load_candles(symbol: str, session_date: date) -> pd.DataFrame:
    start_date = session_date - timedelta(days=5)
    with _connect() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT ts AS timestamp, open, high, low, close, volume, is_complete, quality_status
            FROM market_ohlcv_candles
            WHERE symbol = %s
              AND is_complete = TRUE
              AND UPPER(quality_status) = 'VALID'
              AND (ts AT TIME ZONE 'Asia/Kolkata')::date BETWEEN %s AND %s
            ORDER BY ts ASC
            """,
            (symbol, start_date, session_date),
        )
        rows = cur.fetchall()
        cols = [c.name for c in cur.description]

    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows, columns=cols)
    df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce", utc=True)
    for col in ("open", "high", "low", "close", "volume"):
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df["volume"] = df["volume"].fillna(0.0)
    df = df.dropna(subset=["timestamp", "open", "high", "low", "close"])
    df = df.drop_duplicates("timestamp", keep="last").sort_values("timestamp").reset_index(drop=True)
    return df


def load_vwap_history(symbol: str, session_date: date) -> pd.DataFrame:
    with _connect() as conn, conn.cursor() as cur:
        for query in (
            """
            SELECT observed_at AS ts, session_vwap, session_distance, session_direction,
                   futures_valid_bars, shadow_valid, NULL::float AS india_vix
            FROM public.vwap_shadow_collection_observations
            WHERE symbol = %s AND session_date = %s
            ORDER BY observed_at ASC
            """,
            """
            SELECT observed_at AS ts, session_vwap, session_distance, session_direction,
                   futures_valid_bars, shadow_valid, india_vix
            FROM vwap_shadow_observations
            WHERE symbol = %s AND session_date = %s
            ORDER BY observed_at ASC
            """,
        ):
            try:
                cur.execute(query, (symbol, session_date))
                rows = cur.fetchall()
                if rows:
                    cols = [c.name for c in cur.description]
                    vdf = pd.DataFrame(rows, columns=cols)
                    vdf["ts"] = pd.to_datetime(vdf["ts"], errors="coerce", utc=True)
                    return vdf.dropna(subset=["ts"]).sort_values("ts").reset_index(drop=True)
            except Exception:
                conn.rollback()
    return pd.DataFrame()


def load_vix_median(session_date: date) -> float:
    with _connect() as conn, conn.cursor() as cur:
        try:
            cur.execute(
                """
                SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY india_vix)
                FROM vwap_shadow_observations
                WHERE session_date = %s AND india_vix IS NOT NULL AND india_vix > 0
                """,
                (session_date,),
            )
            row = cur.fetchone()
            if row and row[0] and np.isfinite(float(row[0])):
                return float(row[0])
        except Exception:
            conn.rollback()
    return 15.0


def load_day_option_ticks(session_date: date) -> dict[tuple[str, int, str, date], pd.DataFrame]:
    """Load option ticks for a day grouped by (index_key, strike, opt_type, expiry) for fast simulation."""
    with _connect() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT index_key, strike, opt_type, expiry, ts, ltp, bid, ask, quote_valid
            FROM option_ticks
            WHERE (ts AT TIME ZONE 'Asia/Kolkata')::date = %s
              AND ltp > 0
            ORDER BY ts ASC
            """,
            (session_date,),
        )
        rows = cur.fetchall()
        cols = [c.name for c in cur.description]

    if not rows:
        return {}
    df = pd.DataFrame(rows, columns=cols)
    df["ts"] = pd.to_datetime(df["ts"], errors="coerce", utc=True)
    df["strike"] = pd.to_numeric(df["strike"], errors="coerce").astype("Int64")
    for col in ("ltp", "bid", "ask"):
        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0.0)
    df = df.dropna(subset=["ts", "strike"]).sort_values("ts")

    grouped: dict[tuple[str, int, str, date], pd.DataFrame] = {}
    for key, g in df.groupby(["index_key", "strike", "opt_type", "expiry"], sort=False):
        grouped[(str(key[0]), int(key[1]), str(key[2]).upper(), key[3])] = g.reset_index(drop=True)
    return grouped


def resolve_expiry_from_ticks(
    tick_map: dict,
    index_key: str,
    strike: int,
    direction: str,
    session_date: date,
    same_day_only: bool = False,
) -> date | None:
    exps = sorted(
        k[3]
        for k in tick_map.keys()
        if k[0] == index_key and k[1] == strike and k[2] == direction
    )
    if same_day_only:
        return session_date if session_date in exps else None
    future = [e for e in exps if e > session_date]
    return future[0] if future else None


def simulate_trade(
    tick_map: dict,
    index_key: str,
    strike: int,
    direction: str,
    expiry: date,
    entry_utc: pd.Timestamp,
    sl_pts: float,
    tp_pts: float,
    lot_size: int,
    session_date: date,
) -> dict:
    df = tick_map.get((index_key, strike, direction, expiry))
    if df is None or df.empty:
        return {"status": "NO_OPT_TICKS"}

    eod_utc = pd.Timestamp(datetime(session_date.year, session_date.month, session_date.day, 15, 12, tzinfo=IST)).tz_convert(UTC)
    sub = df[(df["ts"] >= entry_utc) & (df["ts"] <= eod_utc)]
    if sub.empty:
        return {"status": "NO_OPT_TICKS"}

    first = sub.iloc[0]
    if (first["ts"] - entry_utc).total_seconds() > 120:
        return {"status": "STALE_ENTRY_TICK"}

    entry_price = float(first["ask"]) if (bool(first["quote_valid"]) and first["ask"] > 0) else float(first["ltp"])
    if entry_price <= 0:
        return {"status": "BAD_ENTRY_PRICE"}

    sl_price = round(entry_price - sl_pts, 1)
    t1 = round(entry_price + tp_pts * 0.4, 1)
    t2 = round(entry_price + tp_pts * 0.7, 1)
    t3 = round(entry_price + tp_pts, 1)
    t2_5 = round(t2 + (t3 - t2) / 2.0, 1)
    step = float(eng.MOONBAG_PREMIUM_SL_STEP.get(index_key, 25.0))

    hit_t1 = hit_t2 = hit_t25 = moonbag = False
    peak = entry_price
    last_trig = entry_price

    exit_price = entry_price
    exit_ts = first["ts"]
    outcome = "EOD_1512"

    for row in sub.iloc[1:].itertuples(index=False):
        curr = float(row.bid) if (bool(row.quote_valid) and row.bid > 0) else float(row.ltp)
        if curr <= 0:
            continue
        exit_price = curr
        exit_ts = row.ts

        if not hit_t1 and curr >= t1:
            hit_t1 = True
            sl_price = max(sl_price, round(entry_price + 0.10 * (t1 - entry_price), 1))
        if not hit_t2 and curr >= t2:
            hit_t2 = True
            sl_price = max(sl_price, t1)
        if not hit_t25 and curr >= t2_5:
            hit_t25 = True
            sl_price = max(sl_price, t2)
        if not moonbag and curr >= t3:
            moonbag = True
            peak = max(peak, curr)
            last_trig = peak
            sl_price = max(sl_price, t2_5)
        elif moonbag:
            peak = max(peak, curr)
            if (peak - last_trig) >= step:
                sl_price = max(sl_price, round(peak - step, 1))
                last_trig = peak

        if curr <= sl_price:
            outcome = "TRAILED_PROFIT" if sl_price >= entry_price else "SL_HIT"
            break

    pts = round(exit_price - entry_price, 1)
    inr = round(pts * lot_size)
    return {
        "status": "OK",
        "entry": round(entry_price, 1),
        "exit": round(exit_price, 1),
        "pts": pts,
        "inr": inr,
        "outcome": outcome,
        "exit_utc": exit_ts,
        "exit_hm": exit_ts.tz_convert(IST).strftime("%H:%M"),
        "expiry": str(expiry),
    }


def make_scan_times(session_date: date, start_hm: str, step_min: int = 5) -> list[datetime]:
    out = []
    cur = datetime(session_date.year, session_date.month, session_date.day, 9, 35, tzinfo=IST)
    end = datetime(session_date.year, session_date.month, session_date.day, 14, 35, tzinfo=IST)
    while cur <= end:
        hm = cur.strftime("%H:%M")
        if (start_hm <= hm <= "11:05") or ("13:36" <= hm <= "14:35"):
            out.append(cur)
        cur += timedelta(minutes=step_min)
    return out


def run_variant_for_day(
    variant: str,
    session_date: date,
    candles_by_idx: dict[str, pd.DataFrame],
    vwap_by_idx: dict[str, pd.DataFrame],
    tick_map: dict,
    day_vix: float,
    step_min: int = 5,
    verbose: bool = False,
) -> dict:
    if variant == "OLD_BASELINE":
        start_hm = "09:35"
        pa_enabled = False
        strict_pa = False
        use_slot_cap = False
    elif variant == "NEW_DEPLOYED":
        start_hm = "10:05"
        pa_enabled = True
        strict_pa = False
        use_slot_cap = True
    elif variant == "NEW_STRICT_PA":
        start_hm = "10:05"
        pa_enabled = True
        strict_pa = True
        use_slot_cap = True
    else:
        raise ValueError(variant)

    scan_times = make_scan_times(session_date, start_hm=start_hm, step_min=step_min)

    # Track live-faithful state: open position exit timestamps + 45m cooldown
    active_until: dict[str, pd.Timestamp] = {}
    last_entry_utc: dict[str, pd.Timestamp] = {}
    trades: list[dict] = []

    os.environ["PRICE_ACTION_GATE_ENABLED"] = "true" if pa_enabled else "false"

    for scan_ist in scan_times:
        scan_utc = pd.Timestamp(scan_ist).tz_convert(UTC)
        hm = scan_ist.strftime("%H:%M")

        # Expire finished positions before evaluating this timestamp
        for k in list(active_until.keys()):
            if scan_utc >= active_until[k]:
                del active_until[k]

        for idx_key, cfg in eng.INDICES.items():
            # Live guard 1: never open a second trade on an index while one is still active
            if idx_key in active_until:
                continue

            # Live guard 2: 45-min cooldown after last entry on that index
            if idx_key in last_entry_utc and (scan_utc - last_entry_utc[idx_key]).total_seconds() < eng.SNIPER_COOLDOWN_MIN * 60:
                continue

            # Live guard 3: 2-slot correlated cap (1 equity + 1 banking)
            if use_slot_cap:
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

            # Attach latest futures session VWAP shadow <= scan_utc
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
            spot = float(sub["close"].iloc[-1])
            snap = {"spot": spot, "vix": vix_val, "pcr": 1.0, "net_gex": 0.0, "_age_s": 5.0}

            with patch.object(eng, "_ist_now", return_value=scan_ist):
                an = eng.TechnicalBrain.analyze(sub, snap)
                th = eng._effective_prob_threshold(idx_key, is_live=True)

            if an["signal_type"] != "SNIPER" or abs(an["prob"]) < th:
                continue

            # Strict PA mode: block entries on bad candle/location unless a verified PA setup or clean breakout fired
            pa_meta = an.get("pa_meta", {}) or {}
            tags = set(pa_meta.get("tags", []))
            if strict_pa:
                bad_location = bool(tags & {"pa_counter_candle", "pa_wick_reject", "pa_inside_or", "pa_trap_bear_sweep_against", "pa_trap_bull_sweep_against"})
                has_good_setup = (pa_meta.get("setup") is not None) or bool(tags & {"pa_breakout_high", "pa_breakout_low"})
                if bad_location and not has_good_setup:
                    continue

            with patch.object(eng, "_ist_now", return_value=scan_ist), \
                 patch.object(eng, "_get_expiry", return_value="SIM"):
                sniper = eng.StrategyEngine.sniper(an, snap, idx_key)

            if not sniper.get("active"):
                continue

            strike = int(sniper["strike"])
            direction = str(sniper["direction"])

            # Check 0DTE Zero-to-Hero vs Jackpot
            hero_exp = resolve_expiry_from_ticks(tick_map, idx_key, strike, direction, session_date, same_day_only=True)
            is_hero = bool(hero_exp) and abs(an["prob"]) >= 0.85 and ("12:30" <= hm <= "14:45")

            if is_hero:
                expiry = hero_exp
                # Determine entry to compute 0DTE 40% SL / 150% TP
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
                expiry = resolve_expiry_from_ticks(tick_map, idx_key, strike, direction, session_date, same_day_only=False)
                if expiry is None:
                    continue
                sl_pts = float(sniper["sl_pts"])
                tp_pts = float(sniper["tp_pts"])
                kind = "JACKPOT"

            sim = simulate_trade(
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
                "pa_mult": pa_meta.get("mult", 1.0),
                "tags": pa_meta.get("tags", []),
                **sim,
            }
            trades.append(trade)
            if verbose:
                print(
                    f"    [{variant:13s}] {hm}->{sim['exit_hm']} {idx_key:9s} {kind:7s} "
                    f"{strike} {direction} | ₹{sim['entry']:>6.1f}->₹{sim['exit']:>6.1f} | "
                    f"₹{sim['inr']:>+7,d} [{sim['outcome']}]"
                )

    pnl = sum(t["inr"] for t in trades)
    wins = sum(1 for t in trades if t["inr"] > 0)
    return {"trades": trades, "count": len(trades), "wins": wins, "pnl": pnl}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--days", type=int, default=10, help="Number of most recent trading days to backtest")
    parser.add_argument("--step", type=int, default=5, help="Scan interval in minutes (default: 5)")
    parser.add_argument("--verbose", action="store_true", help="Print every simulated trade")
    args = parser.parse_args()

    dates = get_available_dates(args.days)
    if not dates:
        print("No trading days found with both market_ohlcv_candles and option_ticks.")
        return

    variants = ("OLD_BASELINE", "NEW_DEPLOYED", "NEW_STRICT_PA")
    totals = {v: {"trades": [], "pnl": 0, "wins": 0, "count": 0} for v in variants}

    print(f"\n=== {len(dates)}-DAY REAL POSTGRESQL BACKTEST ({dates[0]} -> {dates[-1]}, 1 LOT, LIVE-FAITHFUL POSITIONS) ===")
    print("  OLD_BASELINE  = 09:35 start | PA=OFF | 4 indices | no overlap")
    print("  NEW_DEPLOYED  = 10:05 start | PA=ON (current soft gate + pm hard cap) | 2-slot cap | no overlap")
    print("  NEW_STRICT_PA = 10:05 start | PA=ON + blocks counter-candle/wick-reject/inside-OR | 2-slot cap\n")

    header = (
        f"{'DATE':<12} | {'OLD_BASELINE (n/W/₹)':>24} | "
        f"{'NEW_DEPLOYED (n/W/₹)':>24} | {'NEW_STRICT_PA (n/W/₹)':>24}"
    )
    print(header)
    print("-" * len(header))

    for d in dates:
        candles_by_idx = {idx: load_candles(idx, d) for idx in eng.INDICES}
        vwap_by_idx = {idx: load_vwap_history(idx, d) for idx in eng.INDICES}
        tick_map = load_day_option_ticks(d)
        day_vix = load_vix_median(d)

        day_res = {}
        for v in variants:
            r = run_variant_for_day(
                v, d, candles_by_idx, vwap_by_idx, tick_map, day_vix,
                step_min=args.step, verbose=args.verbose,
            )
            day_res[v] = r
            totals[v]["trades"].extend(r["trades"])
            totals[v]["pnl"] += r["pnl"]
            totals[v]["wins"] += r["wins"]
            totals[v]["count"] += r["count"]

        def fmt_cell(r: dict) -> str:
            return f"{r['count']:2d}t / {r['wins']:2d}W / ₹{r['pnl']:>+8,d}"

        print(
            f"{str(d):<12} | {fmt_cell(day_res['OLD_BASELINE']):>24} | "
            f"{fmt_cell(day_res['NEW_DEPLOYED']):>24} | {fmt_cell(day_res['NEW_STRICT_PA']):>24}"
        )

    print("=" * len(header))
    print("\n=== MULTI-DAY PERFORMANCE SUMMARY (REAL OPTION TICKS, 1 LOT) ===")
    print(f"{'VARIANT':<15} | {'TRADES':>6} | {'WIN RATE':>8} | {'NET P&L':>11} | {'PROFIT FACTOR':>13} | {'MAX DD':>10} | {'AVG/TRADE':>9}")
    print("-" * 88)

    for v in variants:
        tr = totals[v]["trades"]
        n = len(tr)
        wins = totals[v]["wins"]
        wr = (wins / n * 100.0) if n else 0.0
        net = totals[v]["pnl"]
        gross_win = sum(t["inr"] for t in tr if t["inr"] > 0)
        gross_loss = abs(sum(t["inr"] for t in tr if t["inr"] < 0))
        pf = (gross_win / gross_loss) if gross_loss > 0 else (99.9 if gross_win > 0 else 0.0)
        eq = 0
        peak_eq = 0
        max_dd = 0
        for t in tr:
            eq += t["inr"]
            peak_eq = max(peak_eq, eq)
            max_dd = min(max_dd, eq - peak_eq)
        avg = round(net / n) if n else 0
        print(
            f"{v:<15} | {n:>6d} | {wr:>7.1f}% | ₹{net:>+10,d} | {pf:>13.2f} | ₹{max_dd:>+9,d} | ₹{avg:>+8,d}"
        )


if __name__ == "__main__":
    main()
