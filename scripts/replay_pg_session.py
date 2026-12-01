#!/usr/bin/env python3
"""
Read-only PostgreSQL historical replay for daily_signal_engine_v11.py.
Compares OLD (Price Action Gate OFF) vs NEW (Price Action Gate ON) on real
collected candles, session VWAP, and option_ticks. Never writes to DB or broker.

Usage:
  python scripts/replay_pg_session.py --date 2026-12-01
  python scripts/replay_pg_session.py --date 2026-12-01 --every-5m
  python scripts/replay_pg_session.py --date 2026-11-30 --index NIFTY
"""
import argparse
import logging
import math
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

# Hard safety lock: disable all writes, paper ledger writes, broker & Telegram
os.environ["SIGNAL_STATE_PG_ENABLED"] = "false"
os.environ["PAPER_LEDGER_ENABLED"] = "false"
os.environ["PAPER_MIRROR_IN_LIVE"] = "false"
os.environ["TRADING_MODE"] = "paper"
os.environ["TRADING_ENABLED"] = "false"
os.environ["ALLOW_ORDER_SUBMISSION"] = "false"
os.environ["OLLAMA_ENABLED"] = "false"
os.environ["SIGNAL_BOT_TOKEN"] = ""
os.environ["LIVE_BOT_CHANNEL_ID"] = ""

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import daily_signal_engine_v11 as eng
from trading_live.shared_store import _connect

IST = ZoneInfo("Asia/Kolkata")
eng._log.setLevel(logging.CRITICAL)
eng._to_vip = lambda *a, **k: None
eng._to_free = lambda *a, **k: None
eng._persist_vwap_shadow_observation = lambda *a, **k: None

SCHEDULED_SCANS = ["09:36", "10:06", "10:46", "13:36", "14:01", "14:31"]


def load_candles(symbol: str, target_date) -> pd.DataFrame:
    start_ist = datetime(target_date.year, target_date.month, target_date.day, 0, 0, tzinfo=IST) - timedelta(days=5)
    end_ist = datetime(target_date.year, target_date.month, target_date.day, 15, 35, tzinfo=IST)
    with _connect() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT ts, open, high, low, close, volume, is_complete, quality_status
            FROM market_ohlcv_candles
            WHERE symbol = %s
              AND is_complete = TRUE
              AND UPPER(quality_status) = 'VALID'
              AND ts BETWEEN %s AND %s
            ORDER BY ts ASC
            """,
            (symbol, start_ist, end_ist),
        )
        rows = cur.fetchall()
        cols = [d.name for d in cur.description]

    if not rows:
        return pd.DataFrame()

    df = pd.DataFrame(rows, columns=cols).rename(columns={"ts": "timestamp"})
    df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)
    for col in ("open", "high", "low", "close", "volume"):
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df = df.dropna(subset=["timestamp", "open", "high", "low", "close"]).drop_duplicates("timestamp", keep="last")
    return df.sort_values("timestamp").reset_index(drop=True)


def load_vwap_history(symbol: str, target_date) -> pd.DataFrame:
    """Load real futures session VWAP & VIX observations recorded on target_date."""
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
                cur.execute(query, (symbol, target_date))
                rows = cur.fetchall()
                if rows:
                    cols = [d.name for d in cur.description]
                    df = pd.DataFrame(rows, columns=cols)
                    df["ts"] = pd.to_datetime(df["ts"], utc=True)
                    return df
            except Exception:
                conn.rollback()
    return pd.DataFrame()


def simulate_option_trade(index_key: str, entry_ts_ist: datetime, sniper: dict, prob: float) -> dict:
    """Replay actual option_ticks from entry_ts_ist until 15:12 IST."""
    target_date = entry_ts_ist.date()
    end_ist = datetime(target_date.year, target_date.month, target_date.day, 15, 12, tzinfo=IST)
    strike = int(sniper["strike"])
    opt_type = sniper["direction"]
    lot = eng.INDICES[index_key]["lot"]
    hm = entry_ts_ist.strftime("%H:%M")
    want_0dte = abs(prob) >= 0.85 and ("12:30" <= hm <= "14:45")

    with _connect() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT DISTINCT expiry
            FROM option_ticks
            WHERE index_key = %s AND strike = %s AND opt_type = %s
              AND ts BETWEEN %s AND %s AND ltp > 0 AND expiry >= %s
            ORDER BY expiry ASC
            """,
            (index_key, float(strike), opt_type, entry_ts_ist - timedelta(seconds=120), entry_ts_ist + timedelta(seconds=60), target_date),
        )
        expiries = [r[0] for r in cur.fetchall()]
        if not expiries:
            return {"status": "NO_OPT_TICKS"}

        expiry = target_date if (want_0dte and target_date in expiries) else next((e for e in expiries if e > target_date), expiries[0])
        is_0dte = (expiry == target_date and want_0dte)

        cur.execute(
            """
            SELECT ts, ltp, bid, ask, quote_valid
            FROM option_ticks
            WHERE index_key = %s AND strike = %s AND opt_type = %s AND expiry = %s
              AND ts BETWEEN %s AND %s AND ltp > 0
            ORDER BY ts ASC
            """,
            (index_key, float(strike), opt_type, expiry, entry_ts_ist, end_ist),
        )
        ticks = cur.fetchall()

    if len(ticks) < 2:
        return {"status": "NO_OPT_TICKS"}

    _, ltp0, bid0, ask0, qv0 = ticks[0]
    entry = float(ask0) if (qv0 and ask0 and float(ask0) > 0) else float(ltp0)
    if is_0dte:
        tp_pts = round(entry * 1.5, 1)
        sl_pts = max(round(entry * 0.4, 1), 1.0)
    else:
        tp_pts = float(sniper["tp_pts"])
        sl_pts = float(sniper["sl_pts"])

    sl = round(entry - sl_pts, 1)
    t1 = round(entry + tp_pts * 0.4, 1)
    t2 = round(entry + tp_pts * 0.7, 1)
    t25 = round(t2 + (entry + tp_pts - t2) / 2.0, 1)
    t3 = round(entry + tp_pts, 1)
    t1_hit = t2_hit = t25_hit = moonbag = False
    peak = entry

    exit_price = entry
    outcome = "EOD_1512"
    exit_ts = ticks[-1][0]

    for ts, ltp, bid, ask, qv in ticks[1:]:
        curr = float(bid) if (qv and bid and float(bid) > 0) else float(ltp)
        if not math.isfinite(curr) or curr <= 0:
            continue
        if curr >= t1 and not t1_hit:
            t1_hit = True
            sl = max(sl, round(entry + 0.10 * (t1 - entry), 1))
        if curr >= t2 and not t2_hit:
            t2_hit = True
            sl = max(sl, t1)
        if curr >= t25 and not t25_hit:
            t25_hit = True
            sl = max(sl, t2)
        if curr >= t3 and not moonbag:
            moonbag = True
            sl = max(sl, t25)
        if moonbag and curr > peak:
            peak = curr
            step = float(eng.MOONBAG_PREMIUM_SL_STEP.get(index_key, 25.0))
            sl = max(sl, round(peak - step, 1))
        if curr <= sl:
            exit_price = curr
            exit_ts = ts
            outcome = "TRAILED_PROFIT" if sl >= entry else "SL_HIT"
            break
    else:
        _, ltp_last, bid_last, _, qv_last = ticks[-1]
        exit_price = float(bid_last) if (qv_last and bid_last and float(bid_last) > 0) else float(ltp_last)

    pts = round(exit_price - entry, 1)
    inr = round(pts * lot)
    return {
        "status": "OK",
        "kind": "0DTE" if is_0dte else "JACKPOT",
        "expiry": str(expiry),
        "entry": round(entry, 1),
        "exit": round(exit_price, 1),
        "pts": pts,
        "inr": inr,
        "outcome": outcome,
        "exit_hm": pd.Timestamp(exit_ts).tz_convert(IST).strftime("%H:%M"),
    }


def replay_day(target_date_str: str, indices: list[str], every_5m: bool, default_vix: float):
    target_date = datetime.strptime(target_date_str, "%Y-%m-%d").date()
    if every_5m:
        scan_hms = []
        cur_dt = datetime(target_date.year, target_date.month, target_date.day, 9, 35, tzinfo=IST)
        end_dt = datetime(target_date.year, target_date.month, target_date.day, 14, 35, tzinfo=IST)
        while cur_dt <= end_dt:
            hm = cur_dt.strftime("%H:%M")
            if eng._is_valid_entry_window(hm):
                scan_hms.append(hm)
            cur_dt += timedelta(minutes=5)
    else:
        scan_hms = SCHEDULED_SCANS

    print(f"\n=== REAL POSTGRESQL REPLAY: {target_date_str} ({'5-min live' if every_5m else 'scheduled scans'}) ===")
    totals = {"OLD": [0, 0, 0], "NEW": [0, 0, 0]}  # [trades, wins, inr]

    for idx_key in indices:
        df_all = load_candles(idx_key, target_date)
        if df_all.empty:
            print(f"\n[{idx_key}] No completed candles found for {target_date_str}.")
            continue
        vwap_df = load_vwap_history(idx_key, target_date)

        print(f"\n--- {idx_key} (loaded {len(df_all)} bars, {len(vwap_df)} VWAP rows) ---")
        last_fire = {"OLD": None, "NEW": None}

        for hm in scan_hms:
            hh, mm = map(int, hm.split(":"))
            scan_ist = datetime(target_date.year, target_date.month, target_date.day, hh, mm, tzinfo=IST)
            scan_utc = pd.Timestamp(scan_ist).tz_convert("UTC")

            sub = df_all[df_all["timestamp"] <= scan_utc].tail(400).copy()   # was tail(120)
            if len(sub) < 20:
                continue

            # Attach nearest historical futures session VWAP & VIX (<= scan time)
            vix = default_vix
            shadow = {"valid": False, "reason": "no_history"}
            if not vwap_df.empty:
                v_sub = vwap_df[vwap_df["ts"] <= scan_utc]
                if not v_sub.empty:
                    row = v_sub.iloc[-1]
                    if pd.notna(row.get("india_vix")) and float(row["india_vix"]) > 0:
                        vix = float(row["india_vix"])
                    if bool(row.get("shadow_valid")):
                        shadow = {
                            "valid": True,
                            "reason": "valid",
                            "vwap": float(row["session_vwap"]),
                            "distance": float(row["session_distance"]),
                            "direction": row["session_direction"],
                            "valid_bar_count": int(row["futures_valid_bars"] or 20),
                        }

            sub.attrs["session_vwap_shadow"] = shadow
            sub.attrs["index_key"] = idx_key
            spot = float(sub["close"].iloc[-1])
            snap = {"spot": spot, "vix": vix, "pcr": 1.0, "net_gex": 0.0, "_age_s": 5.0}

            eng._ist_now = lambda t=scan_ist: t
            is_live = hm not in SCHEDULED_SCANS
            thresh = eng._effective_prob_threshold(idx_key, is_live=is_live)

            os.environ["PRICE_ACTION_GATE_ENABLED"] = "false"
            old_an = eng.TechnicalBrain.analyze(sub, snap)

            os.environ["PRICE_ACTION_GATE_ENABLED"] = "true"
            new_an = eng.TechnicalBrain.analyze(sub, snap)

            old_fire = old_an["signal_type"] == "SNIPER" and abs(old_an["prob"]) >= thresh
            new_fire = new_an["signal_type"] == "SNIPER" and abs(new_an["prob"]) >= thresh

            if not old_fire and not new_fire and every_5m:
                continue

            pa = new_an.get("pa_meta", {})
            print(
                f"  {hm} | spot={spot:8.1f} | th={thresh:.2f} | "
                f"OLD={old_an['prob']:+.3f}({'FIRE' if old_fire else 'hold'}) -> "
                f"NEW={new_an['prob']:+.3f}({'FIRE' if new_fire else 'hold'}) | "
                f"pa={pa.get('mult', 1.0):.2f}x ext={pa.get('extended')} setup={pa.get('setup')} "
                f"tags={pa.get('tags', [])}"
            )

            for tag, fired, an in (("OLD", old_fire, old_an), ("NEW", new_fire, new_an)):
                if not fired:
                    continue
                if last_fire[tag] and (scan_ist - last_fire[tag]).total_seconds() < eng.SNIPER_COOLDOWN_MIN * 60:
                    continue
                eng._get_expiry = lambda *a, **k: "SIM"
                sniper = eng.StrategyEngine.sniper(an, snap, idx_key)
                if not sniper.get("active"):
                    continue
                sim = simulate_option_trade(idx_key, scan_ist, sniper, an["prob"])
                if sim["status"] == "OK":
                    last_fire[tag] = scan_ist
                    totals[tag][0] += 1
                    totals[tag][1] += int(sim["inr"] > 0)
                    totals[tag][2] += sim["inr"]
                    print(
                        f"      [{tag} FILL] {sim['kind']} {sniper['strike']} {sniper['direction']} ({sim['expiry']}) | "
                        f"entry=₹{sim['entry']} -> exit=₹{sim['exit']} ({sim['exit_hm']}) | "
                        f"{sim['pts']:+.1f} pts | ₹{sim['inr']:+,d} [{sim['outcome']}]"
                    )
                else:
                    print(
                        f"      [{tag} SKIP] {sniper['strike']} {sniper['direction']} ({sim['status']})"
                    )

    print("\n=== SUMMARY (REAL OPTION TICKS, 1 LOT) ===")
    for tag in ("OLD", "NEW"):
        n, w, inr = totals[tag]
        wr = (100.0 * w / n) if n else 0.0
        print(f"  {tag:3s}: trades={n:2d} | wins={w:2d} ({wr:5.1f}%) | net_pnl=₹{inr:+,d}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True, help="YYYY-MM-DD (e.g., 2026-12-01 or 2026-11-30)")
    ap.add_argument("--index", nargs="*", default=list(eng.INDICES.keys()))
    ap.add_argument("--every-5m", action="store_true", help="Replay every 5 min (includes live scanner entries like 13:50)")
    ap.add_argument("--default-vix", type=float, default=15.0, help="Fallback VIX if vwap_shadow_observations has no VIX row")
    args = ap.parse_args()
    replay_day(args.date, args.index, args.every_5m, args.default_vix)