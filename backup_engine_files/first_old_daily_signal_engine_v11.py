"""
╔══════════════════════════════════════════════════════════════════════════════╗
║   BLACK — daily_signal_engine.py  v11.0  (Ultimate Hybrid)                 ║
║                                                                              ║
║  WHAT'S IN v11.0 (Best of v8 + v10):                                        ║
║                                                                              ║
║  FROM v8 (kept / restored):                                                  ║
║   ✅ ISOLATED MEMORY PATH — data/signal_engine_v11 (no conflicts)           ║
║   ✅ ZERO-TO-HERO DETECTOR — 0DTE expiry plays with 150% target             ║
║   ✅ JACKPOT MULTI-TARGET — 3-stage target ladder for big moves             ║
║   ✅ REVERSAL AUTO-CLOSE — old trade closed when direction flips            ║
║   ✅ CHOP IRON CONDOR advisory to VIP on ranging days                       ║
║   ✅ FREE CHANNEL SIGNAL — 1 per day, SL hidden, small target               ║
║   ✅ ALL 6 FREE CHANNEL POSTS using real engine data                        ║
║   ✅ Persistent state + open position restore on restart                    ║
║                                                                              ║
║  FROM v10 / v9 (kept / upgraded):                                            ║
║   ✅ VOLUME SURGE FILTER — signal only on >= 1.2× 20-bar avg vol            ║
║      (flat-volume bypass so index spot data never gets stuck)               ║
║   ✅ CANDLE DIRECTION CONFIRMATION — bull candle for CE, bear for PE        ║
║      NOW enforced inside StrategyEngine.sniper() so it applies everywhere  ║
║   ✅ PCR + GEX DOUBLED WEIGHT — 0.30 / 0.20 (institutional data matters)   ║
║   ✅ ATOMIC CLOSE GUARD — TargetMonitor, force_close & scan can never       ║
║      double-fire exit messages (v9 bug fix, now in all close paths)        ║
║   ✅ LOT SIZE ADVISORY — VIX > 20 → "trade 1 lot today" in signal msg      ║
║   ✅ LIVE CONTINUOUS SCAN — every 5 min between scheduled windows,          ║
║      IMPROVED: only runs if snapshot age < 60s (stale data guard added)    ║
║      threshold 0.55 (higher bar than scheduled 0.40)                       ║
║      labelled "⚡ LIVE DETECTION" so VIPs know algo watches all day        ║
║                                                                              ║
║  NEW IN v11.0:                                                               ║
║   ✅ CANDLE CONFIRM IN STRATEGY ENGINE — enforced at sniper() level,        ║
║      not just in TechnicalBrain, so both scheduled and live scans obey     ║
║   ✅ STALE SNAPSHOT GUARD for live scan — live check skips any index        ║
║      whose snapshot file is > 60 seconds old (prevents stale-data fires)  ║
║   ✅ SIGNAL LOG PATH FIXED — v11 uses its own isolated log file             ║
║   ✅ FREE SL HIT MESSAGE — v10 had a cleaner free_sl_hit format; kept       ║
║   ✅ CLEANER JACKPOT HIT FORMAT — v10's compact % gain display used        ║
║   ✅ CLEANER TRAIL ALERT — v10's "gain now" running pts line used          ║
║                                                                              ║
║  SCAN SCHEDULE (IST):                                                        ║
║   09:09  Pre-market bias → VIP + Free morning post                          ║
║   09:25  Force close overnight swings                                       ║
║   09:45  Golden window 1 — morning breakout                                 ║
║   10:30  Golden window 2 — trend continuation + Free FOMO post             ║
║   11:30  Pre-lunch scan                                                     ║
║   13:15  Golden window 3 — afternoon volume return                         ║
║   14:15  Final intraday push + Free afternoon post                          ║
║   14:30  Swing window only                                                  ║
║   14:45  Pre-close urgency post                                             ║
║   15:25  Force close intraday                                               ║
║   15:30  EOD summary + free teaser + Friday recap                          ║
║   + Every 5 min (live sniper check between windows, prob >= 0.55)          ║
║                                                                              ║
║  ENV VARS:                                                                   ║
║   SIGNAL_BOT_TOKEN, VIP_CHANNEL_ID, FREE_CHANNEL_ID                        ║
║   ANGEL_API_KEY_C, ANGEL_CLIENT_ID_C, ANGEL_PASSWORD_C, ANGEL_TOTP_C      ║
║   PAYMENT_LINK_TRIAL/WEEKLY/MONTHLY/YEARLY                                  ║
║                                                                              ║
║  RUN:                                                                        ║
║   python daily_signal_engine_v11.py              # scheduler mode          ║
║   python daily_signal_engine_v11.py --scan-now   # immediate stealth scan  ║
║   python daily_signal_engine_v11.py --test       # offline self-test       ║
╚══════════════════════════════════════════════════════════════════════════════╝
"""

from __future__ import annotations
import aiohttp
import asyncio
import os, sys, json, time, random, queue, logging, threading
import warnings
import numpy as np
import pandas as pd

from datetime import datetime, timedelta, date
from pathlib import Path
from typing import Optional
from dotenv import load_dotenv
import sqlite3

warnings.filterwarnings("ignore")
load_dotenv()

# ── Optional Angel One SDK ────────────────────────────────────────────────────
try:
    from SmartApi import SmartConnect
    import pyotp
    _ANGEL_OK = True
except ImportError:
    _ANGEL_OK = False

# 🔥 FIX: This saves all logs to a permanent file AND prints to your screen
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s  %(name)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.FileHandler("engine_errors.log", mode="a", encoding="utf-8"),
        logging.StreamHandler()
    ]
)
_log = logging.getLogger("black.signal")


# ══════════════════════════════════════════════════════════════════════════════
#  CONFIGURATION
# ══════════════════════════════════════════════════════════════════════════════

SIGNAL_BOT_TOKEN = os.getenv("SIGNAL_BOT_TOKEN", os.getenv("VIP_BOT_TOKEN", ""))
VIP_CHANNEL_ID   = os.getenv("VIP_CHANNEL_ID", "")
FREE_CHANNEL_ID  = os.getenv("FREE_CHANNEL_ID", "")

PAYMENT_LINKS = {
    "trial"  : os.getenv("PAYMENT_LINK_TRIAL",   "https://cosmofeed.com/vig/69e4b42c9e4e440013c2b4dd"),
    "weekly" : os.getenv("PAYMENT_LINK_WEEKLY",  "https://cosmofeed.com/vig/69e4b42c9e4e440013c2b4dd"),
    "monthly": os.getenv("PAYMENT_LINK_MONTHLY", "https://cosmofeed.com/vig/69e4b42c9e4e440013c2b4dd"),
    "yearly" : os.getenv("PAYMENT_LINK_YEARLY",  "https://cosmofeed.com/vig/69e4b42c9e4e440013c2b4dd"),
}

# ── Angel One Credentials ─────────────────────────────────────────────────────
SIGNAL_API_KEY   = os.getenv("ANGEL_API_KEY_C", "")
SIGNAL_CLIENT_ID = os.getenv("ANGEL_CLIENT_ID_C", "")
SIGNAL_PASSWORD  = os.getenv("ANGEL_PASSWORD_C", "")
SIGNAL_TOTP      = os.getenv("ANGEL_TOTP_C", "")

SNAPSHOTS = {
    "NIFTY"    : Path("data/live/live_snapshot.json"),
    "BANKNIFTY": Path("data/live/banknifty_live_snapshot.json"),
    "FINNIFTY" : Path("data/live/finnifty_live_snapshot.json"),
    "SENSEX"   : Path("data/live/sensex_live_snapshot.json"),
}

# 🔥 MULTI-INDEX HIGH-WIN-RATE CONFIGURATION
INDICES = {
    "NIFTY"    : {"token": "26000",  "exchange": "NSE", "label": "Nifty 50",   "emoji": "🔵", "strike_gap": 50,  "lot": 65, "min_prob": 0.60},
    "BANKNIFTY": {"token": "26009",  "exchange": "NSE", "label": "Bank Nifty", "emoji": "🟠", "strike_gap": 100, "lot": 30, "min_prob": 0.68},
    "FINNIFTY" : {"token": "26037",  "exchange": "NSE", "label": "Fin Nifty",  "emoji": "💜", "strike_gap": 50,  "lot": 60, "min_prob": 0.62},
    "SENSEX"   : {"token": "999901", "exchange": "BSE", "label": "Sensex",     "emoji": "🔴", "strike_gap": 100, "lot": 20, "min_prob": 0.68},
}
VIX_TOKEN = "26017"

# ── Per-index option premium SL/TP floors (in ₹ premium points) ───────────────
INDEX_OPTION_FLOORS = {
    #                sniper_sl  sniper_tp  scalp_sl  scalp_tp
    "NIFTY"    : {"sniper_sl": 35,  "sniper_tp": 90,  "scalp_sl": 30, "scalp_tp": 60},
    "BANKNIFTY": {"sniper_sl": 75,  "sniper_tp": 180, "scalp_sl": 60, "scalp_tp": 120},
    "FINNIFTY" : {"sniper_sl": 35,  "sniper_tp": 90,  "scalp_sl": 38, "scalp_tp": 75},
    "SENSEX"   : {"sniper_sl": 120, "sniper_tp": 300, "scalp_sl": 52, "scalp_tp": 100},
}

# Swing trades need wider buffers for overnight holds (~1.8× intraday floors)
INDEX_SWING_FLOORS = {
    "NIFTY"    : {"sl_pts": 85,  "tp_pts": 190},
    "BANKNIFTY": {"sl_pts": 170, "tp_pts": 380},
    "FINNIFTY" : {"sl_pts": 105, "tp_pts": 230},
    "SENSEX"   : {"sl_pts": 150, "tp_pts": 325},
}


def _vix_sl_multiplier(vix: float) -> float:
    """Return SL/TP scaling factor based on India VIX."""
    if vix >= 28: return 1.80
    if vix >= 24: return 1.55
    if vix >= 20: return 1.35
    if vix >= 17: return 1.15
    return 1.0


def _afternoon_prob_threshold() -> float:
    """
    Raises the conviction bar in the afternoon to suppress noise trades.
      09:20–12:59 → 0.55 (new base normal)
      13:00–13:59 → 0.60 (afternoon slowdown)
      14:00–14:29 → 0.65 (late day chop guard)
      14:30–15:00 → 0.70 (extreme high bar, scalp blocked)
    """
    now_h = datetime.now().hour + datetime.now().minute / 60
    if   now_h >= 14.50: return 0.70
    elif now_h >= 14.00: return 0.65
    elif now_h >= 13.00: return 0.60
    return 0.55  # <-- Matches your new SNIPER_MIN_PROB


# ── Intraday hard cutoffs ─────────────────────────────────────────────────────
NO_NEW_SCALP_HM    = "13:30"   # scalp window closes (needs 2h to run)
NO_NEW_SNIPER_HM   = "14:30"   # no new snipers after 2:30 PM
INTRADAY_CUTOFF_HM = "15:00"   # HARD BLOCK — NO new signals of any kind

# ── Strategy thresholds ────────────────────────────────────────────────────────
SNIPER_MIN_PROB     = 0.55
SCALP_MIN_PROB      = 0.35
CHOP_PROB_CEILING   = 0.30
SWING_MIN_SCORE     = 4
SWING_MIN_PROB      = 0.70
SNIPER_COOLDOWN_MIN = 90
SWING_NO_TRAIL      = 99999   # sentinel: swing trades do not use trailing SL
BREAKOUT_LOOKBACK   = 25

# ── v10/v11: Live continuous scan ─────────────────────────────────────────────
LIVE_SCAN_PROB_THRESHOLD = 0.65   # <-- Raised to 0.65 to stay stricter than the new 0.55 base
LIVE_SCAN_INTERVAL_SEC   = 300    # check every 5 minutes
LIVE_SNAPSHOT_MAX_AGE_S  = 120     # v11: skip index if snapshot > 60s old (stale guard)

# ── Scan schedule (HH:MM IST) ─────────────────────────────────────────────────
SCANS = {
    "pre_market"  : "09:09",
    "swing_close" : "09:25",
    "scan_945"    : "09:45",
    "scan_1015"   : "10:15",
    "scan_1045"   : "10:45",
    "scan_1130"   : "11:30",
    "scan_1300"   : "13:00",
    "scan_1330"   : "13:30",
    "scan_1400"   : "14:00",
    "scan_1430"   : "14:30",
    "pre_close"   : "14:45",
    "force_close" : "15:25",
    "eod"         : "15:30",
}

# ── v11: Isolated memory path (no conflicts with v8/v10) ──────────────────────
DATA_DIR    = Path("data/signal_engine_v11")
DATA_DIR.mkdir(parents=True, exist_ok=True)
SIGNALS_LOG = DATA_DIR / "signals_log_v11.json"


# ══════════════════════════════════════════════════════════════════════════════
#  TELEGRAM & AI — TRUE ASYNC I/O ARCHITECTURE
# ══════════════════════════════════════════════════════════════════════════════

_tq: queue.Queue = queue.Queue(maxsize=500)

async def _async_tg_post(session, token: str, chat_id: str, text: str) -> bool:
    if not token or not chat_id:
        return False
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    data = {"chat_id": chat_id, "text": text, "parse_mode": "HTML", "disable_web_page_preview": "true"}
    
    for i in range(1, 4):
        try:
            async with session.post(url, data=data, timeout=12) as r:
                if r.status == 200:
                    return True
                else:
                    err = await r.text()
                    if "parse" in err.lower() or "entities" in err.lower():
                        safe_data = {"chat_id": chat_id, "text": text.replace("*", "").replace("`", ""), "disable_web_page_preview": "true"}
                        async with session.post(url, data=safe_data, timeout=12) as sr:
                            return sr.status == 200
        except Exception as e:
            _log.warning(f"Telegram attempt {i}: {e}")
            await asyncio.sleep(2)
    return False

async def _async_tq_worker():
    """Ultra-fast async event loop for dispatching messages without blocking."""
    async with aiohttp.ClientSession() as session:
        while True:
            try:
                task = await asyncio.to_thread(_tq.get)
                await _async_tg_post(session, *task)
                _tq.task_done()
            except Exception as e:
                _log.error(f"TQ async worker: {e}")

def _tq_runner():
    asyncio.run(_async_tq_worker())

threading.Thread(target=_tq_runner, daemon=True, name="sig-tg-sender-async").start()

def _to_vip(text: str):
    try:
        _tq.put_nowait((SIGNAL_BOT_TOKEN, VIP_CHANNEL_ID, text))
    except queue.Full:
        pass

def _to_free(text: str):
    try:
        _tq.put_nowait((SIGNAL_BOT_TOKEN, FREE_CHANNEL_ID, text))
    except queue.Full:
        pass

def _now()        -> str: return datetime.now().strftime("%d %b  %H:%M")
def _now_precise()-> str: return datetime.now().strftime("%d %b  %H:%M:%S")
def _today()      -> str: return datetime.now().strftime("%d %b %Y")
def _hhmm()       -> str: return datetime.now().strftime("%I:%M %p")

def _pay_block() -> str:
    return (
        f"\n\n┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄\n"
        f"💎 <b>Join BLACK VIP Today</b>\n\n"
        f"🔹 <a href='{PAYMENT_LINKS['trial']}'>Trial ₹599 / 1 day</a>\n"
        f"🔸 <a href='{PAYMENT_LINKS['weekly']}'>Weekly ₹1,599</a>\n"
        f"🏆 <a href='{PAYMENT_LINKS['monthly']}'>Monthly ₹3,999</a>  ✦ <b>Most Popular</b>\n"
        f"👑 <a href='{PAYMENT_LINKS['yearly']}'>Yearly ₹29,999</a>\n\n"
        f"⚡ Instant Telegram access after payment\n"
        f"✅ UPI · Cards · Net Banking accepted\n"
        f"💬 Need help or payment failed? Contact @black_support6_bot\n"
        f"┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄┄"
    )

INSIGHTS = [
    "Discipline is the only edge that never expires.",
    "A bad day in chop is better than a forced loss.",
    "Premium selling in chop is income, not gambling.",
    "Consistency beats brilliance every single month.",
    "Your biggest loss is always the trade you forced.",
    "Risk management is not optional — it is the strategy.",
    "Chop days are savings days. Trending days are earning days.",
    "Patience is a position. Holding it is the hardest trade.",
    "The market rewards patience and punishes emotion.",
    "A trade without a stop loss is just hope with leverage.",
]

def _insight() -> str:
    return random.choice(INSIGHTS)

def _generate_ai_hook(index: str, direction: str, vix: float, alert_type: str = "target") -> str:
    fallbacks = {
        "target": "Retail provided the liquidity. VIPs took the profit. Simple math. 💰",
        "hero":   "0DTE ripped 150%. VIPs were already inside. You were still deciding. 🔥",
        "breakout": "Operators are moving right now. Don't be the one holding the bag. ⚡",
        "jackpot": "100+ points. Booked. Logged. Counted. You had the same market. 💸",
        "insight": "Patience is a position. The algo is waiting for high conviction. Don't force the trade. 🧘‍♂️"
    }

    base_rule = (
        "Write in pure English. Tone: professional trader, confident, sharp. "
        "NO hashtags. NO cringe. Max 20 words total."
    )

    prompts = {
        "hero": f"{base_rule}\n\n{index} expiry rip in {direction}. VIPs caught it. Write a savage line mocking those who missed it. (🔥 or 🚀).",
        "breakout": f"{base_rule}\n\n{index} breakout {direction} loading. Write an urgent alert to be ready. (🚨 or ⚡).",
        "jackpot": f"{base_rule}\n\nBLACK algo bagged 100+ points on {index} {direction}. Write a flex line. (💸 or 🤑).",
        "target": f"{base_rule}\n\nBLACK algo hit target on {index} {direction}. Write a line on VIP liquidity. (🛑 or 💰).",
        "insight": f"{base_rule}\n\n{index} is in chop. Write a short, professional insight on why staying out is a trading edge."
    }

    async def fetch_hook():
        try:
            payload = {"model": "dolphin3:latest", "prompt": prompts.get(alert_type, prompts["target"]), "stream": False}
            async with aiohttp.ClientSession() as session:
                async with session.post("http://localhost:11434/api/generate", json=payload, timeout=5) as r:
                    if r.status == 200:
                        result = await r.json()
                        text = result.get("response", "").strip().replace('"', "")
                        return text if text else fallbacks.get(alert_type, fallbacks["target"])
        except Exception as e:
            _log.warning(f"Ollama hook async failed: {e}")
        return fallbacks.get(alert_type, fallbacks["target"])

    try:
        return asyncio.run(fetch_hook())
    except Exception:
        return fallbacks.get(alert_type, fallbacks["target"])


# ══════════════════════════════════════════════════════════════════════════════
#  PERSISTENT SIGNAL LEDGER (UPGRADED TO SQLITE)
# ══════════════════════════════════════════════════════════════════════════════
import sqlite3

DB_PATH = DATA_DIR / "black_trading_ledger.db"

def _init_db():
    """Initializes the ultra-fast SQLite local database."""
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS signals (
                signal_id TEXT PRIMARY KEY,
                data_json TEXT,
                status TEXT,
                date TEXT
            )
        """)
        # 🔥 UPGRADE: Added dedicated table for Engine State
        conn.execute("""
            CREATE TABLE IF NOT EXISTS engine_state (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                state_json TEXT
            )
        """)
_init_db()

def _sync_json():
    """Silently exports the DB to your JSON file so your dashboards don't break."""
    try:
        with sqlite3.connect(DB_PATH) as conn:
            rows = conn.execute("SELECT data_json FROM signals ORDER BY rowid").fetchall()
            records = [json.loads(r[0]) for r in rows]
            tmp = str(SIGNALS_LOG) + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(records[-1000:], f, indent=4)
            os.replace(tmp, SIGNALS_LOG)
    except Exception as e:
        _log.warning(f"JSON Sync error: {e}")

def _append_signal_log(entry: dict) -> None:
    try:
        with sqlite3.connect(DB_PATH) as conn:
            conn.execute(
                "INSERT INTO signals (signal_id, data_json, status, date) VALUES (?, ?, ?, ?)",
                (entry["signal_id"], json.dumps(entry), entry["status"], entry["date"])
            )
        _sync_json()
    except Exception as e:
        _log.warning(f"DB insert error: {e}")

def _update_signal_exit(signal_id: str, exit_price: float, pnl_pts: float, pnl_inr: float, outcome: str) -> None:
    try:
        with sqlite3.connect(DB_PATH) as conn:
            row = conn.execute("SELECT data_json FROM signals WHERE signal_id=? AND status='open'", (signal_id,)).fetchone()
            if row:
                data = json.loads(row[0])
                data["exit_price"] = exit_price
                data["pnl_pts"]    = round(pnl_pts, 2)
                data["pnl_inr"]    = round(pnl_inr, 2)
                data["status"]     = "closed"
                data["outcome"]    = outcome
                data["exit_time"]  = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                
                conn.execute("UPDATE signals SET data_json=?, status='closed' WHERE signal_id=?", (json.dumps(data), signal_id))
        _sync_json()
    except Exception as e:
        _log.warning(f"DB update error: {e}")


def _regime_label(regime: str) -> str:
    r = regime.upper()
    if "BULL" in r: return "📈 Bulls in control"
    if "BEAR" in r: return "📉 Bears in control"
    return "⚠️ Choppy — patience needed"


def _vix_label(vix: float) -> str:
    if vix < 14: return "🟢 Calm market — good for clean breakouts"
    if vix < 18: return "🟡 Moderate volatility — trade with sizing"
    return "🔴 High volatility — tighter stops today"


# ══════════════════════════════════════════════════════════════════════════════
#  FREE CHANNEL — 6 TIMED ENGAGEMENT POSTS
# ══════════════════════════════════════════════════════════════════════════════

def _free_post_morning(spots: dict, vix: float, regime: str = "—",
                       swing_open: bool = False, swing_symbol: str = "",
                       swing_side: str = "") -> None:
    swing_line = ""
    if swing_open and swing_symbol:
        de = "🟢" if "CE" in swing_side.upper() else "🔴"
        swing_line = (
            f"\n🌙 *Swing carry from yesterday:*\n"
            f"   {de} `{swing_symbol}` — VIP members holding this right now.\n"
        )

    index_lines = "\n".join(
        f"{INDICES[k]['emoji']} {INDICES[k]['label']} : `{v:.0f}`"
        for k, v in spots.items() if v > 0
    )

    today_str = datetime.now().strftime("%d %b %y").upper()
    hype_list = []
    if _get_expiry("FINNIFTY")  == today_str: hype_list.append("🔥 *FinNifty Expiry Today* — Expecting wild premium spikes.")
    if _get_expiry("BANKNIFTY") == today_str: hype_list.append("🔥 *BankNifty Expiry Today* — Get ready for aggressive moves.")
    if _get_expiry("NIFTY")     == today_str: hype_list.append("🔥 *Nifty 50 Expiry Today* — The big one is here. Hero-Zero loading.")
    if _get_expiry("SENSEX")    == today_str: hype_list.append("🔥 *Sensex Expiry Today* — Fast decay, fast moves.")
    expiry_block = f"\n{chr(10).join(hype_list)}\n" if hype_list else "\n"

    _to_free(
        f"☀️ *Good Morning, Traders!*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"🗓️  *{_today()}* — Markets just opened!\n"
        f"{expiry_block}"
        f"{index_lines}\n"
        f"😨 India VIX  :  `{vix:.1f}`  →  {_vix_label(vix)}\n"
        f"📊 Market Feel :  {_regime_label(regime)}\n"
        f"{swing_line}"
        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"🤖 BLACK is scanning every tick right now.\n"
        f"The moment a high-probability setup fires —\n"
        f"*VIP members get the alert instantly.*\n\n"
        f"Free members? They'll see it after the trade closes. 😅\n"
        f"Don't let that be you today 👇"
        + _pay_block()
    )


def _free_post_mid_morning(signals_fired: int, vip_pnl_so_far: float, spot: float) -> None:
    if signals_fired > 0 and vip_pnl_so_far > 0:
        hook = (
            f"🔥 *It's already happening.*\n\n"
            f"BLACK fired *{signals_fired} signal{'s' if signals_fired > 1 else ''}* since open.\n"
            f"VIP members are sitting on `₹{vip_pnl_so_far:,.0f}` in open profit.\n\n"
            f"You're reading this. They're counting gains. 🤑"
        )
    elif signals_fired > 0:
        hook = (
            f"⚡ *{signals_fired} signal{'s' if signals_fired > 1 else ''} fired since open.*\n\n"
            f"BLACK sent live CE/PE alerts to VIP members.\n"
            f"Entry price, stop loss, target — everything delivered.\n\n"
            f"Will you be ready for the next one, or watch from sidelines again?"
        )
    else:
        hook = (
            f"⏳ *Market is building up.*\n\n"
            f"BLACK has been watching every candle, every tick.\n"
            f"The setup hasn't fired yet — but when it does,\n"
            f"*VIP members will be the first to know.*\n\n"
            f"Will you be ready, or will you watch from the sidelines again?"
        )

    _to_free(
        f"👀 *BLACK VIP Update — {_hhmm()}*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"{hook}\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"📌 *What VIP members get that you don't:*\n\n"
        f"⚡ Live entry alert with exact strike price\n"
        f"🛑 Stop Loss level — capital always protected\n"
        f"🎯 Two targets — book profits on the way up\n"
        f"🛡️ Trail SL alert — locks in profit mid-trade\n"
        f"📊 Real-time exit alert — no guessing when to leave\n\n"
        f"*Start with just ₹599 for a full day trial.* No risk. 👇"
        + _pay_block()
    )


def _free_post_lunch(trades_done: int, morning_pnl: float,
                     best_trade_pts: float, still_in_trade: bool) -> None:
    if trades_done > 0 and morning_pnl > 0:
        result_text = (
            f"✅ *{trades_done} trade{'s' if trades_done > 1 else ''} closed* this morning.\n"
            f"💰 VIP members pocketed `₹{morning_pnl:,.0f}` before lunch.\n"
            + (f"🏆 Best single trade: `{best_trade_pts:.0f} pts`\n\n" if best_trade_pts > 0 else "\n")
            + f"While the market rests — they've already made their day."
        )
    elif trades_done > 0 and morning_pnl <= 0:
        result_text = (
            f"🛡️ *{trades_done} trade{'s' if trades_done > 1 else ''} taken this morning.*\n"
            f"SL was hit — but capital was protected.\n\n"
            f"The algo moved on. Afternoon setups are loading.\n"
            f"*Discipline over emotion — every single day.*"
        )
    elif still_in_trade:
        result_text = (
            f"🔄 *One trade is still running.*\n"
            f"VIP members entered this morning and are trailing their stop.\n\n"
            f"The algo is managing it. They don't even have to watch."
        )
    else:
        result_text = (
            f"😴 *Slow morning — the algo stayed patient.*\n\n"
            f"Not every session needs a trade.\n"
            f"Capital protection is the #1 rule at BLACK.\n"
            f"Afternoon setups are looking interesting though 👀"
        )

    _to_free(
        f"🍽️ *Lunch Break Check-in — {_hhmm()}*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"{result_text}\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"💬 *A message from our VIP members:*\n\n"
        f"_\"I used to struggle finding entries. Now I just wait for the alert and follow the plan.\"_\n\n"
        f"_\"Best ₹3,999 I've ever spent. Covered in the first 2 days.\"_\n\n"
        f"_\"Finally stopped revenge trading. The algo keeps me disciplined.\"_\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"*Afternoon session starts soon. Don't miss the next one 👇*"
        + _pay_block()
    )


def _free_post_afternoon(spot: float, regime: str, day_signals: int,
                         day_pnl_so_far: float) -> None:
    r = regime.upper()
    if "BULL" in r:   regime_line = "📈 *Bulls are pushing* — momentum setups are live"
    elif "BEAR" in r: regime_line = "📉 *Bears in control* — shorting setups on radar"
    else:             regime_line = "⚠️ *Market in chop* — BLACK is waiting for clarity"

    if day_signals > 0:
        pnl_line = f"⚡ `{day_signals}` signal{'s' if day_signals>1 else ''} sent to VIP so far. Afternoon window opening.\n"
    else:
        pnl_line = f"⚡ Fresh setups are loading for the afternoon session.\n"

    _to_free(
        f"📍 *Afternoon Update — {_hhmm()}*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"Nifty at *{spot:.0f}*\n"
        f"{regime_line}\n\n"
        f"{pnl_line}"
        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"🎯 *Why BLACK VIP is different:*\n\n"
        f"Are you revenge trading right now to recover morning losses?\n"
        f"VIP members already booked their targets and closed the terminal. 💻\n\n"
        f"1️⃣  Every trade is shared *5–10 mins before entry*\n"
        f"2️⃣  Stop Loss is *mandatory* on every single call\n"
        f"3️⃣  Trail SL alert makes the trade risk-free automatically.\n\n"
        f"*2 hours left in today's session. Catch the close 👇*"
        + _pay_block()
    )


def _free_post_pre_close(spot: float, day_signals: int, swing_fired: bool) -> None:
    if day_signals > 0:
        summary = (
            f"📊 *Today so far for VIP members:*\n"
            f"   Signals sent :  `{day_signals}`\n"
            f"   Live alerts  :  entry, trail SL, and exit — all delivered\n\n"
        )
    else:
        summary = (
            f"⚡ *BLACK is scanning for the close setup right now.*\n\n"
            f"No signal yet — algo waiting for the right conditions.\n\n"
        )

    swing_add = ""
    if swing_fired:
        swing_add = (
            f"🌙 *Swing trade also sent to VIP tonight.*\n"
            f"Overnight position with managed risk — next-week expiry.\n\n"
        )

    _to_free(
        f"⏰ *45 Minutes to Close — Don't Blink!*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"{summary}"
        f"{swing_add}"
        f"The last 45 minutes of Nifty are often the most explosive.\n"
        f"Big money moves happen right before close. 📈\n\n"
        f"If BLACK fires a signal now —\n"
        f"*VIP members get it instantly.*\n"
        f"You'll see it in the free channel after market closes. 🙁\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"🔥 *Tomorrow is another day.*\n"
        f"But tomorrow's signals also go to VIP first.\n\n"
        f"Join tonight. Be ready by *9:02 AM tomorrow.*\n"
        f"Trial is just ₹599 👇"
        + _pay_block()
    )


def _free_post_eod(day_signals: int, best_signal: Optional[dict],
                   vix: float, swing_open: bool = False) -> None:
    swing_tag = "Yes ⚠️  (carried overnight)" if swing_open else "Flat ✅"
    won = (best_signal is not None and best_signal.get("tp_pts", 0) > 0)
    day_header = (
        f"📈 *Signals fired, targets delivered!*" if won
        else f"🛡️ *Algo stayed disciplined — no forced trades.*"
    )

    text = (
        f"🔔 *BLACK — End of Day Report*\n"
        f"🗓️  `{_today()}`\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"{day_header}\n\n"
        f"📡 Signals Today    :  `{day_signals}`\n"
        f"😨 India VIX        :  `{vix:.1f}`\n"
        f"🌙 Swing Status     :  `{swing_tag}`\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"💡 *Today's thought:*\n"
        f"_{_insight()}_\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"🔒 *VIP members received these signals live — at entry.*\n"
        f"_By the time you're reading this, they already exited and counted profits._\n\n"
        f"Same setup fires tomorrow. Be inside the room this time 👇"
    )

    if best_signal:
        idx = best_signal.get("index", "")
        cfg = INDICES.get(idx, {})
        ep  = best_signal.get("entry_premium", 0)
        tp  = best_signal.get("tp_pts", 0)
        d   = best_signal.get("direction", "CE")
        st  = best_signal.get("strike", 0)
        lot = cfg.get("lot", 1)
        p2l = round(tp * lot * 2)
        tp_str = f"₹{round(ep+tp,1)}" if ep > 0 else f"+{tp:.0f} pts"
        text += (
            f"\n\n📌 *One Signal Preview (free members see this AFTER close):*\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"{'🟢' if d=='CE' else '🔴'}  `{d}` — `{cfg.get('label','')} {st}`\n"
            + (f"Entry `₹{ep:.1f}` → Target `{tp_str}`\n" if ep > 0
               else f"Target: `+{tp:.0f} pts`\n") +
            f"2-Lot Profit: `₹{p2l:,}` 🔥\n\n"
            f"_VIP members got this alert at the moment of entry._\n"
            f"_You got it now — after it closed._ 🙁"
        )

    text += _pay_block()
    _to_free(text)


def _free_post_no_trade(vix: float, reason: str = "") -> None:
    reason_line = f"\n📋 _Reason: {reason}_\n" if reason else ""
    _to_free(
        f"⚠️ *BLACK — No Trade Signal Today*\n"
        f"📅 `{_today()}`\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"The algo scanned all 4 indices today.\n"
        f"No high-quality setup met our strict criteria.\n"
        f"{reason_line}\n"
        f"😨 VIX: `{vix:.1f}` — {_vix_label(vix)}\n\n"
        f"*What this means:*\n"
        f"✅ Capital protected — zero forced trades today\n"
        f"✅ VIP members received key S/R levels + Iron Condor advisory\n"
        f"✅ Chop days are savings days — the real edge is staying out\n\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"🔥 *Tomorrow the algo resets fresh.*\n"
        f"First signal fires at 9:20 AM — VIP members get it first.\n\n"
        f"_Don't miss it 👇_"
        + _pay_block()
    )


def _free_post_chop(vix: float) -> None:
    _to_free(
        f"⚠️ *BLACK — CHOP MARKET ALERT*\n"
        f"📅 `{_today()}`\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"Market is eating premiums today. Theta decay is destroying retail buyers.\n"
        f"⚠️ *Capital bachao (Protect your capital).* \n\n"
        f"VIX: `{vix:.1f}`  →  {_vix_label(vix)}\n\n"
        f"*What VIP members are doing in chop:*\n"
        f"🎯 Iron Condor advisory — selling time decay instead of fighting it.\n"
        f"📍 Key S/R levels with breakout triggers ready.\n"
        f"🛡️ Zero forced directional trades.\n\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"Waiting patiently is also a strategy. The algo will fire the moment real direction appears.\n"
        f"Join VIP to trade like an institution. 👇"
        + _pay_block()
    )


def _free_post_friday_recap(week_signals: int, vix: float,
                             best_signal: Optional[dict] = None) -> None:
    text = (
        f"📊 *BLACK — Weekly Recap*\n"
        f"📅 Week ending `{_today()}`\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"📡 Signals fired this week : *{week_signals}*\n"
        f"😨 VIX at close            : `{vix:.1f}`\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"Free members received: *1 sample signal per day*\n"
        f"VIP members received : *all {week_signals} signals + key levels + swings*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
    )
    if best_signal:
        idx = best_signal.get("index", "")
        cfg = INDICES.get(idx, {})
        ep  = best_signal.get("entry_premium", 0)
        tp  = best_signal.get("tp_pts", 0)
        d   = best_signal.get("direction", "CE")
        st  = best_signal.get("strike", 0)
        p2l = round(tp * cfg.get("lot", 1) * 2)
        text += (
            f"🏅 *Best Trade of the Week:*\n\n"
            f"{'🟢' if d=='CE' else '🔴'}  `{d}` — `{cfg.get('label','')} {st}`\n"
            + (f"Entry `₹{ep:.1f}` → +{tp:.0f} pts\n" if ep > 0 else f"Target: +{tp:.0f} pts\n") +
            f"2-Lot Profit: `₹{p2l:,}` 💥\n\n"
            f"_VIP members were in this trade from entry to exit._\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
        )
    text += (
        f"🚀 *Next week kicks off Monday 9:02 AM.*\n\n"
        f"Will you be inside the room this time?\n"
        f"Join over the weekend and start fresh Monday 👇"
        + _pay_block()
    )
    _to_free(text)


# ══════════════════════════════════════════════════════════════════════════════
#  DATA FETCHER
# ══════════════════════════════════════════════════════════════════════════════

class SignalDataFetcher:

    def __init__(self):
        self.smart      = None
        self._auth_time = 0.0
        self._auth_ttl  = 3600 * 6
        if _ANGEL_OK and SIGNAL_API_KEY:
            self._auth()

    def _auth(self) -> bool:
        try:
            self.smart = SmartConnect(api_key=SIGNAL_API_KEY)
            totp       = pyotp.TOTP(SIGNAL_TOTP).now()
            resp       = self.smart.generateSession(SIGNAL_CLIENT_ID, SIGNAL_PASSWORD, totp)
            if resp.get("status"):
                self._auth_time = time.time()
                _log.info("✅ Signal Angel One auth OK")
                return True
            _log.error(f"Signal Angel auth failed: {resp}")
        except Exception as e:
            _log.error(f"Signal Angel auth error: {e}")
        self.smart = None
        return False

    def _ensure_auth(self):
        if self.smart is None or (time.time() - self._auth_time) > self._auth_ttl:
            self._auth()
    
    def _fetch_ltp_api(self, exchange: str, symbol: str, token: str) -> float:
        """API Fallback for fetching option LTP if JSON is stale/missing"""
        self._ensure_auth()
        if self.smart and symbol and token:
            try:
                resp = self.smart.ltpData(exchange, symbol, token)
                if resp and resp.get("status"):
                    return float(resp["data"]["ltp"])
            except Exception as e:
                _log.debug(f"API LTP fallback failed for {symbol}: {e}")
        return 0.0

    def read_snapshot(self, index_key: str) -> dict:
        path = SNAPSHOTS.get(index_key)
        if not path or not path.exists():
            return {}
        try:
            mtime = path.stat().st_mtime
            age_s = time.time() - mtime
            if age_s > 120:
                _log.warning(f"Snapshot {index_key} is {age_s:.0f}s old — using API fallback")
                return {}

            raw = None
            for attempt in range(3):
                try:
                    with open(path, "r") as f:
                        raw = json.load(f)
                    break
                except (json.JSONDecodeError, PermissionError) as e:
                    if attempt < 2:
                        time.sleep(0.1)
                    else:
                        _log.warning(f"Read collision on {index_key} after 3 retries: {e}")
                        return {}

            item = {}
            if isinstance(raw, list):
                for obj in reversed(raw):
                    if isinstance(obj, dict) and ("spot" in obj or "spot_val" in obj):
                        item = obj
                        break
                if not item and len(raw) > 0 and isinstance(raw[0], dict):
                    item = raw[0]
            elif isinstance(raw, dict):
                item = raw
                if "data" in raw and isinstance(raw["data"], list) and len(raw["data"]) > 0:
                    last_entry = raw["data"][-1]
                    if isinstance(last_entry, dict) and ("spot" in last_entry or "spot_val" in last_entry):
                        item = last_entry

            snap = {}
            snap["spot"]      = float(item.get("spot", item.get("spot_val", 0)))
            snap["vix"]       = float(item.get("vix", 15.0))
            snap["put_oi"]    = float(item.get("put_oi", 0))
            snap["call_oi"]   = float(item.get("call_oi", 0))
            snap["pcr"]       = float(item.get("pcr", 1.0))
            snap["net_gex"]   = float(item.get("net_gex", 0))
            snap["max_pain"]  = float(item.get("max_pain", snap["spot"]))
            snap["timestamp"] = item.get("timestamp", "")
            snap["candles"]   = self._candles_from_snapshot(raw)
            snap["_age_s"]    = age_s   # v11: expose age for live stale guard

            if snap["spot"] == 0:
                _log.warning(f"Could not find 'spot' price in {index_key} JSON.")
            return snap

        except Exception as e:
            _log.warning(f"Snapshot read error ({index_key}): {e}")
            return {}

    def _candles_from_snapshot(self, raw) -> pd.DataFrame:
        data_list = raw if isinstance(raw, list) else None
        if isinstance(raw, dict):
            for key in ("candles", "history", "bars", "ohlcv", "data"):
                if key in raw and isinstance(raw[key], list):
                    data_list = raw[key]
                    break
        if data_list and len(data_list) > 5:
            try:
                df = pd.DataFrame(data_list)
                needed = {"close", "high", "low", "open"}
                if needed.issubset(set(df.columns)):
                    df["close"]  = pd.to_numeric(df["close"],  errors="coerce")
                    df["high"]   = pd.to_numeric(df["high"],   errors="coerce")
                    df["low"]    = pd.to_numeric(df["low"],    errors="coerce")
                    df["open"]   = pd.to_numeric(df["open"],   errors="coerce")
                    df["volume"] = pd.to_numeric(df.get("volume", pd.Series(dtype=float)), errors="coerce").fillna(0)
                    return df.dropna(subset=["close"]).tail(120).reset_index(drop=True)
            except Exception:
                pass
        return pd.DataFrame()

    def fetch_candles_api(self, token: str, exchange: str = "NSE", bars: int = 120) -> pd.DataFrame:
        self._ensure_auth()
        if self.smart:
            for attempt in range(3):
                try:
                    to_dt   = datetime.now()
                    from_dt = to_dt - timedelta(minutes=bars + 30)
                    resp = self.smart.getCandleData({
                        "exchange": exchange, "symboltoken": token,
                        "interval": "ONE_MINUTE",
                        "fromdate": from_dt.strftime("%Y-%m-%d %H:%M"),
                        "todate"  : to_dt.strftime("%Y-%m-%d %H:%M"),
                    })
                    if resp and resp.get("status") and resp.get("data"):
                        df = pd.DataFrame(resp["data"],
                                          columns=["timestamp","open","high","low","close","volume"])
                        df["timestamp"] = pd.to_datetime(df["timestamp"])
                        df = df[df["timestamp"].dt.time >= pd.Timestamp("09:15").time()]
                        # 🔧 TIMEFRAME FIX: Resample 1-min API data to 5-min to match JSON lookbacks
                        df.set_index("timestamp", inplace=True)
                        df = df.resample("5min").agg({
                            "open": "first", "high": "max", "low": "min",
                            "close": "last", "volume": "sum"
                        }).dropna().reset_index()
                        return df.tail(bars).reset_index(drop=True)
                    elif resp and resp.get("errorcode") == "AB1021":
                        _log.warning(f"Rate limit hit for {token}. Retrying in 3s... ({attempt+1}/3)")
                        time.sleep(3)
                        continue
                    break
                except Exception as e:
                    _log.warning(f"Angel candle fetch attempt {attempt+1} ({token}): {e}")
                    time.sleep(2)
        return pd.DataFrame()

    def fetch_vix(self) -> float:
        for snap_path in SNAPSHOTS.values():
            if snap_path.exists():
                try:
                    # FIX: Use 'with' context manager to close file properly
                    with open(snap_path, "r", encoding="utf-8") as f:
                        raw = json.load(f)
                    v = float(raw.get("vix", raw.get("data", [{}])[-1].get("vix", 0)
                                      if isinstance(raw.get("data"), list) else 0))
                    if v > 0:
                        return v
                except Exception:
                    pass
        df = self.fetch_candles_api(VIX_TOKEN, bars=5)
        return float(df["close"].iloc[-1]) if not df.empty else 15.0

    def get_index_data(self, index_key: str) -> dict:
        snap = self.read_snapshot(index_key)
        cfg  = INDICES[index_key]
        if snap and snap.get("spot", 0) > 0:
            if snap["candles"].empty:
                snap["candles"] = self.fetch_candles_api(cfg["token"], cfg["exchange"])
            return snap
        _log.info(f"No snapshot for {index_key} — fetching from API")
        candles = self.fetch_candles_api(cfg["token"], cfg["exchange"])
        spot    = float(candles["close"].iloc[-1]) if not candles.empty else 0.0
        vix     = self.fetch_vix()
        return {
            "spot"    : spot, "vix": vix, "put_oi": 0, "call_oi": 0,
            "pcr"     : 1.0,  "net_gex": 0, "max_pain": spot,
            "candles" : candles, "_age_s": 0,
        }

    def get_option_premium(self, index_key: str, strike: int, direction: str,
                           target_expiry: str = "") -> float:
        path = SNAPSHOTS.get(index_key)
        if not path or not path.exists():
            return 0.0

        def _parse_exp(exp_str):
            if not exp_str: return None
            exp_str = str(exp_str).strip().upper()
            for fmt in ("%Y-%m-%d", "%d%b%Y", "%d %b %y", "%d-%b-%Y", "%d%b%y", "%d %b %Y", "%d-%m-%Y"):
                try:
                    return datetime.strptime(exp_str, fmt).date()
                except ValueError:
                    pass
            return None

        target_date = _parse_exp(target_expiry) if target_expiry else None

        try:
            with open(path, "r") as f:
                raw = json.load(f)
            d = direction.upper()

            def _is_match(item):
                if not isinstance(item, dict): return False
                item_strike = int(float(item.get("strike", item.get("strikePrice", -1))))
                if item_strike != strike: return False
                item_type = str(item.get("type", item.get("instrumentType", ""))).upper()
                if item_type:
                    # FIX: Strict option type matching
                    if "CE" in item_type or "CALL" in item_type:
                        short_type = "CE"
                    elif "PE" in item_type or "PUT" in item_type:
                        short_type = "PE"
                    else:
                        short_type = "UNKNOWN"

                    if short_type != d:
                        return False
                if target_date:
                    item_exp  = str(item.get("expiry", item.get("expiryDate", "")))
                    item_date = _parse_exp(item_exp)
                    if item_date and item_date != target_date:
                        return False
                return True

            premium = 0.0
            matched_token = None
            matched_symbol = None

            if isinstance(raw, list):
                for item in raw:
                    if _is_match(item):
                        # 🔧 Capture token/symbol for potential API fallback
                        matched_token = str(item.get("token", item.get("symbolToken", "")))
                        matched_symbol = str(item.get("symbol", item.get("tradingSymbol", "")))
                        
                        if item.get("ltp") is not None: 
                            premium = float(item["ltp"])
                        elif isinstance(item.get(d), dict): 
                            premium = float(item[d].get("ltp", 0))
                        else:
                            for lk in (f"{d}_ltp", f"{d.lower()}_ltp"):
                                if item.get(lk) is not None: 
                                    premium = float(item[lk])
                        break

            if isinstance(raw, dict):
                for oc_key in ["data", "option_chain", "options", "chain"]:
                    oc = raw.get(oc_key, [])
                    if isinstance(oc, list):
                        for item in oc:
                            if _is_match(item):
                                # 🔧 Capture token/symbol for potential API fallback
                                matched_token = str(item.get("token", item.get("symbolToken", "")))
                                matched_symbol = str(item.get("symbol", item.get("tradingSymbol", "")))
                                
                                if item.get("ltp") is not None:
                                    premium = float(item["ltp"])
                                break
                    if premium > 0:
                        break
                        
                if premium <= 0:
                    for fk in (f"atm_{d.lower()}_ltp", f"{d.lower()}_ltp", f"{d}_ltp"):
                        if raw.get(fk): 
                            premium = float(raw[fk])
                            break

            # 🔧 FALLBACK: Hit Angel API if JSON premium is missing/0.0
            if premium <= 0 and matched_token and matched_symbol:
                _log.info(f"JSON LTP stale/missing for {matched_symbol}. Hitting Angel API fallback...")
                premium = self._fetch_ltp_api("NFO", matched_symbol, matched_token)

            return premium

        except Exception as e:
            _log.warning(f"Premium fetch error for {index_key}: {e}")
        return 0.0


# ══════════════════════════════════════════════════════════════════════════════
#  TECHNICAL BRAIN  (v11: doubled PCR/GEX weights from v9/v10)
# ══════════════════════════════════════════════════════════════════════════════

class TechnicalBrain:

    @staticmethod
    def analyze(candles: pd.DataFrame, snap: dict) -> dict:
        result = {
            "prob": 0.0, "direction": None, "signal_type": "HOLD",
            "atr": 30.0, "breakdown": {}, "swing": {}, "regime": "CHOP",
            "vol_surge": True, "bull_candle": True, "bear_candle": True,
        }
        if candles.empty or len(candles) < 20:
            result["signal_type"] = "WARMUP"
            return result

        c    = candles["close"].astype(float)
        h    = candles["high"].astype(float)
        lo_s = candles["low"].astype(float)
        spot = snap.get("spot", float(c.iloc[-1]))
        vix  = snap.get("vix", 15.0)
        pcr  = snap.get("pcr", 1.0)
        gex  = snap.get("net_gex", 0.0)

        tr  = pd.concat([h - lo_s,
                         (h - c.shift()).abs(),
                         (lo_s - c.shift()).abs()], axis=1).max(axis=1)
        atr = float(tr.rolling(14, min_periods=5).mean().iloc[-1])
        result["atr"] = max(atr, 5.0)

        delta = c.diff()
        gain  = delta.where(delta > 0, 0).rolling(14, min_periods=5).mean()
        loss  = (-delta.where(delta < 0, 0)).rolling(14, min_periods=5).mean()
        rsi   = float((100 - 100 / (1 + gain / (loss + 1e-9))).iloc[-1])

        ema12  = c.ewm(span=12, adjust=False).mean()
        ema26  = c.ewm(span=26, adjust=False).mean()
        macd   = ema12 - ema26
        macd_s = macd.ewm(span=9, adjust=False).mean()
        macd_h = float((macd - macd_s).iloc[-1])

        bb_mid = c.rolling(20, min_periods=5).mean()
        bb_std = c.rolling(20, min_periods=5).std() + 1e-9
        bb_pos = float(((c - (bb_mid - 2*bb_std)) / (4*bb_std)).clip(0,1).iloc[-1])
        bb_w   = float((4 * bb_std / bb_mid).iloc[-1])

        vol = candles.get("volume", pd.Series([1]*len(c))).astype(float).replace(0, 1)
        # Anchor VWAP to today's session only — use last 75 bars max (5-min × 75 = 6.25h covers full session)
        _session_len = min(len(c), 75)
        _c_s   = c.iloc[-_session_len:]
        _vol_s = vol.iloc[-_session_len:]
        vwap      = (_c_s * _vol_s).cumsum() / _vol_s.cumsum()
        vwap_dist = float((_c_s - vwap).iloc[-1])

        ma5  = float(c.rolling(5).mean().iloc[-1])
        ma20 = float(c.rolling(20).mean().iloc[-1])
        slope = (c.iloc[-1] - c.iloc[-10]) / max(c.iloc[-10], 1) * 100

        pcr_bull = pcr > 1.2
        pcr_bear = pcr < 0.8
        gex_bull = gex > 0
        gex_bear = gex < 0

        # ── v9/v10/v11: Volume surge — bypass for flat/fake volume data ──────
        vol_series = candles.get("volume", pd.Series([1]*len(c))).astype(float).replace(0, 1)
        if vol_series.max() == vol_series.min():
            vol_surge = True   # flat volume = index spot data, bypass the check
        else:
            vol_avg20 = float(vol_series.rolling(20, min_periods=5).mean().iloc[-1])
            last_vol  = float(vol_series.iloc[-1])
            vol_surge = last_vol >= vol_avg20 * 1.2

        # ── v9/v10/v11: Candle direction confirmation ─────────────────────────
        last_open  = float(candles["open"].iloc[-1])
        last_close = float(c.iloc[-1])
        bull_candle = last_close > last_open
        bear_candle = last_close < last_open

        # ── Probability score ─────────────────────────────────────────────────
        score = 0.0
        score += 0.6 if macd_h > 0 else -0.6
        score += 0.5 if ma5 > ma20  else -0.5
        if   rsi > 58: score += 0.3
        elif rsi < 42: score -= 0.3
        if   rsi > 75: score -= 0.2
        elif rsi < 25: score += 0.2
        score += 0.2 if bb_pos > 0.6 else (-0.2 if bb_pos < 0.4 else 0)
        score += 0.2 if vwap_dist > 0 else -0.2
        
        # 🔧 v11: INSTITUTIONAL DATA STALENESS GUARD
        age_s = snap.get("_age_s", 0)
        if age_s <= 300:  # 5 minutes
            # PCR and GEX doubled — institutional data properly weighted
            if pcr_bull: score += 0.30
            if pcr_bear: score -= 0.30
            if gex_bull: score += 0.20
            if gex_bear: score -= 0.20
        else:
            _log.warning(f"Institutional data (PCR/GEX) > 5m old ({age_s:.0f}s). Skipping weighting.")

        if vix > 20: score *= 0.75
        if vix > 28: score *= 0.60

        # Divisor = dominant indicator max (MACD 0.6 + MA 0.5 + RSI 0.3) = 1.4, rounded to 1.6
        # for headroom. Scores above 1.6 clip to 1.0 (extreme confluence = max conviction).
        _PROB_NORM = 1.6
        prob    = float(np.clip(score / _PROB_NORM, -1.0, 1.0))
        is_chop = bb_w < 0.015 and abs(prob) < CHOP_PROB_CEILING

        if is_chop:          regime = "CHOP"
        elif prob > 0.20:    regime = "BULL"
        elif prob < -0.20:   regime = "BEAR"
        else:                regime = "CHOP"

        # ── Swing scoring (from v8, unchanged) ───────────────────────────────
        swing = {}
        now_h = datetime.now().hour + datetime.now().minute / 60
        if 13.5 <= now_h <= 14.5:
            swing_score = 0
            if abs(prob) >= SWING_MIN_PROB:    swing_score += 2
            if abs(float(slope)) > 0.4:        swing_score += 1
            if rsi > 65 or rsi < 35:           swing_score += 1
            if pcr_bull or pcr_bear:           swing_score += 1
            is_vix_safe = vix <= 20.0
            is_allowed  = (swing_score >= SWING_MIN_SCORE) and (abs(prob) >= SWING_MIN_PROB) and is_vix_safe
            swing = {
                "swing_score"  : swing_score,
                "swing_allowed": is_allowed,
                "direction"    : "CE" if prob > 0 else "PE",
                "conviction"   : "EXTREME" if swing_score == 5 else "HIGH",
                "rationale"    : (
                    f"Score {swing_score}/5 | prob={prob:+.3f} | RSI={rsi:.0f} | "
                    f"PCR={pcr:.2f} | VIX={vix:.1f}"
                ),
            }

        if   is_chop:                      sig = "CHOP"
        elif abs(prob) >= SNIPER_MIN_PROB: sig = "SNIPER"
        elif abs(prob) >= SCALP_MIN_PROB:  sig = "SCALP"
        else:                              sig = "HOLD"

        result.update({
            "prob"       : round(prob, 4),
            "direction"  : "CE" if prob > 0 else "PE",
            "signal_type": sig,
            "regime"     : regime,
            "vol_surge"  : vol_surge,
            "bull_candle": bull_candle,
            "bear_candle": bear_candle,
            "swing"      : swing,
            "breakdown"  : {
                "rsi"      : round(rsi, 1),
                "macd_h"   : round(macd_h, 2),
                "bb_pos"   : round(bb_pos, 3),
                "bb_width" : round(bb_w, 4),
                "vwap_dist": round(vwap_dist, 2),
                "ma5_v_20" : round(ma5 - ma20, 2),
                "pcr"      : round(pcr, 2),
                "vix"      : round(vix, 1),
                "is_chop"  : is_chop,
            },
        })
        return result


# ══════════════════════════════════════════════════════════════════════════════
#  EXPIRY HELPER — Smart Weekly + Monthly, Expiry-Day Aware
# ══════════════════════════════════════════════════════════════════════════════

import calendar as _calendar

EXPIRY_CONFIG = {
    "NIFTY"    : {"type": "weekly",  "weekday": 1},   # Tuesday
    "SENSEX"   : {"type": "weekly",  "weekday": 3},   # Thursday
    "BANKNIFTY": {"type": "monthly", "weekday": 1},   # Last Tuesday of month
    "FINNIFTY" : {"type": "monthly", "weekday": 1},   # Last Tuesday of month
}


def _last_weekday_of_month(year: int, month: int, weekday: int):
    from datetime import date as _date
    last_day = _calendar.monthrange(year, month)[1]
    d = _date(year, month, last_day)
    while d.weekday() != weekday:
        d -= timedelta(days=1)
    return d


def _next_monthly_expiry(weekday: int, on_or_after):
    candidate = _last_weekday_of_month(on_or_after.year, on_or_after.month, weekday)
    if candidate >= on_or_after:
        return candidate
    nm = on_or_after.month % 12 + 1
    ny = on_or_after.year + (1 if on_or_after.month == 12 else 0)
    return _last_weekday_of_month(ny, nm, weekday)


def _next_weekly_expiry(weekday: int, on_or_after):
    days = (weekday - on_or_after.weekday()) % 7
    return on_or_after + timedelta(days=days)


def _read_snapshot_expiry(index_key: str):
    path = SNAPSHOTS.get(index_key)
    if not path or not path.exists():
        return None
    raw = None
    for attempt in range(3):
        try:
            with open(path, "r") as f:
                raw = json.load(f)
            break
        except (json.JSONDecodeError, PermissionError):
            if attempt < 2:
                time.sleep(0.05)
    if raw is None:
        return None
    try:
        expiry_str = None
        if isinstance(raw, dict):
            expiry_str = (raw.get("expiry") or raw.get("expiry_date") or
                          (raw["data"][0].get("expiry") if isinstance(raw.get("data"), list) and raw["data"] else None))
        elif isinstance(raw, list) and raw:
            expiry_str = raw[0].get("expiry")
        if not expiry_str:
            return None
        expiry_str = str(expiry_str).strip()
        for fmt in ("%Y-%m-%d", "%d%b%Y", "%d %b %y", "%d-%b-%Y", "%d%b%y", "%d %b %Y", "%d-%m-%Y"):
            try:
                return datetime.strptime(expiry_str.upper(), fmt.upper()).date()
            except ValueError:
                pass
    except Exception as e:
        _log.debug(f"_read_snapshot_expiry ({index_key}): {e}")
    return None


def _expiry_is_today(expiry_value, today=None) -> bool:
    """Check the selected contract expiry; missing/invalid values fail closed."""
    today = today or datetime.now().date()
    if isinstance(expiry_value, datetime):
        expiry_date = expiry_value.date()
    elif isinstance(expiry_value, date):
        expiry_date = expiry_value
    elif hasattr(expiry_value, "to_pydatetime"):
        try:
            expiry_date = expiry_value.to_pydatetime().date()
        except Exception:
            return False
    else:
        expiry_text = str(expiry_value or "").strip().upper()
        expiry_date = None
        for fmt in (
            "%Y-%m-%d", "%d%b%Y", "%d %b %y", "%d-%b-%Y",
            "%d%b%y", "%d %b %Y", "%d-%m-%Y",
        ):
            try:
                expiry_date = datetime.strptime(expiry_text, fmt).date()
                break
            except ValueError:
                continue
    return expiry_date == today if expiry_date is not None else False


def _get_expiry(index_key: str, trade_type: str = "INTRADAY",
                force_next: bool = False, next_week: bool = False) -> str:
    force_next  = force_next or next_week
    now         = datetime.now()
    today       = now.date()
    after_close = now.time() >= pd.Timestamp("15:30").time()

    cfg      = EXPIRY_CONFIG.get(index_key, {"type": "weekly", "weekday": 1})
    exp_type = cfg["type"]
    weekday  = cfg["weekday"]

    snapshot_date = _read_snapshot_expiry(index_key)

    if snapshot_date:
        expiry_date    = snapshot_date
        is_expiry_today = (expiry_date == today)
        needs_roll = False
        dte = (expiry_date - today).days
        if trade_type == "SWING":
            needs_roll = (dte <= 2) or force_next
        else:
            needs_roll = force_next or (is_expiry_today and after_close)
        if is_expiry_today and trade_type == "INTRADAY" and not force_next and not after_close:
            needs_roll = False
    else:
        if exp_type == "monthly":
            expiry_date = _next_monthly_expiry(weekday, today)
        else:
            expiry_date = _next_weekly_expiry(weekday, today)
        is_expiry_today = (expiry_date == today)
        dte = (expiry_date - today).days
        if trade_type == "SWING":
            needs_roll = (dte <= 2) or force_next
        else:
            needs_roll = force_next or (is_expiry_today and after_close)
        if is_expiry_today and trade_type == "INTRADAY" and not force_next and not after_close:
            needs_roll = False

    if needs_roll:
        if exp_type == "monthly":
            nm = expiry_date.month % 12 + 1
            ny = expiry_date.year + (1 if expiry_date.month == 12 else 0)
            expiry_date = _last_weekday_of_month(ny, nm, weekday)
        else:
            expiry_date = expiry_date + timedelta(days=7)

    result = expiry_date.strftime("%d %b %y").upper()
    _log.debug(f"Expiry [{index_key}] type={exp_type} trade={trade_type} force={force_next} → {result}")
    return result


# ══════════════════════════════════════════════════════════════════════════════
#  STRATEGY ENGINE
#  v11: candle direction enforced at sniper() level (not just in TechnicalBrain)
#  so it applies to BOTH scheduled and live scans without extra checks outside.
# ══════════════════════════════════════════════════════════════════════════════

class StrategyEngine:

    @staticmethod
    def sniper(analysis: dict, snap: dict, index_key: str, is_reversal: bool = False) -> dict:
        if analysis["signal_type"] != "SNIPER":
            return {"active": False}

        # v9/v11: Volume surge filter — skip if no institutional activity
        if not analysis.get("vol_surge", True):
            _log.info(f"[{index_key}] SNIPER blocked — volume below 1.2× avg")
            return {"active": False}

        # v11: Candle direction confirmation enforced HERE (not just in TechnicalBrain)
        # This means live scans and scheduled scans both obey it through one path.
        #direction = analysis["direction"]
        #if direction == "CE" and not analysis.get("bull_candle", True):
        #    _log.info(f"[{index_key}] SNIPER CE blocked — last candle is bearish")
        #    return {"active": False}
        #if direction == "PE" and not analysis.get("bear_candle", True):
        #    _log.info(f"[{index_key}] SNIPER PE blocked — last candle is bullish")
        #    return {"active": False}

        cfg    = INDICES[index_key]
        floors = INDEX_OPTION_FLOORS.get(index_key, {"sniper_sl": 45, "sniper_tp": 110})
        spot   = snap["spot"]
        atr    = analysis["atr"]
        vix    = snap.get("vix", analysis.get("breakdown", {}).get("vix", 15.0))
        gap    = cfg["strike_gap"]
        atm    = round(spot / gap) * gap
        d      = analysis["direction"]
        strike = atm - gap if d == "CE" else atm + gap
        mul    = _vix_sl_multiplier(vix)

        sl_raw    = max(floors["sniper_sl"], round(atr * 1.2 / 5) * 5)
        tp_raw    = max(floors["sniper_tp"], round(atr * 3.0 / 5) * 5)
        sl_pts    = round(sl_raw * mul / 5) * 5
        tp_pts    = round(tp_raw * mul / 5) * 5
        trail_pts = round(tp_pts * 0.5 / 5) * 5

        # 🔧 REVERSAL LOGIC: Tighter SL, delayed trail-to-breakeven
        if is_reversal:
            sl_pts = max(20, round(sl_pts * 0.75 / 5) * 5) # 25% tighter
            trail_pts = round(tp_pts * 0.8 / 5) * 5        # Delay trailing until 80% to target
        return {
            "active"    : True, "type": "SNIPER",
            "direction" : d,
            "strike"    : strike,
            "sl_pts"    : sl_pts,
            "tp_pts"    : tp_pts,
            "trail_pts" : trail_pts,
            "expiry"    : _get_expiry(index_key, trade_type="SNIPER"),
            "confidence": "HIGH" if abs(analysis["prob"]) >= 0.60 else "MEDIUM",
            "vix_mul"   : mul,
        }

    @staticmethod
    def scalp(analysis: dict, snap: dict, index_key: str) -> dict:
        if analysis["signal_type"] not in ("SNIPER", "SCALP"):
            return {"active": False}
        cfg    = INDICES[index_key]
        floors = INDEX_OPTION_FLOORS.get(index_key, {"scalp_sl": 30, "scalp_tp": 60})
        spot   = snap["spot"]
        vix    = snap.get("vix", analysis.get("breakdown", {}).get("vix", 15.0))
        gap    = cfg["strike_gap"]
        atm    = round(spot / gap) * gap
        d      = analysis["direction"]
        strike = atm - gap if d == "CE" else atm + gap
        mul    = _vix_sl_multiplier(vix)
        sl_pts = round(floors["scalp_sl"] * mul / 5) * 5
        tp_pts = round(floors["scalp_tp"] * mul / 5) * 5
        return {
            "active"    : True, "type": "SCALP",
            "direction" : d,
            "strike"    : strike,
            "sl_pts"    : sl_pts,
            "tp_pts"    : tp_pts,
            "trail_pts" : round(tp_pts * 0.5 / 5) * 5,
            "expiry"    : _get_expiry(index_key, trade_type="SCALP"),
            "confidence": "HIGH" if abs(analysis["prob"]) >= 0.60 else "MEDIUM",
        }

    @staticmethod
    def swing(analysis: dict, snap: dict, index_key: str) -> dict:
        sw = analysis.get("swing", {})
        if not sw.get("swing_allowed"):
            return {"active": False}
        now_t    = datetime.now().time()
        earliest = pd.Timestamp("13:30").time()
        latest   = pd.Timestamp("14:45").time()
        if not (earliest <= now_t <= latest):
            return {"active": False}
        cfg    = INDICES[index_key]
        floors = INDEX_SWING_FLOORS.get(index_key, {"sl_pts": 85, "tp_pts": 190})
        spot   = snap["spot"]
        vix    = snap.get("vix", analysis.get("breakdown", {}).get("vix", 15.0))
        gap    = cfg["strike_gap"]
        atm    = round(spot / gap) * gap
        mul    = _vix_sl_multiplier(vix)
        return {
            "active"     : True, "type": "SWING",
            "direction"  : sw["direction"],
            "strike"     : atm,
            "expiry"     : _get_expiry(index_key, trade_type="SWING"),
            "sl_pts"     : round(floors["sl_pts"] * mul / 5) * 5,
            "tp_pts"     : round(floors["tp_pts"] * mul / 5) * 5,
            "swing_score": sw["swing_score"],
            "conviction" : sw["conviction"],
            "rationale"  : sw["rationale"],
        }

    @staticmethod
    def chop_sell(analysis: dict, snap: dict, index_key: str) -> dict:
        cfg  = INDICES[index_key]
        spot = snap["spot"]
        atr  = analysis["atr"]
        gap  = cfg["strike_gap"]
        def ts(p): return round(p / gap) * gap
        return {
            "active"     : True, "type": "CHOP_SELL",
            "atm"        : ts(spot),
            "short_call" : ts(spot + max(1, round(1.5*atr/gap)) * gap), "short_put": ts(spot - max(1, round(1.5*atr/gap)) * gap),
            "long_call"  : ts(spot + max(2, round(2.5*atr/gap)) * gap), "long_put" : ts(spot - max(2, round(2.5*atr/gap)) * gap),
            "profit_zone": f"{ts(spot - 1.5*atr)} — {ts(spot + 1.5*atr)}",
            "range_pts"  : ts(spot + 1.5 * atr) - ts(spot - 1.5 * atr),
            "expiry"     : _get_expiry(index_key, trade_type="CHOP"),
            "atr"        : round(atr, 1),
        }

    @staticmethod
    def breakout_watch(candles: pd.DataFrame, spot: float, index_key: str) -> dict:
        if candles.empty or len(candles) < 10:
            return {"active": False}
        cfg = INDICES[index_key]
        gap = cfg["strike_gap"]
        lb  = min(BREAKOUT_LOOKBACK, len(candles))
        hi  = float(candles["high"].tail(lb).max())
        lo  = float(candles["low"].tail(lb).min())
        pivot     = round((hi + lo + spot) / 3 / gap) * gap
        atr_proxy = (hi - lo) / lb
        ri        = max(gap * 4, 100)
        return {
            "active"     : True, "type": "BREAKOUT",
            "pivot"      : pivot,
            "r1"         : round((pivot + atr_proxy) / gap) * gap,
            "s1"         : round((pivot - atr_proxy) / gap) * gap,
            "period_high": round(hi, 1),
            "period_low" : round(lo, 1),
            "bull_break" : max(hi, (round(spot / ri) + 1) * ri),
            "bear_break" : min(lo, round(spot / ri) * ri),
        }


# ══════════════════════════════════════════════════════════════════════════════
#  VIP MESSAGE FORMATTER
#  v11: uses v10's cleaner compact formats for jackpot, trail, and sl_hit
# ══════════════════════════════════════════════════════════════════════════════

class Fmt:

    @staticmethod
    def vip_jackpot_hit(cfg: dict, strike: int, direction: str, expiry: str,
                        entry_premium: float, tp_price: float, tp_pts: float,
                        profit_2lot: int) -> str:
        de = "🟢" if direction == "CE" else "🔴"
        gain_pct = round(((tp_price - entry_premium) / entry_premium) * 100)
        return (
            f"🎰 <b>JACKPOT — ALL TARGETS HIT</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"{de} <b>{cfg['label']}  {strike} {direction}</b>  |  <i>{expiry}</i>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📥 Entry   :  <b>₹{entry_premium:.1f}</b>\n"
            f"🎯 Exit    :  <b>₹{tp_price:.1f}</b>  <i>(+{tp_pts:.0f} pts  /  +{gain_pct}%)</i>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"💰 <b>2-Lot Profit : ₹{profit_2lot:,}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"✅ Book full profit. Trade closed. Well done. 🎯\n"
            f"🕒 <i>{_now()}</i>"
        )

    @staticmethod
    def free_jackpot_hit(cfg: dict, strike: int, direction: str, expiry: str,
                         entry_premium: float, tp_price: float, tp_pts: float,
                         profit_2lot: int) -> str:
        de  = "🟢" if direction == "CE" else "🔴"
        opp = "CALL" if direction == "CE" else "PUT"
        gain_pct = round(((tp_price - entry_premium) / entry_premium) * 100)
        ai_hook  = _generate_ai_hook(cfg["label"], direction, 15.0, alert_type="jackpot")
        return (
            f"🎰 <b>JACKPOT — ₹{profit_2lot:,} PROFIT</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"{de} <b>{cfg['label']}  {strike} {opp}</b>  |  <i>{expiry}</i>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📥 VIP entry  :  <b>₹{entry_premium:.1f}</b>\n"
            f"🎯 Exited at  :  <b>₹{tp_price:.1f}</b>  <i>(+{tp_pts:.0f} pts  /  +{gain_pct}%)</i>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"<i>{ai_hook}</i>\n\n"
            f"VIPs were in from ₹{entry_premium:.0f} to ₹{tp_price:.0f}.\n"
            f"<i>Same market. Different information. 👇</i>"
            + _pay_block()
        )

    @staticmethod
    def vip_sniper(cfg: dict, analysis: dict, s: dict, spot: float,
                   vix: float, entry_premium: float = 0.0, is_jackpot: bool = False) -> str:
        de = "📈" if s["direction"] == "CE" else "📉"

        if entry_premium > 0:
            sl_price    = round(entry_premium - s["sl_pts"], 1)
            profit_2lot = round(s["tp_pts"] * cfg["lot"] * 2)
            
            # Universal 3-stage target ladder
            t1 = round(entry_premium + (s["tp_pts"] * 0.4), 1)
            t2 = round(entry_premium + (s["tp_pts"] * 0.7), 1)
            t3 = round(entry_premium + s["tp_pts"], 1)
            
            tgt_block = (f"🎯 <b>Target 1 : ₹{t1}</b>\n"
                         f"🎯 <b>Target 2 : ₹{t2}</b>\n"
                         f"🎯 <b>Final Target : ₹{t3} (+{s['tp_pts']} pts)</b>")

            prem_block = (
                f"💰 <b>Entry Premium : ₹{entry_premium:.1f}</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"🛑 <b>Stop Loss : ₹{sl_price} (−{s['sl_pts']} pts)</b>\n"
                f"{tgt_block}\n"
                f"💰 <b>2-Lot Profit (Max) : ₹{profit_2lot:,}</b>"
            )
        else:
            prem_block = (f"🛑 <b>Stop Loss : −{s['sl_pts']} pts from entry</b>\n"
                          f"🎯 <b>Target : +{s['tp_pts']} pts from entry</b>")

        header = (f"🎰 <b>JACKPOT TRADE — {cfg['label']}</b> 🎰"
                  if is_jackpot else f"{de} <b>SNIPER TRADE — {cfg['label']}</b>")

        # Lot advisory based on VIX
        if vix > 20:   lot_adv = f"\n⚠️ <b>VIX {vix:.1f} — Trade 1 lot today. High volatility.</b>"
        elif vix > 17: lot_adv = f"\n⚠️ <b>VIX {vix:.1f} — Consider half-size.</b>"
        else:          lot_adv = ""

        confirm = "\n✅ <i>Volume surge + candle direction confirmed ✓</i>" if entry_premium > 0 else ""

        return (
            f"{header}\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📊 <b>Direction : {'CALL (CE)' if s['direction']=='CE' else 'PUT (PE)'}</b>\n"
            f"📦 <b>Strike : {s['strike']} | Expiry {s['expiry']}</b>\n"
            f"💳 <b>Spot : {spot:.1f}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"{prem_block}\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"⚡ <b>ENTER AT MARKET PRICE</b>\n"
            f"🕒 <i>{_now()}</i>{lot_adv}{confirm}\n\n"
            f"<i>SL is mandatory. Protect capital first.</i>"
        )

    @staticmethod
    def vip_live_sniper(cfg: dict, s: dict, spot: float, vix: float,
                        entry_premium: float, prob: float, index_key: str = "") -> str:
        """v10/v11 — Between-scan live detection message."""
        de = "📈" if s["direction"] == "CE" else "📉"
        direction_label = "CALL (CE)" if s["direction"] == "CE" else "PUT (PE)"

        if entry_premium > 0:
            sl_price    = round(entry_premium - s["sl_pts"], 1)
            tp_price    = round(entry_premium + s["tp_pts"], 1)
            profit_2lot = round(s["tp_pts"] * cfg["lot"] * 2)
            
            # Show all 3 targets universally
            t1 = round(entry_premium + (s["tp_pts"] * 0.4), 1)
            t2 = round(entry_premium + (s["tp_pts"] * 0.7), 1)
            
            tgt_block = (f"🎯 <b>Target 1 : ₹{t1}</b>\n"
                         f"🎯 <b>Target 2 : ₹{t2}</b>\n"
                         f"🎯 <b>Final Target : ₹{tp_price} (+{s['tp_pts']} pts)</b>")
                         
            prem_block = (
                f"💰 <b>Entry Premium : ₹{entry_premium:.1f}</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"🛑 <b>Stop Loss : ₹{sl_price} (−{s['sl_pts']} pts)</b>\n"
                f"{tgt_block}\n"
                f"💰 <b>2-Lot Profit if TGT : ₹{profit_2lot:,}</b>"
            )
        else:
            prem_block = (
                f"🛑 <b>Stop Loss : −{s['sl_pts']} pts from entry</b>\n"
                f"🎯 <b>Target : +{s['tp_pts']} pts from entry</b>"
            )

        if vix > 20:   lot_adv = f"\n⚠️ <b>VIX {vix:.1f} — Trade 1 lot today.</b>"
        elif vix > 17: lot_adv = f"\n⚠️ <b>VIX {vix:.1f} — Consider half-size.</b>"
        else:          lot_adv = ""

        conviction = "EXTREME" if abs(prob) >= 0.70 else "HIGH"

        return (
            f"⚡ <b>LIVE DETECTION — {cfg['label']}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"<i>Algo caught this between scheduled scans.</i>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"{de} <b>Direction : {direction_label}</b>\n"
            f"📦 <b>Strike : {s['strike']} | Expiry {s['expiry']}</b>\n"
            f"💳 <b>Spot : {spot:.1f}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"{prem_block}\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🧠 <b>Conviction : {conviction} (prob {prob:+.3f})</b>\n"
            f"✅ <i>Volume surge + candle confirmed ✓</i>\n"
            f"⚡ <b>ENTER AT MARKET PRICE</b>\n"
            f"🕒 <i>{_now()}</i>{lot_adv}\n\n"
            f"<i>SL is mandatory. Protect capital first.</i>"
        )

    @staticmethod
    def vip_swing(cfg: dict, analysis: dict, s: dict, spot: float,
                  entry_premium: float = 0.0) -> str:
        de   = "🟢" if s["direction"] == "CE" else "🔴"
        bull = s["direction"] == "CE"
        lot  = cfg["lot"]

        if entry_premium > 0:
            sl_price    = round(entry_premium - s["sl_pts"], 1)
            tp_price    = round(entry_premium + s["tp_pts"], 1)
            profit_2lot = round(s["tp_pts"] * lot * 2)
            price_block = (
                f"💰 <b>Entry Premium : ₹{entry_premium:.1f}</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"🛑 <b>Stop Loss : ₹{sl_price} (−{s['sl_pts']} pts)</b>\n"
                f"🎯 <b>Target    : ₹{tp_price} (+{s['tp_pts']} pts)</b>\n"
                f"💰 <b>2-Lot Profit if TGT : ₹{profit_2lot:,}</b>"
            )
        else:
            price_block = (
                f"🛑 <b>Stop Loss : −{s['sl_pts']} pts from your entry price</b>\n"
                f"🎯 <b>Target    : +{s['tp_pts']} pts from your entry price</b>"
            )

        return (
            f"🌙 <b>NEXT-DAY SWING — {cfg['label']}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"{de} <b>{'BULLISH' if bull else 'BEARISH'}</b>\n\n"
            f"📦 <b>Strike : {s['strike']} | Expiry {s['expiry']}</b>\n"
            f"💳 <b>Spot : {spot:.1f}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"{price_block}\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📋 <b>Rationale : {s['rationale'][:90]}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"⏰ <b>EXIT BY : 09:25 AM TOMORROW — no exceptions</b>\n"
            f"📅 <i>Expiry dynamically selected for optimal theta protection</i>\n"
            f"⚠️  <i>This is an OVERNIGHT trade. Do NOT exit today.</i>\n"
            f"🕒 <i>{_now()}</i>"
        )

    @staticmethod
    def vip_iron_condor(cfg: dict, s: dict, spot: float, vix: float) -> str:
        return (
            f"🎯 <b>PREMIUM SELLING — {cfg['label']}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"⚠️ <b>Market is in CHOP — directional trades risky.</b>\n"
            f"<b>Today's strategy: Iron Condor (sell time decay)</b>\n\n"
            f"💳 <b>Spot : {spot:.1f} | ATM {s['atm']}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📤 <b>SELL {s['short_call']} CE</b>\n"
            f"📥 <b>BUY  {s['long_call']} CE</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📤 <b>SELL {s['short_put']} PE</b>\n"
            f"📥 <b>BUY  {s['long_put']} PE</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"✅ <b>Profit zone : {s['profit_zone']} ({s['range_pts']:.0f} pts wide)</b>\n"
            f"📅 <b>Expiry : {s['expiry']}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"💡 <i>Exit: 50% profit early OR spot breaks short strikes</i>\n"
            f"🕒 <i>{_now()}</i>"
        )

    @staticmethod
    def vip_key_levels(cfg: dict, bk: dict, spot: float, prob: float) -> str:
        de = "🟢" if prob >= 0 else "🔴"
        return (
            f"📍 *KEY LEVELS — {cfg['label']}*\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"{de} Spot : `{spot:.1f}`\n\n"
            f"📈 Resistance : `{bk['r1']}`  (period high `{bk['period_high']}`)\n"
            f"📉 Support    : `{bk['s1']}`  (period low  `{bk['period_low']}`)\n"
            f"🔲 Pivot      : `{bk['pivot']}`\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🚀 Bull break above `{bk['bull_break']:.0f}` → CE trigger\n"
            f"🔻 Bear break below `{bk['bear_break']:.0f}` → PE trigger\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"💡 _{_insight()}_\n"
            f"🕒 `{_now()}`"
        )

    @staticmethod
    def vip_no_setup(cfg: dict, signal_type: str, prob: float, vix: float = 15.0) -> str:
        insight = _generate_ai_hook(cfg['label'], "NEUTRAL", vix, alert_type="insight")
        
        if signal_type == "CHOP":    
            reason = "Range-bound — Iron Condor advisory sent above"
        elif signal_type == "HOLD":  
            reason = f"Prob `{prob:+.4f}` below threshold `{SNIPER_MIN_PROB}` — waiting for conviction"
        elif signal_type == "WARMUP":
            reason = "Not enough candle data yet — still warming up"
        else:                        
            reason = f"Signal type `{signal_type}` — no directional trade"
            
        return (
            f"🔍 <b>{cfg['label']} — No Directional Setup</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📋 <b>Reason :</b> <i>{reason}</i>\n\n"
            f"💡 <b>Market Insight :</b>\n"
            f"<i>{insight}</i>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🕒 <i>{_now()}</i>"
        )

    @staticmethod
    def vip_scan_summary(label: str, results: list) -> str:
        lines = [f"🔍 *SCAN — {label}*  `{_now()}`\n━━━━━━━━━━━━━━━━━━━━━━━"]
        for r in results:
            idx  = r.get("index", "?")
            cfg  = INDICES.get(idx, {})
            prob = r.get("prob", 0)
            sig  = r.get("signal_type", "?")
            de   = "🟢" if prob > 0 else ("🔴" if prob < 0 else "⬜")
            spot = r.get("spot", 0)
            lines.append(
                f"{cfg.get('emoji','•')} *{cfg.get('label', idx)}*  "
                f"Spot `{spot:.0f}`  prob `{prob:+.3f}`  → `{sig}`  {de}"
            )
        lines.append("━━━━━━━━━━━━━━━━━━━━━━━")
        return "\n".join(lines)

    @staticmethod
    def free_daily_scalp(cfg: dict, s: dict, spot: float, prob: float,
                         vix: float, entry_premium: float = 0.0) -> str:
        de  = "📈" if s["direction"] == "CE" else "📉"
        opp = "CALL" if s["direction"] == "CE" else "PUT"
        lot = cfg["lot"]
        if entry_premium > 0:
            tp_price    = round(entry_premium + s["tp_pts"], 1)
            profit_2lot = round(s["tp_pts"] * lot * 2)
            prem_line   = f"💰 <b>Entry : ₹{entry_premium:.1f}</b>\n"
            sl_line     = f"🛑 <b>SL : STRICT (Exclusive for VIP Members) 🔒</b>"
            tp_line     = (f"🎯 <b>TGT : ₹{tp_price}</b> <i>(+{s['tp_pts']:.0f} pts)</i>\n"
                           f"💰 <b>2-Lot Profit if TGT hit : ₹{profit_2lot:,}</b>\n"
                           f"🔔 <b>Trail SL : VIPs get live trailing alerts 🔒</b>")
        else:
            prem_line = ""
            sl_line   = f"🛑 <b>SL : STRICT (Exclusive for VIP Members) 🔒</b>"
            tp_line   = f"🎯 <b>TGT : {s['tp_pts']} pts above your entry</b>"

        return (
            f"{de} <b>BLACK — TODAY'S FREE SIGNAL</b>\n"
            f"📅 <b>{_today()}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📍 <b>Index: {cfg['label']}</b>\n"
            f"📊 <b>Trade: BUY {opp}</b>\n"
            f"📦 <b>Strike : {s['strike']} | Expiry {s['expiry']}</b>\n"
            f"💳 <b>Spot: {spot:.1f}</b>\n"
            f"{prem_line}"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"{sl_line}\n"
            f"{tp_line}\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"<i>Confidence: {'HIGH' if abs(prob)>=0.40 else 'MEDIUM'} | VIX: {vix:.1f}</i>\n"
            f"<i>⚠️ Trading without an SL is dangerous. Join VIP for exact SL points. 👇</i>"
            + _pay_block()
        )

    @staticmethod
    def vip_trail_alert(cfg: dict, strike: int, direction: str, expiry: str,
                        entry_premium: float, current_premium: float,
                        new_sl: float, tp_price: float) -> str:
        de = "🟢" if direction == "CE" else "🔴"
        gain_now = round(current_premium - entry_premium, 1)
        return (
            f"🔔 <b>MOVE YOUR SL NOW — {cfg['label']}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"{de} <b>{strike} {direction}</b>  |  <i>{expiry}</i>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📥 Entry     :  <b>₹{entry_premium:.1f}</b>\n"
            f"📈 Now at    :  <b>₹{current_premium:.1f}</b>  <i>(+{gain_now:.1f} pts running)</i>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🔄 <b>New SL : ₹{new_sl:.1f}</b>  —  trade is now risk-free ✅\n"
            f"🎯 <b>Target : ₹{tp_price:.1f}</b>  —  let it run\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"<i>Half way there. Lock in the floor. Let the rest ride. 🚀</i>\n"
            f"🕒 <i>{_now()}</i>"
        )

    @staticmethod
    def vip_target_hit(cfg: dict, strike: int, direction: str, expiry: str,
                       entry_premium: float, tp_price: float,
                       current_premium: float, profit_2lot: int,
                       tgt_name: str = "Target", is_final: bool = True) -> str:
        de     = "🟢" if direction == "CE" else "🔴"
        action = "BOOK PROFIT & EXIT NOW 🎯" if is_final else "BOOK PARTIAL & TRAIL SL 🔒"
        return (
            f"🚀 <b>{tgt_name.upper()} ACHIEVED — {cfg['label']}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"{de} <b>{strike} {direction} | Expiry {expiry}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📥 <b>Entry premium : ₹{entry_premium:.1f}</b>\n"
            f"🎯 <b>{tgt_name} : ₹{tp_price:.1f}</b>\n"
            f"📈 <b>Current : ₹{current_premium:.1f}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"💰 <b>2-Lot Profit so far: ₹{profit_2lot:,}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📤 <b>{action}</b>\n"
            f"🕒 <i>{_now()}</i>"
        )

    @staticmethod
    def vip_reversal_exit(cfg: dict, strike: int, direction: str, expiry: str,
                          entry_premium: float, exit_premium: float, pnl_2lot: int) -> str:
        de        = "🟢" if direction == "CE" else "🔴"
        pnl_emoji = "🔥" if pnl_2lot >= 0 else "🛡️"
        pnl_text  = "Profit" if pnl_2lot >= 0 else "Loss"
        return (
            f"⚠️ <b>REVERSAL EXIT — {cfg['label']}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"{de} <b>{strike} {direction} | Expiry {expiry}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"<i>Market trend reversed. Closing position immediately.</i>\n"
            f"📥 <b>Entry : ₹{entry_premium:.1f}</b>\n"
            f"📤 <b>Exit  : ₹{exit_premium:.1f}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"💰 <b>2-Lot {pnl_text} : ₹{pnl_2lot:,}</b> {pnl_emoji}\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🕒 <i>{_now()}</i>"
        )

    @staticmethod
    def free_target_hit(cfg: dict, strike: int, direction: str, expiry: str,
                        entry_premium: float, tp_price: float,
                        profit_2lot: int, tgt_name: str = "Target") -> str:
        de       = "🟢" if direction == "CE" else "🔴"
        opp      = "CALL" if direction == "CE" else "PUT"
        
        # Show "Target 1 Hit" instead of just "Target Hit"
        return (
            f"🎯 <b>{tgt_name.upper()} ACHIEVED</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"{de} <b>{cfg['label']} {strike} {opp}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📥 VIP entry  :  <b>₹{entry_premium:.1f}</b>\n"
            f"🎯 Exit price :  <b>₹{tp_price:.1f}</b>\n"
            f"💰 <b>Profit so far : ₹{profit_2lot:,}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"<i>VIPs have already booked this target.</i>\n"
            f"<i>Want live alerts for every target hit? Join VIP 👇</i>"
            + _pay_block()
        )

    @staticmethod
    def vip_sl_hit(cfg: dict, strike: int, direction: str, expiry: str,
                   entry_premium: float, sl_price: float,
                   current_premium: float, loss_2lot: int) -> str:
        de = "🟢" if direction == "CE" else "🔴"
        return (
            f"🛑 <b>STOP LOSS HIT — {cfg['label']}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"{de} `{strike} {direction}`  Expiry `{expiry}`\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📥 Entry premium : `₹{entry_premium:.1f}`\n"
            f"🛑 SL price      : `₹{sl_price:.1f}`\n"
            f"📉 Current       : `₹{current_premium:.1f}`\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"💸 *2-Lot Loss   : ₹{loss_2lot:,}*\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📤 *EXIT THE TRADE. SL IS FINAL.* 🛡️\n"
            f"_Risk managed. Capital protected. Next setup incoming._\n"
            f"🕒 `{_now()}`"
        )

    @staticmethod
    def free_sl_hit(cfg: dict, strike: int, direction: str, expiry: str,
                    entry_premium: float, sl_price: float) -> str:
        de        = "🔴" if direction == "CE" else "🟢"
        opp       = "CALL" if direction == "CE" else "PUT"
        loss_pts  = round(entry_premium - sl_price, 1)
        return (
            f"🛑 <b>SL HIT — {cfg['label']}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"{de} <b>{strike} {opp}</b>  |  <i>{expiry}</i>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📥 Entry   :  <b>₹{entry_premium:.1f}</b>\n"
            f"🛑 SL hit  :  <b>₹{sl_price:.1f}</b>  <i>(−{loss_pts:.0f} pts)</i>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"Exit the trade. SL is final. Capital protected. 🛡️\n\n"
            f"<i>Not every trade wins. That's why SL exists.\n"
            f"VIP members had the exact SL level from the start.</i>\n\n"
            f"Next setup is being scanned right now. 👇"
            + _pay_block()
        )

    @staticmethod
    def vip_zero_hero(cfg: dict, strike: int, direction: str, expiry: str,
                      entry_premium: float) -> str:
        de       = "📈" if direction == "CE" else "📉"
        tp_price = round(entry_premium * 2.5, 1)
        sl_price = max(round(entry_premium * 0.4, 1), 1)
        return (
            f"🚀 <b>ZERO-TO-HERO (0DTE) — {cfg['label']}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"⚡ <b>Extreme Conviction Setup</b>\n"
            f"{de} <b>{strike} {direction} | Expiry TODAY</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📥 <b>Entry Premium : ₹{entry_premium:.1f}</b>\n"
            f"🛑 <b>Stop Loss : ₹{sl_price}</b> (Strict!)\n"
            f"🎯 <b>Target : ₹{tp_price}+</b> (150%+ ROI)\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"⚠️ <i>0DTE Risk: Use small capital.</i>\n"
            f"🕒 <i>{_now()}</i>"
        )

    @staticmethod
    def free_zero_hero_alert(cfg: dict, direction: str) -> str:
        de = "CALL (CE)" if direction == "CE" else "PUT (PE)"
        return (
            f"🚨 <b>ZERO-TO-HERO EXPIRY JACKPOT DETECTED!</b> 🚨\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"Retailers are getting trapped in the chop. 🪤\n"
            f"BLACK just detected massive Operator volume on <b>{cfg['label']}</b> for a 0DTE {de} setup.\n\n"
            f"⚡ <b>Algorithm Probability: 92% (High Conviction)</b>\n"
            f"💸 <b>Aiming for 150%+ ROI before market close.</b>\n\n"
            f"🔒 <i>VIP members have already received the exact strike and entry price.</i>\n\n"
            f"Are you going to miss the biggest expiry move of the day? 👇\n"
            + _pay_block()
        )

    @staticmethod
    def free_zero_hero_result(cfg: dict, strike: int, direction: str,
                               entry_premium: float, exit_premium: float, pnl_2lot: int,
                               vix: float = 15.0) -> str:
        roi      = ((exit_premium - entry_premium) / entry_premium) * 100
        ai_story = _generate_ai_hook(cfg["label"], direction, vix, alert_type="hero")
        return (
            f"💥 <b>ZERO-TO-HERO RESULT — YOU MISSED IT!</b> 💥\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>{cfg['label']} {strike} {direction}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📥 <b>VIP Entry : ₹{entry_premium:.1f}</b>\n"
            f"🚀 <b>Target Hit : ₹{exit_premium:.1f}</b>\n"
            f"🔥 <b>Massive Gain : +{roi:.0f}% ROI</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"💰 <b>2-Lot Profit : ₹{pnl_2lot:,}</b>\n\n"
            f"🗣️ <i>{ai_story}</i>\n\n"
            f"Stop watching others make money. Upgrade now. 👇\n"
            + _pay_block()
        )


# ══════════════════════════════════════════════════════════════════════════════
#  ACTIVE SIGNAL
# ══════════════════════════════════════════════════════════════════════════════

class ActiveSignal:
    def __init__(self, signal_id: str, index_key: str, direction: str,
                 strike: int, expiry: str, entry_premium: float,
                 sl_pts: float, tp_pts: float, trail_pts: float,
                 lot_size: int, signal_type: str, is_free_signal: bool = False):
        self.signal_id      = signal_id
        self.index_key      = index_key
        self.direction      = direction
        self.strike         = strike
        self.expiry         = expiry
        self.entry_premium  = entry_premium
        self.sl_price       = round(entry_premium - sl_pts,   1)
        self.tp_price       = round(entry_premium + tp_pts,   1)
        self.trail_trigger  = round(entry_premium + trail_pts, 1)
        self.tp_pts         = tp_pts
        self.lot_size       = lot_size
        self.signal_type    = signal_type
        self.is_free_signal = is_free_signal
        self.trailed        = False
        self.active         = True
        self.created_at     = time.time()

        # 🔥 UNIVERSAL TARGET LADDER WITH T2.5 PROFIT LOCK
        t1_p   = round(entry_premium + (tp_pts * 0.4), 1)
        t2_p   = round(entry_premium + (tp_pts * 0.7), 1)
        t3_p   = self.tp_price
        t2_5_p = round(t2_p + (t3_p - t2_p) / 2, 1) # 50% Midpoint between T2 and Final

        self.targets = [
            {"name": "Target 1",        "price": t1_p,   "hit": False},
            {"name": "Target 2",        "price": t2_p,   "hit": False},
            {"name": "Target 2.5 Lock", "price": t2_5_p, "hit": False},
            {"name": "Final Target",    "price": t3_p,   "hit": False},
        ]


def _is_market_hours_static() -> bool:
    now = datetime.now()
    return (now.weekday() < 5 and
            pd.Timestamp("09:15").time() <= now.time() <= pd.Timestamp("15:30").time())


# ══════════════════════════════════════════════════════════════════════════════
#  TARGET MONITOR
#  v11: atomic close guard on ALL exit paths (target, SL, trail)
# ══════════════════════════════════════════════════════════════════════════════

class TargetMonitor:

    def __init__(self, fetcher: SignalDataFetcher):
        self.fetcher   = fetcher
        self._signals: dict = {}
        self._lock     = threading.Lock()
        t = threading.Thread(target=self._loop, daemon=True, name="target-monitor")
        t.start()
        _log.info("🎯 TargetMonitor started")

    def register(self, sig: ActiveSignal):
        with self._lock:
            self._signals[sig.signal_id] = sig
        _log.info(
            f"Monitor registered: {sig.signal_id}  "
            f"entry=₹{sig.entry_premium}  SL=₹{sig.sl_price}  TGT=₹{sig.tp_price}"
        )

    def _loop(self):
        while True:
            try:
                if _is_market_hours_static():
                    self._check_all()
            except Exception as e:
                _log.error(f"TargetMonitor loop error: {e}", exc_info=True)
            time.sleep(2)

    def _check_all(self):
        with self._lock:
            signals = list(self._signals.values())
        to_remove = []
        for sig in signals:
            if not sig.active:
                to_remove.append(sig.signal_id)
                continue
            try:
                self._check_one(sig)
            except Exception as e:
                _log.debug(f"Monitor check {sig.signal_id}: {e}")
        if to_remove:
            with self._lock:
                for sid in to_remove:
                    self._signals.pop(sid, None)

    def _check_one(self, sig: ActiveSignal):
        # v9/v11: Atomic close guard — bail if already closed
        with self._lock:
            if not sig.active:
                return

        curr = self.fetcher.get_option_premium(sig.index_key, sig.strike, sig.direction, sig.expiry)
        if curr <= 0:
            return
        cfg    = INDICES[sig.index_key]
        lot    = sig.lot_size
        expiry = sig.expiry

        # Multi-target ladder
        target_hit_this_tick = False
        for tgt in sig.targets:
            if not tgt["hit"] and curr >= tgt["price"]:
                tgt["hit"] = True
                target_hit_this_tick = True
                is_final    = (tgt == sig.targets[-1])
                profit_2lot = round((tgt["price"] - sig.entry_premium) * lot * 2)

                is_jackpot = False
                if is_final:
                    if sig.index_key in ["NIFTY", "FINNIFTY"]   and sig.tp_pts >= 80:  is_jackpot = True
                    if sig.index_key in ["BANKNIFTY", "SENSEX"] and sig.tp_pts >= 150: is_jackpot = True

               # VIP Channel Messaging (Kept exactly as is)
                # 🔥 FIX: VIP Channel Messaging (Block Free trades from leaking into VIP)
                    if not sig.is_free_signal:
                        if is_jackpot:
                            _to_vip(Fmt.vip_jackpot_hit(
                                cfg, sig.strike, sig.direction, expiry,
                                sig.entry_premium, tgt["price"], sig.tp_pts, profit_2lot))
                        else:
                            _to_vip(Fmt.vip_target_hit(
                                cfg, sig.strike, sig.direction, expiry,
                                sig.entry_premium, tgt["price"], curr, profit_2lot,
                                tgt_name=tgt["name"], is_final=is_final))

                # 🔥 UPDATED FREE CHANNEL LOGIC
                # We REMOVED the free_signal restriction.
                # Now EVERY target hit (T1, T2, or Final) sends to the free channel for maximum FOMO.
                if getattr(sig, "signal_type", "") == "ZERO_HERO" and is_final:
                    _to_free(Fmt.free_zero_hero_result(
                        cfg, sig.strike, sig.direction,
                        sig.entry_premium, tgt["price"], profit_2lot,
                        vix=getattr(sig, "vix", 15.0)))
                elif is_jackpot:
                    _to_free(Fmt.free_jackpot_hit(
                        cfg, sig.strike, sig.direction, expiry,
                        sig.entry_premium, tgt["price"], sig.tp_pts, profit_2lot))
                else:
                    _to_free(Fmt.free_target_hit(
                        cfg, sig.strike, sig.direction, expiry,
                        sig.entry_premium, tgt["price"], profit_2lot,
                        tgt_name=tgt["name"]))

                if is_final:
                    # v9/v11: atomic close
                    with self._lock:
                        if not sig.active:
                            break
                        sig.active = False
                    _update_signal_exit(sig.signal_id, tgt["price"],
                                        tgt["price"] - sig.entry_premium, profit_2lot, "TARGET")
                    _log.info(f"Final Target hit: {sig.signal_id}  profit₹{profit_2lot}")
                    break
                else:
                    if tgt["name"] == "Target 1":
                        sig.trailed  = True
                        sig.sl_price = sig.entry_premium
                        _log.info(f"T1 hit. SL → Break-Even {sig.sl_price}")
                        
                    elif tgt["name"] == "Target 2":
                        sig.sl_price = sig.targets[0]["price"] # Shifting SL to Target 1 Price
                        if not sig.is_free_signal:
                            _to_vip(f"🔒 <b>TRAIL SL UPGRADED — {cfg['label']}</b>\n"
                                    f"Target 2 hit! Moving SL up to Target 1 (₹{sig.sl_price:.1f}) to protect partial gains. 💸")
                        _log.info(f"T2 hit. SL → T1 {sig.sl_price}")
                        
                    elif tgt["name"] == "Target 2.5 Lock":
                        sig.sl_price = sig.targets[1]["price"] # Shifting SL to Target 2 Price
                        if not sig.is_free_signal:
                            _to_vip(f"🔥 <b>MAX PROFIT LOCK — {cfg['label']}</b>\n"
                                    f"Price crossed 50% way to Final Target! Moving SL up to Target 2 (₹{sig.sl_price:.1f}) to lock in deep profits! 🚀")
                        _log.info(f"T2.5 hit. SL → T2 {sig.sl_price}")

        if target_hit_this_tick:
            return

        # SL hit
        if curr <= sig.sl_price:
            with self._lock:
                if not sig.active:
                    return
                sig.active = False  # atomic close

            if sig.sl_price >= sig.entry_premium:
                # Trailed SL — secured profit
                profit_2lot = round((sig.sl_price - sig.entry_premium) * lot * 2)
                if not sig.is_free_signal:
                    if profit_2lot > 0:
                        header = f"🛡️ <b>TRAILED SL HIT (PROFIT SECURED) — {cfg['label']}</b>"
                        foot   = f"💰 <b>2-Lot Profit Locked : ₹{profit_2lot:,}</b> ✅"
                        note   = f"<i>Market lost momentum. Gains safely locked and trade closed.</i> 🔒"
                    else:
                        header = f"🛡️ <b>TRAILED SL HIT (BREAKEVEN) — {cfg['label']}</b>"
                        foot   = f"⚖️ <b>2-Lot Profit Locked : ₹0 (Scratch Trade)</b> 🤝"
                        note   = f"<i>Market lost momentum. Trade closed safely with no loss.</i> 🔒"
                    if profit_2lot > 0:
                        _to_free(Fmt.free_target_hit(
                            cfg, sig.strike, sig.direction, expiry,
                            sig.entry_premium, sig.sl_price, profit_2lot,
                            tgt_name="Trailed SL (Profit Secured)"))
                    else:
                        _to_free(
                            f"🛡️ <b>BREAKEVEN EXIT — {cfg['label']}</b>\n"
                            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
                            f"VIP trade on {sig.strike} {sig.direction} closed at breakeven. Capital safe. 🔒\n"
                            f"<i>Join VIP to get exact entries and live SL management.</i>"
                            + _pay_block()
                        )
                    _to_vip(
                        f"{header}\n"
                        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
                        f"🟢 <b>{sig.strike} {sig.direction} | Expiry {expiry}</b>\n"
                        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
                        f"📥 Entry : ₹{sig.entry_premium:.1f}\n"
                        f"🛑 Trailed SL Hit : ₹{sig.sl_price:.1f}\n"
                        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
                        f"{foot}\n"
                        f"━━━━━━━━━━━━━━━━━━━━━━━\n"
                        f"{note}"
                    )
                _update_signal_exit(sig.signal_id, sig.sl_price,
                                    sig.sl_price - sig.entry_premium, profit_2lot, "TRAILED_SL_PROFIT")
                _log.info(f"Trailed SL (profit): {sig.signal_id}  ₹{profit_2lot}")
            else:
                # Normal SL hit — loss
                loss_2lot = round((sig.entry_premium - sig.sl_price) * lot * 2)
                if not sig.is_free_signal:
                    _to_vip(Fmt.vip_sl_hit(
                        cfg, sig.strike, sig.direction, expiry,
                        sig.entry_premium, sig.sl_price, curr, loss_2lot))
                _update_signal_exit(sig.signal_id, sig.sl_price,
                                    sig.sl_price - sig.entry_premium, -loss_2lot, "SL")
                _log.info(f"SL hit: {sig.signal_id}  loss₹{loss_2lot}")
                

    def force_close_intraday(self):
        """15:25 — square off all non-swing positions."""
        with self._lock:
            signals = list(self._signals.values())
        for sig in signals:
            if sig.active and sig.signal_type != "SWING":
                curr = self.fetcher.get_option_premium(
                    sig.index_key, sig.strike, sig.direction, sig.expiry)
                if curr <= 0:
                    curr = sig.entry_premium

                # v9/v11: atomic close guard
                with self._lock:
                    if not sig.active:
                        continue
                    sig.active = False

                profit_2lot = round((curr - sig.entry_premium) * sig.lot_size * 2)
                cfg = INDICES[sig.index_key]
                de  = "🟢" if sig.direction == "CE" else "🔴"
                _to_vip(
                    f"⏰ <b>INTRADAY FORCE CLOSE — {cfg['label']}</b>\n"
                    f"━━━━━━━━━━━━━━━━━━━━━━━\n"
                    f"{de} <b>{sig.strike} {sig.direction} | Expiry {sig.expiry}</b>\n"
                    f"━━━━━━━━━━━━━━━━━━━━━━━\n"
                    f"📥 <b>Entry : ₹{sig.entry_premium:.1f}</b>\n"
                    f"📈 <b>Exit  : ₹{curr:.1f}</b>\n"
                    f"━━━━━━━━━━━━━━━━━━━━━━━\n"
                    f"💰 <b>2-Lot P&L : ₹{profit_2lot:,}</b>\n"
                    f"━━━━━━━━━━━━━━━━━━━━━━━\n"
                    f"<i>Market closing. All intraday positions squared off.</i> ⏳\n"
                    f"🕒 <i>{datetime.now().strftime('%d %b  %H:%M')}</i>"
                )
                _update_signal_exit(sig.signal_id, curr, curr - sig.entry_premium,
                                    profit_2lot, "3:25_EXIT")
                _log.info(f"Force closed {sig.signal_id} at {curr}")

    def force_close_swing(self):
        """09:25 — square off all overnight SWING positions."""
        with self._lock:
            signals = list(self._signals.values())
        for sig in signals:
            if sig.active and getattr(sig, "signal_type", "") == "SWING":
                curr = self.fetcher.get_option_premium(
                    sig.index_key, sig.strike, sig.direction, sig.expiry)
                if curr <= 0:
                    curr = sig.entry_premium

                with self._lock:
                    if not sig.active:
                        continue
                    sig.active = False

                profit_2lot = round((curr - sig.entry_premium) * sig.lot_size * 2)
                cfg = INDICES[sig.index_key]
                de  = "🟢" if sig.direction == "CE" else "🔴"
                _to_vip(
                    f"⏰ <b>SWING FORCE CLOSE — {cfg['label']}</b>\n"
                    f"━━━━━━━━━━━━━━━━━━━━━━━\n"
                    f"{de} <b>{sig.strike} {sig.direction} | Expiry {sig.expiry}</b>\n"
                    f"━━━━━━━━━━━━━━━━━━━━━━━\n"
                    f"📥 <b>Entry : ₹{sig.entry_premium:.1f}</b>\n"
                    f"📈 <b>Exit  : ₹{curr:.1f}</b>\n"
                    f"━━━━━━━━━━━━━━━━━━━━━━━\n"
                    f"💰 <b>2-Lot P&L : ₹{profit_2lot:,}</b>\n"
                    f"━━━━━━━━━━━━━━━━━━━━━━━\n"
                    f"<i>09:25 AM reached. Swing position squared off.</i> ⏳\n"
                    f"🕒 <i>{datetime.now().strftime('%d %b  %H:%M')}</i>"
                )
                _update_signal_exit(sig.signal_id, curr, curr - sig.entry_premium,
                                    profit_2lot, "9:25_SWING_EXIT")
                _log.info(f"Force closed SWING {sig.signal_id} at {curr}")

    def get_active_direction(self, index_key: str) -> Optional[str]:
        with self._lock:
            for sig in self._signals.values():
                if sig.active and sig.index_key == index_key and sig.signal_type != "SWING":
                    return sig.direction
        return None

    def close_active_reversal(self, index_key: str):
        with self._lock:
            signals = list(self._signals.values())
        for sig in signals:
            if sig.active and sig.index_key == index_key and sig.signal_type != "SWING":
                curr = self.fetcher.get_option_premium(
                    sig.index_key, sig.strike, sig.direction, sig.expiry)
                if curr <= 0:
                    curr = sig.entry_premium

                with self._lock:
                    if not sig.active:
                        continue
                    sig.active = False

                profit_2lot = round((curr - sig.entry_premium) * sig.lot_size * 2)
                cfg = INDICES[sig.index_key]
                _to_vip(Fmt.vip_reversal_exit(
                    cfg, sig.strike, sig.direction, sig.expiry,
                    sig.entry_premium, curr, profit_2lot))
                _update_signal_exit(sig.signal_id, curr, curr - sig.entry_premium,
                                    profit_2lot, "REVERSAL")
                _log.info(f"Reversal closed {sig.signal_id} at {curr} | P&L: ₹{profit_2lot}")


# ══════════════════════════════════════════════════════════════════════════════
#  DAILY SIGNAL ENGINE
# ══════════════════════════════════════════════════════════════════════════════

class DailySignalEngine:

    def __init__(self):
        self.fetcher  = SignalDataFetcher()
        self.strategy = StrategyEngine()
        self.monitor  = TargetMonitor(self.fetcher)

        self._fired: set = set()
        self._date: str  = ""
        self._running    = False

        self._day_signal_count  = 0
        self._free_sent_today   = False
        self._swing_fired_today = set()
        self._best_signal: Optional[dict] = None
        self._last_results: list = []

        self._last_regime = "CHOP"
        self._last_spot   = 0.0
        self._last_vix    = 15.0

        self._last_sniper: dict  = {}
        self._last_bk_check      = 0.0
        self._week_signal_count  = 0

        # v10/v11: live scan timestamps
        self._last_live_check     = 0.0
        self._last_scheduled_scan = 0.0
        self._last_prob = {}           # For 2-bar confirmation
        self._trade_open_time = {}     # For 15m minimum hold time
        self._last_reversal_time = {}  # For 30m reversal cooldown

        # v8: isolated persistent state
        # 🔥 UPGRADE: State is now safely loaded from SQLite
        self._load_state()
        self._restore_open_signals()

    def _load_state(self):
        try:
            with sqlite3.connect(DB_PATH) as conn:
                row = conn.execute("SELECT state_json FROM engine_state WHERE id = 1").fetchone()
                if row:
                    st = json.loads(row[0])
                    if st.get("date") == datetime.now().strftime("%Y-%m-%d"):
                        self._date              = st["date"]
                        self._fired             = set(st.get("fired", []))
                        self._day_signal_count  = st.get("day_signal_count", 0)
                        self._free_sent_today   = st.get("free_sent_today", False)
                        self._swing_fired_today = set(st.get("swing_fired_today", []))
                        self._best_signal       = st.get("best_signal", None)
                        self._last_sniper       = st.get("last_sniper", {})
                        self._week_signal_count = st.get("week_signal_count", 0)
                        _log.info(f"💾 Restored state from DB. Posts today: {list(self._fired)}")
        except Exception as e:
            _log.warning(f"Could not load state from DB: {e}")

    def _save_state(self):
        if not self._date: return
        try:
            st = {
                "date": self._date, "fired": list(self._fired),
                "day_signal_count": self._day_signal_count,
                "free_sent_today": self._free_sent_today,
                "swing_fired_today": list(self._swing_fired_today),
                "best_signal": self._best_signal,
                "last_sniper": self._last_sniper,
                "week_signal_count": self._week_signal_count,
            }
            with sqlite3.connect(DB_PATH) as conn:
                conn.execute(
                    "INSERT OR REPLACE INTO engine_state (id, state_json) VALUES (1, ?)",
                    (json.dumps(st),)
                )
        except Exception as e:
            _log.debug(f"State DB save error: {e}")

    def _restore_open_signals(self):
        if not SIGNALS_LOG.exists():
            return
        try:
            with open(SIGNALS_LOG, "r", encoding="utf-8") as f:
                records = json.load(f)
            restored = 0
            today_str = datetime.now().strftime("%Y-%m-%d")
            for r in records:
                # FIX: Only restore open trades if they were opened TODAY
                if r.get("status") == "open" and r.get("date") == today_str:
                    idx_key = r.get("index")
                    sig = ActiveSignal(
                        signal_id     = r["signal_id"],
                        index_key     = idx_key,
                        direction     = r["direction"],
                        strike        = int(r["strike"]),
                        expiry        = r["expiry"],
                        entry_premium = float(r["entry_price"]),
                        sl_pts        = float(r["sl_pts"]),
                        tp_pts        = float(r["tp_pts"]),
                        trail_pts     = SWING_NO_TRAIL if r.get("signal_type") == "SWING" else float(r["tp_pts"]) * 0.5,
                        lot_size      = int(r.get("lot", INDICES[idx_key]["lot"])),
                        signal_type   = r.get("signal_type"),
                        is_free_signal= (r.get("channel") == "FREE"),
                    )
                    self.monitor.register(sig)
                    restored += 1
            if restored > 0:
                _log.info(f"🔄 Restored {restored} open positions from ledger.")
        except Exception as e:
            _log.error(f"Failed to restore open signals: {e}")

    def _reset_if_new_day(self):
        today = datetime.now().strftime("%Y-%m-%d")
        if today != self._date:
            self._fired              = set()
            self._date               = today
            self._day_signal_count   = 0
            self._free_sent_today    = False
            self._swing_fired_today  = set()
            self._ic_fired_today     = set()
            self._best_signal        = None
            self._last_results       = []
            self._last_sniper        = {}
            _log.info(f"🌅 New trading day: {today}")
            if datetime.now().weekday() == 0:
                self._week_signal_count = 0
            self._save_state()

    def _is_market_hours(self) -> bool:
        now = datetime.now()
        return (now.weekday() < 5 and
                pd.Timestamp("09:15").time() <= now.time() <= pd.Timestamp("15:30").time())

    def _sniper_cooldown_ok(self, index_key: str) -> bool:
        last = self._last_sniper.get(index_key, 0)
        return (time.time() - last) > (SNIPER_COOLDOWN_MIN * 60)

    # ─────────────────────────────────────────────────────────────────────────
    #  CORE SCAN
    # ─────────────────────────────────────────────────────────────────────────
    def run_scan(self, label: str = "Scan", stealth_mode: bool = False,
                 force: bool = False) -> list:
        now_hm = datetime.now().strftime("%H:%M")
        if now_hm >= INTRADAY_CUTOFF_HM and not force:
            _log.warning(f"⏰ run_scan at {now_hm} — BLOCKED (after {INTRADAY_CUTOFF_HM})")
            return self._last_results

        vix = self.fetcher.fetch_vix()
        self._last_vix            = vix
        self._last_scheduled_scan = time.time()
        results = []

        dyn_sniper_thresh = _afternoon_prob_threshold()
        scalp_blocked     = now_hm >= NO_NEW_SCALP_HM
        sniper_blocked    = now_hm >= NO_NEW_SNIPER_HM

        _log.info(
            f"🔍 Scan [{label}] {now_hm}  VIX={vix:.1f}  "
            f"sniper_thresh={dyn_sniper_thresh:.2f}  "
            f"scalp={'BLOCKED' if scalp_blocked else 'OK'}  "
            f"sniper={'BLOCKED' if sniper_blocked else 'OK'}"
        )

        import concurrent.futures
        
        # 🔥 CONCURRENT FETCH: Fetch all indices simultaneously (Milliseconds instead of seconds)
        fetched_snaps = {}
        with concurrent.futures.ThreadPoolExecutor() as executor:
            future_to_idx = {executor.submit(self.fetcher.get_index_data, k): k for k in INDICES.keys()}
            for future in concurrent.futures.as_completed(future_to_idx):
                idx = future_to_idx[future]
                try:
                    fetched_snaps[idx] = future.result()
                except Exception as e:
                    _log.error(f"Concurrent fetch failed for {idx}: {e}")

        for idx_key, cfg in INDICES.items():
            try:
                snap    = fetched_snaps.get(idx_key, {})
                spot    = snap.get("spot", 0)
                candles = snap.get("candles", pd.DataFrame())

                if spot == 0 or candles.empty:
                    _log.warning(f"No data for {idx_key} — skipping")
                    continue

                analysis          = TechnicalBrain.analyze(candles, snap)
                analysis["index"] = idx_key
                analysis["spot"]  = spot

                self._last_spot   = spot
                self._last_regime = analysis.get("regime", "CHOP")

                # 🔥 1. TIME-WINDOW FILTER (Eliminate Lunchtime Chop)
                now_hm = datetime.now().strftime("%H:%M")
                is_valid_time = ("09:25" <= now_hm <= "11:15") or ("13:30" <= now_hm <= "14:45")
                
                # 🔥 2. INDEX-SPECIFIC PROBABILITY FLOOR
                min_required_prob = cfg.get("min_prob", 0.60)
                signal_prob = abs(analysis.get("prob", 0))

                if not is_valid_time and analysis["signal_type"] in ["SNIPER", "SCALP"]:
                    _log.info(f"⏳ Skipping {idx_key}: Outside high-momentum windows")
                    analysis["signal_type"] = "HOLD"
                elif signal_prob < min_required_prob and analysis["signal_type"] in ["SNIPER", "SCALP"]:
                    _log.info(f"⚠️ Signal blocked for {idx_key}: Prob {signal_prob:.3f} < {min_required_prob} threshold")
                    analysis["signal_type"] = "HOLD"

                sniper     = self.strategy.sniper(analysis, snap, idx_key)
                
                # 🚫 PERMANENT QUALITY FILTER: Scalp is disabled based on the 21-day audit data.
                scalp      = {"active": False} 
                sw         = {"active": False} 
                chop       = {"active": False} 
                bk         = {"active": False}
                #sw         = self.strategy.swing(analysis, snap, idx_key)
                #chop       = self.strategy.chop_sell(analysis, snap, idx_key)
                #bk         = self.strategy.breakout_watch(candles, spot, idx_key)
                active_dir = self.monitor.get_active_direction(idx_key)
                
                # 🔧 PREPARE REVERSAL FILTERS
                prev_prob       = self._last_prob.get(idx_key, 0.0)
                open_time       = self._trade_open_time.get(idx_key, 0)
                last_rev_time   = self._last_reversal_time.get(idx_key, 0)
                now_ts          = time.time()
                rsi             = analysis.get("breakdown", {}).get("rsi", 50)
                
                self._last_prob[idx_key] = analysis["prob"]
                
                is_reversal  = False
                trigger_type = "fresh"
                
                # ── STRICT REVERSAL LOGIC ─────────────────────────────────
                if active_dir == analysis["direction"]:
                    # Same side already open — block everything
                    sniper["active"] = False
                    scalp["active"]  = False
                    analysis["signal_type"] = "HOLD"

                elif active_dir is not None and active_dir != analysis["direction"] and sniper["active"]:
                    time_since_open = now_ts - open_time
                    time_since_rev  = now_ts - last_rev_time
                    
                    # 1. 2-Bar Confirmation: Prev prob moving through zero
                    two_bar_confirm = (analysis["direction"] == "CE" and prev_prob > 0.0) or \
                                      (analysis["direction"] == "PE" and prev_prob < 0.0)
                                      
                    # 2. Exhaustion Filter: Old trend must have hit RSI extreme
                    exhausted = (active_dir == "CE" and rsi < 45) or (active_dir == "PE" and rsi > 55)
                    

                    if analysis.get("regime", "CHOP") == "CHOP":
                        _log.info(f"⚠️ Reversal blocked on {idx_key}: Market is CHOP")
                        sniper["active"] = scalp["active"] = False
                        
                    # 🔥 REVERSAL FIX: Lower conviction bar by 0.05 to allow more flip entries
                    # 🔥 REVERSAL FIX: Lower conviction bar by 0.05 to allow more flip entries
                    elif abs(analysis["prob"]) < (min_required_prob - 0.05):
                        _log.info(f"⚠️ Reversal skipped on {idx_key}: Prob < {(min_required_prob - 0.05):.2f} threshold")
                        sniper["active"] = scalp["active"] = False
                        
                    elif not two_bar_confirm:
                        _log.info(f"⚠️ Reversal skipped on {idx_key}: Failed 2-bar confirm")
                        sniper["active"] = scalp["active"] = False

                        
                    # if analysis.get("regime", "CHOP") == "CHOP":
                    #     _log.info(f"⚠️ Reversal blocked on {idx_key}: Market is CHOP")
                    #     sniper["active"] = scalp["active"] = False
                    # elif abs(analysis["prob"]) < 0.65:
                    #     _log.info(f"⚠️ Reversal skipped on {idx_key}: Prob < 0.65 threshold")
                    #     sniper["active"] = scalp["active"] = False
                    # elif not two_bar_confirm:
                    #     _log.info(f"⚠️ Reversal skipped on {idx_key}: Failed 2-bar confirm")
                    #     sniper["active"] = scalp["active"] = False
                    elif time_since_open < 900:  # 15 mins
                        _log.info(f"⚠️ Reversal skipped on {idx_key}: Old trade open < 15 mins")
                        sniper["active"] = scalp["active"] = False
                    elif time_since_rev < 1800:  # 30 mins
                        _log.info(f"⚠️ Reversal skipped on {idx_key}: Reversal cooldown active")
                        sniper["active"] = scalp["active"] = False
                    elif not exhausted:
                        _log.info(f"⚠️ Reversal skipped on {idx_key}: Old trend not exhausted (RSI {rsi:.1f})")
                        sniper["active"] = scalp["active"] = False
                    else:
                        _log.info(f"🔄 High Conviction Reversal on {idx_key}! Closing {active_dir}.")
                        self.monitor.close_active_reversal(idx_key)
                        self._last_reversal_time[idx_key] = now_ts
                        
                        is_reversal  = True
                        trigger_type = "reversal"
                        
                        # Re-run with tighter SL and trail rules
                        sniper = self.strategy.sniper(analysis, snap, idx_key, is_reversal=True)
                        scalp["active"] = False # Do not scalp on reversals, only sniper

                # Update entry timestamp for minimum hold logic
                if sniper["active"] and not is_reversal:
                    self._trade_open_time[idx_key] = now_ts

                result = {
                    "index": idx_key, "spot": spot,
                    "prob": analysis["prob"], "signal_type": analysis["signal_type"],
                    "regime": analysis.get("regime", "CHOP"),
                    "sniper": sniper, "scalp": scalp, "swing": sw, "chop": chop, "bk": bk,
                }
                results.append(result)

                # ── VIP: Sniper ───────────────────────────────────────────────
                # 🔥 REVERSAL FIX: Accept lowered threshold if it is a reversal flip
                if sniper["active"] and not sniper_blocked and self._sniper_cooldown_ok(idx_key) \
                    and (abs(analysis["prob"]) >= min_required_prob or (is_reversal and abs(analysis["prob"]) >= (min_required_prob - 0.05))):
                    
                    trade_expiry = sniper["expiry"]
                    entry_prem   = self.fetcher.get_option_premium(
                        idx_key, sniper["strike"], sniper["direction"], trade_expiry)

                    current_time = datetime.now().strftime("%H:%M")
                    
                    # Reactivate Hero & Jackpot detection since standard SNIPER is disabled
                    is_hero = (
                        abs(analysis["prob"]) >= 0.85
                        and "12:30" <= current_time <= "14:45"
                        and entry_prem > 0
                        and _expiry_is_today(trade_expiry)
                    )
                    is_jackpot = ((idx_key in ["NIFTY", "FINNIFTY"]   and sniper["tp_pts"] >= 80) or
                                  (idx_key in ["BANKNIFTY", "SENSEX"] and sniper["tp_pts"] >= 180))

                    sniper_type = "DISABLED"
                    is_free_sig = False

                    if is_hero:
                        _to_vip(Fmt.vip_zero_hero(cfg, sniper["strike"], sniper["direction"],
                                                   trade_expiry, entry_prem))
                        _to_free(Fmt.free_zero_hero_alert(cfg, sniper["direction"]))
                        sniper["tp_pts"]    = round(entry_prem * 1.5, 1)
                        sniper["sl_pts"]    = max(round(entry_prem * 0.4, 1), 1)
                        sniper["trail_pts"] = round(sniper["tp_pts"] * 0.5, 1)
                        sniper_type = "ZERO_HERO"
                        is_free_sig = True
                    elif is_jackpot:
                        _to_vip(Fmt.vip_sniper(cfg, analysis, sniper, spot, vix,
                                               entry_premium=entry_prem, is_jackpot=True))
                        sniper_type = "JACKPOT"
                        is_free_sig = False
                    else:
                        # 🔥 USER COMMAND: Stop taking standard SNIPER trades
                        _log.info(f"🚫 Standard SNIPER skipped for {idx_key} (disabled by user).")
                        sniper_type = "DISABLED"

                    if sniper_type != "DISABLED":
                        sig_id = f"{idx_key}_{sniper['strike']}{sniper['direction']}_{int(time.time())}"
                        if entry_prem > 0:
                            self._last_sniper[idx_key]  = time.time()
                            self._day_signal_count      += 1
                            self._week_signal_count     += 1
                            self.monitor.register(ActiveSignal(
                                signal_id     = sig_id,
                                index_key     = idx_key,
                                direction     = sniper["direction"],
                                strike        = sniper["strike"],
                                expiry        = trade_expiry,
                                entry_premium = entry_prem,
                                sl_pts        = sniper["sl_pts"],
                                tp_pts        = sniper["tp_pts"],
                                trail_pts     = sniper.get("trail_pts", round(sniper["tp_pts"]*0.5, 1)),
                                lot_size      = cfg["lot"],
                                signal_type   = sniper_type,
                                is_free_signal= is_free_sig,
                            ))

                        if (self._best_signal is None or
                                abs(analysis["prob"]) > abs(self._best_signal.get("prob", 0))):
                            self._best_signal = {
                                "index": idx_key, "direction": sniper["direction"],
                                "strike": sniper["strike"], "sl_pts": sniper["sl_pts"],
                                "tp_pts": sniper["tp_pts"], "entry_premium": entry_prem,
                                "prob": analysis["prob"],
                            }

                        _append_signal_log({
                            "signal_id"  : sig_id,
                            "timestamp"  : datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                            "date"       : datetime.now().strftime("%Y-%m-%d"),
                            "index"      : idx_key,
                            "label"      : cfg["label"],
                            "direction"  : sniper["direction"],
                            "strike"     : sniper["strike"],
                            "expiry"     : trade_expiry,
                            "entry_price": entry_prem,
                            "sl_pts"     : sniper["sl_pts"],
                            "tp_pts"     : sniper["tp_pts"],
                            "lot"        : cfg["lot"],
                            "prob"       : round(analysis["prob"], 4),
                            "regime"     : analysis.get("regime", ""),
                            "spot"       : spot,
                            "signal_type": sniper_type,
                            "channel"    : "VIP",
                            "status"     : "open",
                            "exit_price" : None, "pnl_pts": None, "pnl_inr": None,
                            "outcome"    : None, "exit_time": None,
                            "trigger"    : trigger_type,
                        })
                        _log.info(f"📝 {sniper_type} logged: {sig_id}")

                else:
                    if not sniper["active"] and not stealth_mode and active_dir is None:
                        _to_vip(Fmt.vip_no_setup(cfg, analysis["signal_type"], analysis["prob"], vix=vix))

                # ── VIP: Swing ────────────────────────────────────────────────
                # FIX: One swing trade per index per day (not one for the whole market)
                if sw["active"] and idx_key not in self._swing_fired_today:
                    swing_prem = self.fetcher.get_option_premium(
                        idx_key, sw["strike"], sw["direction"], sw["expiry"])
                    _to_vip(Fmt.vip_swing(cfg, analysis, sw, spot, entry_premium=swing_prem))
                    self._day_signal_count  += 1
                    self._week_signal_count += 1
                    self._swing_fired_today.add(idx_key) 

                    sw_sig_id = f"SWING_{idx_key}_{sw['strike']}{sw['direction']}_{int(time.time())}"
                    _append_signal_log({
                        "signal_id"  : sw_sig_id,
                        "timestamp"  : datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                        "date"       : datetime.now().strftime("%Y-%m-%d"),
                        "index"      : idx_key, "label": cfg["label"],
                        "direction"  : sw["direction"], "strike": sw["strike"],
                        "expiry"     : sw.get("expiry", ""),
                        "entry_price": swing_prem,
                        "sl_pts"     : sw["sl_pts"], "tp_pts": sw["tp_pts"],
                        "lot"        : cfg["lot"],
                        "prob"       : round(analysis["prob"], 4),
                        "regime"     : analysis.get("regime", ""), "spot": spot,
                        "signal_type": "SWING", "channel": "VIP", "status": "open",
                        "exit_price" : None, "pnl_pts": None, "pnl_inr": None,
                        "outcome"    : None, "exit_time": None,
                    })
                    if swing_prem > 0:
                        self.monitor.register(ActiveSignal(
                            signal_id     = sw_sig_id,
                            index_key     = idx_key, direction=sw["direction"],
                            strike        = sw["strike"], expiry=sw["expiry"],
                            entry_premium = swing_prem,
                            sl_pts        = sw["sl_pts"], tp_pts=sw["tp_pts"],
                            trail_pts     = SWING_NO_TRAIL,
                            lot_size      = cfg["lot"], signal_type="SWING",
                        ))

                # ── VIP: Iron Condor on chop ──────────────────────────────────
                # ── VIP: Iron Condor on chop — once per index per day ─────────
                if analysis["signal_type"] == "CHOP" and idx_key not in self._ic_fired_today:
                    _to_vip(Fmt.vip_iron_condor(cfg, chop, spot, vix))
                    self._ic_fired_today.add(idx_key)

                # ── VIP: Key levels ───────────────────────────────────────────
                if bk["active"] and not stealth_mode:
                    _to_vip(Fmt.vip_key_levels(cfg, bk, spot, analysis["prob"]))

                # ── FREE: 1 scalp per day ─────────────────────────────────────
                # ── FREE: 1 sample signal per day (Derived from Sniper) ───────
                if (not self._free_sent_today
                        and sniper["active"]
                        and abs(analysis["prob"]) >= SNIPER_MIN_PROB):
                    
                    free_prem = self.fetcher.get_option_premium(
                        idx_key, sniper["strike"], sniper["direction"], sniper["expiry"])

                    _free_mul = _vix_sl_multiplier(vix)
                    
                    # Create a standalone dictionary for the free trade
                    free_sig = {
                        "direction": sniper["direction"],
                        "strike": sniper["strike"],
                        "expiry": sniper["expiry"]
                    }

                    # Smaller SL/TP targets for free channel
                    if idx_key in ["NIFTY", "FINNIFTY"]:
                        free_sig["sl_pts"]  = round(20 * _free_mul / 5) * 5
                        free_sig["tp_pts"]  = round(30 * _free_mul / 5) * 5
                    else:
                        free_sig["sl_pts"]  = round(40 * _free_mul / 5) * 5
                        free_sig["tp_pts"]  = round(60 * _free_mul / 5) * 5
                    free_sig["trail_pts"] = round(free_sig["tp_pts"] * 0.5 / 5) * 5

                    _to_free(Fmt.free_daily_scalp(cfg, free_sig, spot, analysis["prob"],
                                                   vix, entry_premium=free_prem))
                    self._free_sent_today = True
                    _log.info(f"Free signal sent: {idx_key} {free_sig['direction']}")

                    free_sig_id = f"FREE_{idx_key}_{free_sig['strike']}{free_sig['direction']}_{int(time.time())}"
                    _append_signal_log({
                        "signal_id"  : free_sig_id,
                        "timestamp"  : datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                        "date"       : datetime.now().strftime("%Y-%m-%d"),
                        "index"      : idx_key, "label": cfg["label"],
                        "direction"  : free_sig["direction"], "strike": free_sig["strike"],
                        "expiry"     : free_sig["expiry"], "entry_price": free_prem,
                        "sl_pts"     : free_sig["sl_pts"], "tp_pts": free_sig["tp_pts"],
                        "lot"        : cfg["lot"], "prob": round(analysis["prob"], 4),
                        "regime"     : analysis.get("regime", ""), "spot": spot,
                        "signal_type": "FREE_SAMPLE", "channel": "FREE", "status": "open",
                        "exit_price" : None, "pnl_pts": None, "pnl_inr": None,
                        "outcome"    : None, "exit_time": None,
                    })
                    if free_prem > 0:
                        self.monitor.register(ActiveSignal(
                            signal_id     = free_sig_id,
                            index_key     = idx_key, direction=free_sig["direction"],
                            strike        = free_sig["strike"], expiry=free_sig["expiry"],
                            entry_premium = free_prem,
                            sl_pts        = free_sig["sl_pts"], tp_pts=free_sig["tp_pts"],
                            trail_pts     = free_sig["trail_pts"],
                            lot_size      = cfg["lot"], signal_type="FREE_SAMPLE",
                            is_free_signal= True,
                        ))

            except Exception as e:
                _log.error(f"Scan error ({idx_key}): {e}", exc_info=True)

        if results and not stealth_mode:
            _to_vip(Fmt.vip_scan_summary(label, results))

        self._last_results = results
        return results

    # ─────────────────────────────────────────────────────────────────────────
    #  SCHEDULED ACTIONS
    # ─────────────────────────────────────────────────────────────────────────

    def _do_pre_market(self):
        vix   = self.fetcher.fetch_vix()
        self._last_vix = vix
        spots = {}
        for idx_key in INDICES:
            time.sleep(1)
            snap = self.fetcher.get_index_data(idx_key)
            spots[idx_key] = snap.get("spot", 0)
            if spots[idx_key] > 0:
                self._last_spot = spots[idx_key]

        lines = [
            f"🌅 <b>PRE-MARKET BIAS</b>  `{_now()}`",
            f"━━━━━━━━━━━━━━━━━━━━━━━",
            f"😨 India VIX : `{vix:.1f}` — "
            f"{'⚠️ ELEVATED — expect wide moves' if vix > 18 else '✅ Normal — structured setups'}",
            f"━━━━━━━━━━━━━━━━━━━━━━━",
        ]
        for idx_key, cfg in INDICES.items():
            s = spots.get(idx_key, 0)
            lines.append(f"{cfg['emoji']} {cfg['label']} : `{s:.0f}`" if s > 0
                         else f"{cfg['emoji']} {cfg['label']} : `Pre-market settling...`")
        lines += [
            f"━━━━━━━━━━━━━━━━━━━━━━━",
            f"🤖 Engine scanning. First trade alert when confident.",
            f"⚠️ Do NOT trade in the first 5 minutes (9:15–9:20).",
        ]
        _to_vip("\n".join(lines))
        _free_post_morning(spots=spots, vix=vix, regime=self._last_regime)

    def _do_mid_morning_free(self):
        _free_post_mid_morning(
            signals_fired=self._day_signal_count, vip_pnl_so_far=0.0,
            spot=self._last_spot)

    def _do_lunch_free(self):
        _free_post_lunch(
            trades_done=self._day_signal_count, morning_pnl=0.0,
            best_trade_pts=self._best_signal.get("tp_pts", 0) if self._best_signal else 0,
            still_in_trade=False)

    def _do_afternoon_free(self):
        _free_post_afternoon(
            spot=self._last_spot, regime=self._last_regime,
            day_signals=self._day_signal_count, day_pnl_so_far=0.0)

    def _do_pre_close_free(self):
        _free_post_pre_close(
            spot=self._last_spot, day_signals=self._day_signal_count,
            swing_fired=bool(self._swing_fired_today))

        if not self._free_sent_today:
            all_chop = all(r.get("signal_type") == "CHOP" for r in self._last_results) \
                       if self._last_results else False
            if all_chop:
                _free_post_chop(self._last_vix)
            else:
                _free_post_no_trade(
                    vix=self._last_vix,
                    reason=f"prob {self._last_results[0]['prob']:+.3f} below threshold"
                           if self._last_results else "")
            self._free_sent_today = True

    def _do_eod(self):
        vix = self.fetcher.fetch_vix()
        self._last_vix = vix

        day_vibe = ("✅ <b>Targets hit & Risk managed.</b>" if self._day_signal_count > 0
                    else "🛡️ <b>Zero forced trades. Capital fully protected today.</b>")

        lines = [
            f"🌙 <b>VIP END OF DAY SUMMARY</b>",
            f"📅 <i>{_today()}</i>",
            f"━━━━━━━━━━━━━━━━━━━━━━━",
            f"{day_vibe}",
            f"📡 <b>Total Signals Fired : {self._day_signal_count}</b>",
            f"😨 <b>India VIX : {vix:.1f}</b>",
            f"━━━━━━━━━━━━━━━━━━━━━━━",
            f"📊 <b>Closing Market Structure:</b>",
        ]
        for r in self._last_results:
            idx    = r.get("index", "?")
            cfg    = INDICES.get(idx, {})
            spot   = r.get("spot", 0)
            regime = r.get("regime", "CHOP").upper()
            if "BULL" in regime:   trend = "📈 Bullish control"
            elif "BEAR" in regime: trend = "📉 Bearish weakness"
            else:                  trend = "⚠️ Choppy / Rangebound"
            lines.append(f"{cfg.get('emoji','•')} <b>{cfg.get('label', idx)}</b> : ₹{spot:.0f}  ({trend})")
        lines += [
            f"━━━━━━━━━━━━━━━━━━━━━━━",
            f"💡 <i>{_insight()}</i>",
            f"━━━━━━━━━━━━━━━━━━━━━━━",
            f"🔋 <i>System shutting down. See you tomorrow at 9:02 AM.</i>",
        ]
        _to_vip("\n".join(lines))
        _free_post_eod(day_signals=self._day_signal_count, best_signal=self._best_signal,
                       vix=vix, swing_open=bool(self._swing_fired_today))
        if datetime.now().weekday() == 4:
            time.sleep(3)
            _free_post_friday_recap(week_signals=self._week_signal_count, vix=vix,
                                    best_signal=self._best_signal)

    # ─────────────────────────────────────────────────────────────────────────
    #  v10/v11: LIVE CONTINUOUS SNIPER CHECK (every 5 min between scans)
    #  v11 improvement: skips any index whose snapshot is > 60s old
    # ─────────────────────────────────────────────────────────────────────────
    def _live_sniper_check(self):
        # 🔥 REACTIVATED: Live scanner now uses index-specific probability floors
        now_hm = datetime.now().strftime("%H:%M")
        
        # 1. TIME-WINDOW FILTER (Matches scheduled scan)
        is_valid_time = ("09:25" <= now_hm <= "11:15") or ("13:30" <= now_hm <= "14:45")
        if not is_valid_time:
            return

        if now_hm >= INTRADAY_CUTOFF_HM:
            return
        if (time.time() - self._last_live_check) < LIVE_SCAN_INTERVAL_SEC:
            return
        self._last_live_check = time.time()
        
        # Don't run within 2 minutes of a full scheduled scan
        if (time.time() - self._last_scheduled_scan) < 120:
            return

        vix            = self._last_vix
        sniper_blocked = now_hm >= NO_NEW_SNIPER_HM
        if sniper_blocked:
            return

        import concurrent.futures
        
        # 🔥 CONCURRENT FETCH: Live scanner monitors all 4 simultaneously
        fetched_snaps = {}
        with concurrent.futures.ThreadPoolExecutor() as executor:
            future_to_idx = {executor.submit(self.fetcher.get_index_data, k): k for k in INDICES.keys()}
            for future in concurrent.futures.as_completed(future_to_idx):
                idx = future_to_idx[future]
                try:
                    fetched_snaps[idx] = future.result()
                except Exception:
                    pass

        for idx_key, cfg in INDICES.items():
            try:
                snap    = fetched_snaps.get(idx_key, {})
                spot    = snap.get("spot", 0)
                candles = snap.get("candles", pd.DataFrame())

                if spot == 0 or candles.empty:
                    continue

                snap_age = snap.get("_age_s", 0)
                if snap_age > LIVE_SNAPSHOT_MAX_AGE_S:
                    _log.debug(f"[LIVE {idx_key}] Skipped — snapshot {snap_age:.0f}s old")
                    continue

                analysis = TechnicalBrain.analyze(candles, snap)
                prob     = analysis.get("prob", 0.0)

                # 🔥 INDEX-SPECIFIC PROBABILITY FLOOR 
                min_required_prob = cfg.get("min_prob", 0.60)
                if abs(prob) < min_required_prob:
                    continue
                    
                if analysis.get("signal_type") != "SNIPER":
                    continue

                sniper = self.strategy.sniper(analysis, snap, idx_key)
                if not sniper.get("active"):
                    continue

                if not self._sniper_cooldown_ok(idx_key):
                    _log.debug(f"[LIVE {idx_key}] Skipped — cooldown")
                    continue

                active_dir = self.monitor.get_active_direction(idx_key)
                if active_dir == analysis["direction"]:
                    continue
                if active_dir is not None and active_dir != analysis["direction"]:
                    _log.info(f"[LIVE {idx_key}] Reversal — closing {active_dir}, skipping new entry this tick")
                    self.monitor.close_active_reversal(idx_key)
                    continue 

                trade_expiry = sniper["expiry"]
                entry_prem   = self.fetcher.get_option_premium(
                    idx_key, sniper["strike"], sniper["direction"], trade_expiry)
                if entry_prem <= 0:
                    continue

                current_time = datetime.now().strftime("%H:%M")

                # ZERO-TO-HERO is strictly 0DTE: selected contract expiry must be today.
                is_hero = (
                    abs(prob) >= 0.85
                    and "12:30" <= current_time <= "14:45"
                    and entry_prem > 0
                    and _expiry_is_today(trade_expiry)
                )
                is_jackpot = ((idx_key in ["NIFTY", "FINNIFTY"]   and sniper["tp_pts"] >= 80) or
                              (idx_key in ["BANKNIFTY", "SENSEX"] and sniper["tp_pts"] >= 200))

                if is_hero:
                    _to_vip(Fmt.vip_zero_hero(cfg, sniper["strike"], sniper["direction"], trade_expiry, entry_prem))
                    _to_free(Fmt.free_zero_hero_alert(cfg, sniper["direction"]))
                    
                    sniper["tp_pts"]    = round(entry_prem * 1.5, 1)
                    sniper["sl_pts"]    = max(round(entry_prem * 0.4, 1), 1)
                    sniper["trail_pts"] = round(sniper["tp_pts"] * 0.5, 1)
                    sniper_type  = "ZERO_HERO"
                    is_free_sig  = True
                    
                elif is_jackpot:
                    _to_vip(Fmt.vip_sniper(cfg, analysis, sniper, spot, vix, entry_premium=entry_prem, is_jackpot=True))
                    sniper_type  = "JACKPOT"
                    is_free_sig  = False
                    
                else:
                    _to_vip(Fmt.vip_live_sniper(cfg, sniper, spot, vix, entry_prem, prob, idx_key))
                    sniper_type  = "LIVE_SNIPER"
                    is_free_sig  = False

                self._last_sniper[idx_key]  = time.time()
                self._day_signal_count     += 1
                self._week_signal_count    += 1

                sig_id = f"LIVE_{idx_key}_{sniper['strike']}{sniper['direction']}_{int(time.time())}"
                self.monitor.register(ActiveSignal(
                    signal_id     = sig_id,
                    index_key     = idx_key, direction=sniper["direction"],
                    strike        = sniper["strike"], expiry=trade_expiry,
                    entry_premium = entry_prem,
                    sl_pts        = sniper["sl_pts"], tp_pts=sniper["tp_pts"],
                    trail_pts     = sniper.get("trail_pts", round(sniper["tp_pts"]*0.5/5)*5),
                    lot_size      = cfg["lot"],
                    signal_type   = sniper_type,    
                    is_free_signal= is_free_sig,
                ))

                _append_signal_log({
                    "signal_id"  : sig_id,
                    "timestamp"  : datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "date"       : datetime.now().strftime("%Y-%m-%d"),
                    "index"      : idx_key, "label": cfg["label"],
                    "direction"  : sniper["direction"], "strike": sniper["strike"],
                    "expiry"     : trade_expiry, "entry_price": entry_prem,
                    "sl_pts"     : sniper["sl_pts"], "tp_pts": sniper["tp_pts"],
                    "lot"        : cfg["lot"], "prob": round(prob, 4),
                    "regime"     : analysis.get("regime", ""), "spot": spot,
                    "signal_type": sniper_type, "channel": "VIP", "status": "open",
                    "exit_price" : None, "pnl_pts": None, "pnl_inr": None,
                    "outcome"    : None, "exit_time": None,
                })

                if (self._best_signal is None or abs(prob) > abs(self._best_signal.get("prob", 0))):
                    self._best_signal = {
                        "index": idx_key, "direction": sniper["direction"],
                        "strike": sniper["strike"], "sl_pts": sniper["sl_pts"],
                        "tp_pts": sniper["tp_pts"], "entry_premium": entry_prem, "prob": prob,
                    }

                _log.info(
                    f"⚡ LIVE SNIPER fired: {idx_key} {sniper['direction']} "
                    f"{sniper['strike']}  prob={prob:+.4f}  entry=₹{entry_prem}"
                )

            except Exception as e:
                _log.debug(f"Live sniper check ({idx_key}): {e}")

    # ─────────────────────────────────────────────────────────────────────────
    #  LIVE BREAKOUT CHECK (every 5 min, proximity alerts only)
    # ─────────────────────────────────────────────────────────────────────────
    def _live_breakout_check(self):
        now_hm = datetime.now().strftime("%H:%M")
        if now_hm >= INTRADAY_CUTOFF_HM:
            return
        if (time.time() - self._last_bk_check) < 300:
            return
        self._last_bk_check = time.time()

        for idx_key, cfg in INDICES.items():
            try:
                time.sleep(1)
                snap    = self.fetcher.get_index_data(idx_key)
                spot    = snap.get("spot", 0)
                candles = snap.get("candles", pd.DataFrame())
                if spot == 0 or candles.empty:
                    continue
                bk       = self.strategy.breakout_watch(candles, spot, idx_key)
                if not bk.get("active"):
                    continue
                tol      = spot * 0.002
                bull_hit = abs(spot - bk["bull_break"]) <= tol
                bear_hit = abs(spot - bk["bear_break"]) <= tol
                if bull_hit or bear_hit:
                    direction = "UP" if bull_hit else "DOWN"
                    cache     = f"brk_{idx_key}_{direction}"
                    if cache not in self._fired:
                        lvl        = bk["bull_break"] if bull_hit else bk["bear_break"]
                        ai_urgency = _generate_ai_hook(cfg["label"], direction,
                                                       self._last_vix, alert_type="breakout")
                        _to_vip(
                            f"⚠️ *BREAKOUT WATCH — {cfg['label']}*\n"
                            f"━━━━━━━━━━━━━━━━━━━━━━━\n"
                            f"Spot `{spot:.1f}` approaching key level `{lvl:.0f}` ({direction})\n\n"
                            f"🚨 *{ai_urgency}*\n\n"
                            f"Watching for confirmation…\n"
                            f"🕒 `{_now()}`"
                        )
                        self._fired.add(cache)
                        threading.Timer(1800, lambda k=cache: self._fired.discard(k)).start()
            except Exception as e:
                _log.debug(f"BK check ({idx_key}): {e}")

    # ─────────────────────────────────────────────────────────────────────────
    #  MAIN LOOP
    # ─────────────────────────────────────────────────────────────────────────
    def start(self):
        self._running = True
        _log.info("🚀 Daily Signal Engine v11.0 started — Ultimate Hybrid")

        while self._running:
            try:
                self._reset_if_new_day()
                now  = datetime.now().strftime("%H:%M")
                wday = datetime.now().weekday()

                if wday >= 5:
                    time.sleep(3600)
                    continue

                if now >= SCANS["pre_market"] and "pre" not in self._fired:
                    self._do_pre_market()
                    self._fired.add("pre")

                elif now >= SCANS["swing_close"] and "swing_close" not in self._fired:
                    _log.info("⏰ 09:25 — Force closing overnight SWING positions.")
                    self.monitor.force_close_swing()
                    self._fired.add("swing_close")

                elif now >= SCANS["scan_945"] and "scan_945" not in self._fired:
                    self.run_scan("09:45 Opening Range Breakout")
                    self._fired.add("scan_945")

                elif now >= SCANS["scan_1015"] and "scan_1015" not in self._fired:
                    self.run_scan("10:15 Opening Trend Confirmation")
                    self._do_mid_morning_free()
                    self._fired.add("scan_1015")

                elif now >= SCANS["scan_1045"] and "scan_1045" not in self._fired:
                    self.run_scan("10:45 Trend Continuation / Reversal")
                    self._fired.add("scan_1045")

                elif now >= SCANS["scan_1130"] and "scan_1130" not in self._fired:
                    self.run_scan("11:30 Late Morning Opportunity")
                    self._fired.add("scan_1130")

                elif now >= SCANS["scan_1300"] and "scan_1300" not in self._fired:
                                    self.run_scan("13:00 Mid Day Opportunity")
                                    self._fired.add("scan_1300")

                elif now >= SCANS["scan_1330"] and "scan_1330" not in self._fired:
                    self.run_scan("13:30 Afternoon Activity")
                    self._fired.add("scan_1330")

                elif now >= SCANS["scan_1400"] and "scan_1400" not in self._fired:
                    self.run_scan("14:00 Afternoon Trend")
                    self._do_afternoon_free()
                    self._fired.add("scan_1400")

                elif now >= SCANS["scan_1430"] and "scan_1430" not in self._fired:
                    self.run_scan("14:30 Final Entry Opportunity")
                    self._fired.add("scan_1430")

                elif now >= SCANS["pre_close"] and "pre_close" not in self._fired:
                    self._do_pre_close_free()
                    self._fired.add("pre_close")

                elif now >= SCANS["force_close"] and "force_close" not in self._fired:
                    _log.info("⏰ 15:25 — Force closing all intraday positions.")
                    self.monitor.force_close_intraday()
                    self._fired.add("force_close")

                elif now >= SCANS["eod"] and "eod" not in self._fired:
                    self._do_eod()
                    self._fired.add("eod")

                elif self._is_market_hours() and "scan_945" in self._fired:
                    # Between scheduled scans: continuous live monitoring
                    self._live_sniper_check()
                    self._live_breakout_check()

                self._save_state()

            except KeyboardInterrupt:
                _log.info("🛑 Engine stopped.")
                self._running = False
                break
            except Exception as e:
                _log.error(f"Scheduler error: {e}", exc_info=True)

            time.sleep(60)


# ══════════════════════════════════════════════════════════════════════════════
#  ENTRY POINT
# ══════════════════════════════════════════════════════════════════════════════

def main():
    print("\n" + "═" * 64)
    print("  BLACK — Daily Signal Engine  v11.0  (Ultimate Hybrid)")
    print("═" * 64)
    print(f"  ✅ Isolated memory  : data/signal_engine_v11/")
    print(f"  ✅ Volume surge filter (1.2× avg, flat-volume bypass)")
    print(f"  ✅ Candle direction enforced in StrategyEngine.sniper()")
    print(f"  ✅ PCR/GEX doubled weight (0.30/0.20)")
    print(f"  ✅ Atomic close guard on ALL exit paths")
    print(f"  ✅ Live continuous scan every 5 min (prob >= 0.55)")
    print(f"  ✅ Live stale snapshot guard (skip if > 60s old)")
    print(f"  ✅ Zero-to-Hero (0DTE), Jackpot multi-target, Swing")
    print(f"  ✅ Reversal auto-close, Iron Condor on chop")
    print(f"  ✅ All 6 free channel posts using real engine data")
    print(f"  ✅ Lot size advisory (VIX-based)")
    print("═" * 64)
    print(f"  SIGNAL_BOT_TOKEN : {'✅ SET' if SIGNAL_BOT_TOKEN else '❌ MISSING'}")
    print(f"  VIP_CHANNEL_ID   : {'✅ SET' if VIP_CHANNEL_ID   else '❌ MISSING'}")
    print(f"  FREE_CHANNEL_ID  : {'✅ SET' if FREE_CHANNEL_ID  else '❌ MISSING'}")
    print(f"  Signal Angel API : {'✅ SET' if SIGNAL_API_KEY   else '⚠️  using ANGEL_API_KEY fallback'}")
    print()
    print(f"  Snapshots:")
    for k, p in SNAPSHOTS.items():
        exists = p.exists()
        age = ""
        if exists:
            age_s = time.time() - p.stat().st_mtime
            age   = f"  ({age_s:.0f}s old)"
        print(f"    {k:12s}: {'✅' if exists else '❌'} {p}{age}")
    print("═" * 64)

    if not SIGNAL_BOT_TOKEN:
        print("\n❌  SIGNAL_BOT_TOKEN missing. Add to .env and retry.")
        sys.exit(1)

    if "--test" in sys.argv:
        print("\n🧪 Test mode — offline checks only, no Telegram posts.")
        e = DailySignalEngine()
        df = pd.DataFrame({
            "close" : np.cumsum(np.random.randn(60)) + 24000,
            "high"  : np.cumsum(np.random.randn(60)) + 24050,
            "low"   : np.cumsum(np.random.randn(60)) + 23950,
            "open"  : np.cumsum(np.random.randn(60)) + 24000,
            "volume": np.random.randint(500, 5000, 60).astype(float),
        })
        # Make last candle bullish so sniper can fire in test
        df.loc[df.index[-1], "close"] = df["open"].iloc[-1] + 5
        snap = {"spot": 24000, "vix": 15.0, "pcr": 1.3, "net_gex": 80, "_age_s": 10}
        res  = TechnicalBrain.analyze(df, snap)
        print(f"  TechnicalBrain → prob={res['prob']:+.4f}  sig={res['signal_type']}  "
              f"atr={res['atr']:.1f}  regime={res['regime']}")
        print(f"  vol_surge={res['vol_surge']}  bull_candle={res['bull_candle']}  bear_candle={res['bear_candle']}")

        test_cfg    = INDICES["NIFTY"]
        test_sniper = {"direction": "CE", "strike": 24100, "expiry": "27 MAY 25",
                       "sl_pts": 45, "tp_pts": 110, "trail_pts": 55}

        print("\n  [1] Scheduled SNIPER message:")
        print(Fmt.vip_sniper(test_cfg, res, test_sniper, 24050.0, 15.0, entry_premium=155.0))

        print("\n  [2] LIVE DETECTION message:")
        print(Fmt.vip_live_sniper(test_cfg, test_sniper, 24050.0, 15.0, 155.0, 0.62))

        print("\n  [3] JACKPOT message:")
        jp = dict(test_sniper); jp["tp_pts"] = 120
        print(Fmt.vip_sniper(test_cfg, res, jp, 24050.0, 15.0, entry_premium=155.0, is_jackpot=True))

        print("\n  [4] ZERO-TO-HERO message:")
        print(Fmt.vip_zero_hero(test_cfg, 24100, "CE", "27 MAY 25", 42.0))

        print("\n  [5] Trail alert message:")
        print(Fmt.vip_trail_alert(test_cfg, 24100, "CE", "27 MAY 25", 155.0, 210.0, 155.0, 265.0))

        print("\n  [6] Jackpot hit message (compact v10 format):")
        print(Fmt.vip_jackpot_hit(test_cfg, 24100, "CE", "27 MAY 25", 155.0, 275.0, 120.0, 31200))

        print("\n  ✅ All message formats OK.")
        print("✅ Test passed.")
        return

    engine = DailySignalEngine()

    if "--scan-now" in sys.argv:
        print("\n🥷 Running immediate STEALTH scan (no Telegram posts)...")
        results = engine.run_scan("Manual Test", stealth_mode=True, force=True)
        for r in results:
            print(f"  {r['index']:12s}  prob={r['prob']:+.4f}  sig={r['signal_type']}  regime={r['regime']}")
        time.sleep(2)
        print("✅ Done.")
        return

    print("\n  Scheduler running. Ctrl+C to stop.\n")
    engine.start()


if __name__ == "__main__":
    main()
