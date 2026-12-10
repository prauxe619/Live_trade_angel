"""Kotak Neo / AngelOneBroker adapter (live-capable).

Safety model
  * Entry (BUY) orders need ALL gates: TRADING_MODE=live, TRADING_ENABLED=true,
    LIVE_TRADING_ACK=I_UNDERSTAND_REAL_ORDERS, ALLOW_ORDER_SUBMISSION=true, kill switch off.
  * Risk-reducing orders (SELL / modify / cancel) need TRADING_MODE=live + the ACK only, so a
    position can still be protected or closed if you flip TRADING_ENABLED off mid-day.
  * place_order is NEVER auto-retried. A network error raises OrderOutcomeUnknown so the caller
    reconciles against the order book instead of risking a duplicate order.
"""
from __future__ import annotations

import csv
import io
import json
import logging
import math
import os
import re
import threading
import time
import urllib.request
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

log = logging.getLogger("black.broker")
TICK = 0.05
DERIVATIVE_SEGMENTS = {"nse_fo", "bse_fo"}
TARGET_MASTER_FILES = ("nse_fo.csv", "bse_fo.csv")

_MONTH_CODE_MAP = {
    "1": 1, "2": 2, "3": 3, "4": 4, "5": 5, "6": 6,
    "7": 7, "8": 8, "9": 9, "O": 10, "N": 11, "D": 12,
}


class BrokerSafetyError(RuntimeError):
    pass


class OrderOutcomeUnknown(BrokerSafetyError):
    """Request may or may not have reached the exchange. Reconcile before doing anything else."""


def tick(price: float) -> float:
    return round(round(float(price) / TICK) * TICK, 2)


def _normalize_header(name: str | None) -> str:
    if not name:
        return ""
    return str(name).strip().rstrip(";").strip()


def _normalize_row(row: dict) -> dict:
    cleaned: dict = {}
    for k, v in (row or {}).items():
        nk = _normalize_header(k)
        if not nk:
            continue
        cleaned[nk] = v.strip() if isinstance(v, str) else v
    return cleaned


def _parse_expiry_to_yyyymmdd(val: object) -> str | None:
    if val is None:
        return None
    s = str(val).strip().upper()
    if not s:
        return None
    if s.isdigit() and len(s) >= 9:
        try:
            dt = datetime.fromtimestamp(int(s), tz=ZoneInfo("Asia/Kolkata"))
            return dt.strftime("%Y%m%d")
        except (ValueError, OSError):
            pass
    for fmt in (
        "%d%b%Y",
        "%d%b%y",
        "%d %b %Y",
        "%d %b %y",
        "%Y-%m-%d",
        "%Y%m%d",
        "%d-%b-%Y",
        "%d-%b-%y",
        "%d-%m-%Y",
        "%d/%m/%Y",
    ):
        try:
            return datetime.strptime(s, fmt).strftime("%Y%m%d")
        except ValueError:
            continue
    return None


def _extract_row_expiry_yyyymmdd(row: dict, underlying: str) -> str | None:
    for k in ("expiry", "pExpiryDate", "lExpiryDate"):
        ymd = _parse_expiry_to_yyyymmdd(row.get(k))
        if ymd and ymd >= "20200101":
            return ymd

    sym = str(underlying or "").strip().upper()
    ref_key = str(row.get("pScripRefKey") or "").strip().upper()
    if ref_key:
        m = re.search(rf"^{re.escape(sym)}(\d{{2}})([A-Z]{{3}})(\d{{2}})", ref_key)
        if not m:
            m = re.search(r"(\d{2})([A-Z]{3})(\d{2})", ref_key)
        if m:
            try:
                dt = datetime.strptime(f"{m.group(1)}{m.group(2)}{m.group(3)}", "%d%b%y")
                return dt.strftime("%Y%m%d")
            except ValueError:
                pass

    trd_sym = str(row.get("pTrdSymbol") or row.get("trading_symbol") or "").strip().upper()
    if trd_sym:
        m = re.search(rf"^{re.escape(sym)}(\d{{2}})([1-9OND])(\d{{2}})", trd_sym)
        if m:
            yy = 2000 + int(m.group(1))
            mm = _MONTH_CODE_MAP.get(m.group(2))
            dd = int(m.group(3))
            if mm:
                try:
                    return datetime(yy, mm, dd).strftime("%Y%m%d")
                except ValueError:
                    pass

    return None


def engine_expiry_to_master(expiry: str) -> str:
    """Normalize expiry to DDMMMYYYY (e.g. '27 MAY 25' -> '27MAY2025', '2026-12-10' -> '10DEC2026')."""
    s = str(expiry).strip().upper()
    for fmt in ("%d %b %y", "%d %b %Y", "%Y-%m-%d", "%d%b%Y", "%d-%b-%Y", "%d%b%y", "%d-%m-%Y", "%d/%m/%Y"):
        try:
            return datetime.strptime(s, fmt).strftime("%d%b%Y").upper()
        except ValueError:
            continue
    raise BrokerSafetyError(f"Unrecognised expiry format: {expiry!r}")


def kill_switch_on() -> bool:
    return os.getenv("LIVE_KILL_SWITCH", "false").strip().lower() in ("1", "true", "yes", "on")


def _require_gates(reduce_only: bool) -> None:
    if os.getenv("TRADING_MODE", "paper").lower() != "live":
        raise BrokerSafetyError("TRADING_MODE is not live")
    if os.getenv("LIVE_TRADING_ACK", "") != "I_UNDERSTAND_REAL_ORDERS":
        raise BrokerSafetyError("LIVE_TRADING_ACK confirmation missing")
    if reduce_only:
        return
    if os.getenv("TRADING_ENABLED", "false").lower() != "true":
        raise BrokerSafetyError("TRADING_ENABLED is not true")
    if os.getenv("ALLOW_ORDER_SUBMISSION", "false").lower() != "true":
        raise BrokerSafetyError("ALLOW_ORDER_SUBMISSION is not true")
    if kill_switch_on():
        raise BrokerSafetyError("LIVE_KILL_SWITCH is on")


_STATUS_MAP = {
    "complete": "complete", "completed": "complete", "executed": "complete",
    "rejected": "rejected", "cancelled": "cancelled", "canceled": "cancelled",
    "trigger pending": "trigger_pending",
    # A partially executed order is still live until its unfilled remainder is
    # cancelled/terminal. Treat it as active so recovery never protects only
    # the partial fill while the BUY remainder can still execute.
    "pending": "open", "partially executed": "open", "partially filled": "open",
    "partial": "open", "open": "open", "open pending": "open", "validation pending": "open",
    "put order req received": "open", "modified": "open", "modify pending": "open",
    "modify validation pending": "open", "after market order req received": "open",
}


def norm_status(raw) -> str:
    return _STATUS_MAP.get(str(raw or "").strip().lower(), "unknown")


def _num(v, cast=float, default=0):
    try:
        return cast(float(v))
    except (TypeError, ValueError):
        return default


class AngelOneBroker:
    MIN_INTERVAL_S = 0.25
    RELOGIN_AFTER_S = 5 * 3600
    TOKEN_ERRORS = {"401", "900901", "INVALID_TOKEN", "SESSION_EXPIRED"}

    def __init__(self):
        self.neo = None
        self._lock = threading.RLock()
        self._last_call = 0.0
        self._login_at = 0.0
        self._auth_provider = None

        self._order_book_lock = threading.RLock()
        self._order_book_cache = None
        self._order_book_cache_at = 0.0
        self._order_book_cache_ttl = max(
            0.5,
            float(os.getenv("ORDER_BOOK_CACHE_TTL_SECONDS", "2"))
        )
        self._order_book_backoff_until = 0.0
        self._order_book_failures = 0

    def set_auth_provider(self, provider):
        """Bind to SignalDataFetcher's authenticated NeoAPI session."""
        if provider is None or not callable(getattr(provider, "_ensure_auth", None)):
            raise BrokerSafetyError("Invalid shared Kotak Neo auth provider")
        if not hasattr(provider, "neo") or not hasattr(provider, "_auth_time"):
            raise BrokerSafetyError("Shared auth provider lacks neo session state")

        with self._lock:
            if self._auth_provider is not None and self._auth_provider is not provider:
                raise BrokerSafetyError("Broker is already bound to a different auth provider")
            self._auth_provider = provider
            self.neo = None
            self._login_at = 0.0

    def _sync_provider_session(self, force=False):
        provider = self._auth_provider
        if provider is None:
            raise BrokerSafetyError("Shared auth provider is not configured")
        try:
            authenticated = provider._ensure_auth(force=force)
        except Exception as exc:
            raise BrokerSafetyError(
                f"Shared Kotak Neo authentication raised {type(exc).__name__}"
            ) from exc
        if not authenticated or provider.neo is None:
            raise BrokerSafetyError("Shared Kotak Neo authentication failed; broker operation blocked")
        self.neo = provider.neo
        self._login_at = provider._auth_time or time.time()
        return self.neo

    def login(self):
        with self._lock:
            if self._auth_provider is not None:
                self._sync_provider_session()
                return {
                    "authenticated": True,
                    "shared_session": True,
                    "ucc": os.environ["KOTAK_UCC"],
                }

            required = [
                "KOTAK_CONSUMER_KEY",
                "KOTAK_MOBILE_NUMBER",
                "KOTAK_UCC",
                "KOTAK_MPIN",
                "KOTAK_TOTP_SECRET",
            ]
            missing = [k for k in required if not os.getenv(k)]
            if missing:
                raise BrokerSafetyError("Missing trading credentials: " + ", ".join(missing))

            from neo_api_client import NeoAPI
            import pyotp

            client = NeoAPI(
                consumer_key=os.environ["KOTAK_CONSUMER_KEY"],
                environment=os.getenv("KOTAK_ENVIRONMENT", "prod"),
            )
            totp_code = pyotp.TOTP(os.environ["KOTAK_TOTP_SECRET"]).now()
            client.totp_login(
                mobile_number=os.environ["KOTAK_MOBILE_NUMBER"],
                ucc=os.environ["KOTAK_UCC"],
                totp=totp_code,
            )
            client.totp_validate(mpin=os.environ["KOTAK_MPIN"])

            self.neo = client
            self._login_at = time.time()
            return {"authenticated": True, "ucc": os.environ["KOTAK_UCC"]}

    def _call(self, name: str, *args, retry_on_token_error: bool = True, **kw):
        with self._lock:
            if self._auth_provider is not None:
                self._sync_provider_session()
            else:
                if self.neo is None:
                    raise BrokerSafetyError("Call login() first")
                if time.time() - self._login_at > self.RELOGIN_AFTER_S:
                    self.login()

            def invoke():
                gap = self.MIN_INTERVAL_S - (time.time() - self._last_call)
                if gap > 0:
                    time.sleep(gap)
                self._last_call = time.time()
                try:
                    return getattr(self.neo, name)(*args, **kw)
                except Exception as exc:
                    error_text = str(exc).lower()
                    rate_limited = (
                        "rate limit" in error_text
                        or "too many requests" in error_text
                        or "429" in error_text
                    )
                    if rate_limited:
                        log.error("Kotak Neo API rate limit: operation=%s", name)
                        if name == "place_order":
                            raise OrderOutcomeUnknown(
                                "Kotak Neo rate-limit during order submission; reconcile order book"
                            ) from exc
                        raise BrokerSafetyError(f"Kotak Neo API rate limited operation: {name}") from exc
                    raise

            res = invoke()
            err_code = str(res.get("errorcode") or res.get("stCode") or "") if isinstance(res, dict) else ""
            if err_code in self.TOKEN_ERRORS and retry_on_token_error:
                log.warning("Token error on %s; refreshing session and retrying once", name)
                if self._auth_provider is not None:
                    self._sync_provider_session(force=True)
                else:
                    self.login()
                if name == "place_order":
                    raise OrderOutcomeUnknown("Token error during order submission; reconciliation required")
                res = invoke()
            return res

    # ── instrument master ────────────────────────────────────────────────
    def download_master(self, path: str, max_age_h: float = 20.0) -> str:
        """Download Kotak Neo F&O scrip master CSVs (nse_fo.csv, bse_fo.csv) via scrip_master()."""
        p = Path(path)
        if p.is_file() and (time.time() - p.stat().st_mtime) < max_age_h * 3600:
            return str(p)

        if self.neo is None and self._auth_provider is None:
            self.login()

        master_info = self._call("scrip_master")
        urls: list[str] = []
        if isinstance(master_info, dict):
            raw_paths = master_info.get("filesPaths") or []
            if isinstance(raw_paths, list):
                for u in raw_paths:
                    u_str = str(u or "").strip()
                    if any(u_str.lower().endswith(f"/{fn}") or u_str.lower().endswith(fn) for fn in TARGET_MASTER_FILES):
                        urls.append(u_str)

        if not urls:
            fallback_url = os.getenv("KOTAK_SCRIP_MASTER_URL", "").strip()
            if fallback_url:
                urls.append(fallback_url)

        if not urls:
            raise BrokerSafetyError(
                f"Instrument master missing at {p} and scrip_master() returned no nse_fo/bse_fo URLs"
            )

        p.parent.mkdir(parents=True, exist_ok=True)
        merged_headers: list[str] = []
        merged_rows: list[dict[str, str]] = []

        for url in urls:
            with urllib.request.urlopen(url, timeout=60) as resp:
                content = resp.read().decode("utf-8", errors="replace")
            reader = csv.DictReader(io.StringIO(content))
            if not reader.fieldnames:
                continue
            clean_fields = [_normalize_header(h) for h in reader.fieldnames if _normalize_header(h)]
            for h in clean_fields:
                if h not in merged_headers:
                    merged_headers.append(h)
            for raw_r in reader:
                norm_r = _normalize_row(raw_r)
                seg = str(norm_r.get("pExchSeg") or norm_r.get("exchange_segment") or "").strip().lower()
                if seg in DERIVATIVE_SEGMENTS:
                    merged_rows.append({h: str(norm_r.get(h, "") or "") for h in merged_headers})

        if not merged_headers or not merged_rows:
            raise BrokerSafetyError(f"Downloaded Kotak scrip master had no derivative rows from {urls}")

        tmp = p.with_suffix(".tmp")
        with tmp.open("w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=merged_headers, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(merged_rows)
        tmp.replace(p)
        return str(p)

    @staticmethod
    def find_contract(master_path: str, underlying: str, expiry: str, strike: float, option_type: str) -> dict:
        """Resolve one option contract from Kotak Neo scrip master (CSV or JSON)."""
        p = Path(master_path)
        if not p.is_file():
            raise BrokerSafetyError(f"Instrument master not found: {p}")
        opt = option_type.strip().upper()
        if opt not in ("CE", "PE"):
            raise BrokerSafetyError("option_type must be CE or PE")

        want_exp_str = engine_expiry_to_master(expiry)
        want_exp_ymd = _parse_expiry_to_yyyymmdd(want_exp_str)

        if p.suffix.lower() == ".csv":
            with p.open("r", encoding="utf-8", newline="") as f:
                rows = [_normalize_row(r) for r in csv.DictReader(f)]
        else:
            raw = json.loads(p.read_text(encoding="utf-8"))
            raw_list = raw if isinstance(raw, list) else raw.get("data", [])
            rows = [_normalize_row(r) for r in raw_list if isinstance(r, dict)]

        matches = []
        for r in rows:
            seg = str(r.get("pExchSeg") or r.get("exchange_segment") or r.get("exch_seg") or "").strip().lower()
            if seg not in DERIVATIVE_SEGMENTS:
                continue

            name = str(r.get("pSymbolName") or r.get("name") or r.get("symbol") or "").strip().upper()
            if name != underlying.strip().upper():
                continue

            exp_ymd = _extract_row_expiry_yyyymmdd(r, underlying)
            if not (exp_ymd and want_exp_ymd and exp_ymd == want_exp_ymd):
                continue

            strike_raw = r.get("dStrikePrice")
            if strike_raw in (None, ""):
                strike_raw = r.get("strike", 0)
            precision_raw = r.get("lPrecision")
            try:
                rs = float(strike_raw)
                prec = int(float(precision_raw)) if precision_raw not in (None, "") else 0
                if prec > 0:
                    rs = rs / (10 ** prec)
                elif rs > 100000:
                    rs = rs / 100.0
            except (TypeError, ValueError):
                continue

            if abs(rs - float(strike)) > 0.001:
                continue

            opt_raw = str(r.get("pOptionType") or r.get("option_type") or r.get("pTrdSymbol") or "").strip().upper()
            if not (opt_raw == opt or opt_raw.endswith(opt)):
                continue

            matches.append((r, seg))

        if len(matches) != 1:
            raise BrokerSafetyError(
                f"Expected exactly one contract for {underlying} {want_exp_str} {strike}{opt}, found {len(matches)}"
            )
        r, seg = matches[0]
        token = str(r.get("pSymbol") or r.get("instrument_token") or r.get("token") or "").strip()
        symbol = str(r.get("pTrdSymbol") or r.get("trading_symbol") or r.get("tradingsymbol") or "").strip()
        if not token or not symbol:
            raise BrokerSafetyError("Contract missing token or trading_symbol")
        lot_raw = r.get("lLotSize") or r.get("iLotSize") or r.get("lotsize") or 0
        return {
            "underlying": underlying.strip().upper(),
            "expiry": want_exp_str,
            "strike": float(strike),
            "option_type": opt,
            "symboltoken": token,
            "tradingsymbol": symbol,
            "exchange": seg,
            "lotsize": int(float(lot_raw)),
            "tick_size": TICK,
        }

    @staticmethod
    def order_payload(contract: dict, transaction_type: str, quantity: int, product_type: str = "MIS",
                      order_type: str = "L", price: float = 0.0, trigger_price: float = 0.0,
                      variety: str = "NORMAL", tag: str = "") -> dict:
        side = transaction_type.upper()
        if side not in ("BUY", "SELL"):
            raise BrokerSafetyError("transaction_type must be BUY or SELL")
        if int(quantity) <= 0:
            raise BrokerSafetyError("quantity must be positive")
        seg = str(contract.get("exchange") or "").strip().lower()
        if seg not in DERIVATIVE_SEGMENTS or not contract.get("symboltoken") or not contract.get("tradingsymbol"):
            raise BrokerSafetyError("Contract has not passed instrument-master validation")

        prod_map = {"INTRADAY": "MIS", "MIS": "MIS", "CARRYFORWARD": "NRML", "NRML": "NRML"}
        product = prod_map.get(str(product_type).upper())
        if not product:
            raise BrokerSafetyError("product_type must map to MIS or NRML")

        type_map = {
            "MARKET": "MKT", "MKT": "MKT",
            "LIMIT": "L", "L": "L",
            "STOPLOSS_LIMIT": "SL", "SL": "SL",
            "STOPLOSS_MARKET": "SL-M", "SL-M": "SL-M",
        }
        otype = type_map.get(str(order_type).upper())
        if not otype:
            raise BrokerSafetyError("Unsupported order_type for Kotak Neo")

        if otype in ("L", "SL") and price <= 0:
            raise BrokerSafetyError("price required for limit / stop-loss-limit orders")
        if otype in ("SL", "SL-M") and trigger_price <= 0:
            raise BrokerSafetyError("trigger_price required for SL / SL-M orders")

        payload = {
            "exchange_segment": seg,
            "product": product,
            "price": str(tick(price)) if otype in ("L", "SL") else "0",
            "order_type": otype,
            "quantity": str(int(quantity)),
            "validity": "DAY",
            "trading_symbol": contract["tradingsymbol"],
            "transaction_type": "B" if side == "BUY" else "S",
            "amo": "NO",
            "disclosed_quantity": "0",
            "trigger_price": str(tick(trigger_price)) if otype in ("SL", "SL-M") else "0",
        }
        if tag:
            payload["tag"] = tag[:20]
        return payload

    def place_order(self, payload: dict, reduce_only: bool = False) -> str:
        if not isinstance(payload, dict):
            raise BrokerSafetyError("Order payload must be a dictionary")
        raw_side = str(payload.get("transaction_type") or "").strip().upper()
        side = {"B": "BUY", "S": "SELL", "BUY": "BUY", "SELL": "SELL"}.get(raw_side)
        if side not in {"BUY", "SELL"}:
            raise BrokerSafetyError(f"Invalid transaction_type in order payload: {raw_side!r}")
        if reduce_only and side != "SELL":
            raise BrokerSafetyError("reduce_only orders must be SELL (long options only)")

        _require_gates(reduce_only)
        try:
            res = self._call("place_order", **payload, retry_on_token_error=False)
        except BrokerSafetyError:
            raise
        except Exception as exc:
            raise OrderOutcomeUnknown(f"place_order outcome is unknown: {type(exc).__name__}: {exc}") from exc

        order_id = None
        if isinstance(res, dict):
            if str(res.get("stat") or "").strip().upper() in {"NOT_OK", "REJECTED", "ERROR"}:
                raise BrokerSafetyError(f"Order rejected by Kotak Neo API: {res!r}")
            order_id = res.get("nOrdNo") or res.get("order_id") or res.get("orderId")
            if not order_id and isinstance(res.get("data"), dict):
                order_id = res["data"].get("nOrdNo") or res["data"].get("order_id")
        if order_id is None or not str(order_id).strip():
            raise OrderOutcomeUnknown(f"No order ID returned by Kotak Neo: {res!r}")
        return str(order_id).strip()

    def modify_order(
        self,
        order_id: str,
        contract: dict | None = None,
        *,
        variety: str = "STOPLOSS",
        order_type: str = "SL",
        product: str = "MIS",
        quantity: int = 0,
        price: float = 0.0,
        trigger_price: float = 0.0,
        tag: str = "",
    ) -> bool:
        _require_gates(True)
        if not order_id:
            raise BrokerSafetyError("modify_order requires an order ID")

        type_map = {
            "MARKET": "MKT", "MKT": "MKT",
            "LIMIT": "L", "L": "L",
            "STOPLOSS_LIMIT": "SL", "SL": "SL",
            "STOPLOSS_MARKET": "SL-M", "SL-M": "SL-M",
        }
        otype = type_map.get(str(order_type).upper(), "SL")

        # kotakneoapi==3.0.13 modify_order signature:
        # (order_id, price, order_type, quantity, validity, trigger_price='0', disclosed_quantity='0', amo='NO')
        params = {
            "order_id": str(order_id),
            "price": str(tick(price)) if otype in ("L", "SL") and price > 0 else "0",
            "order_type": otype,
            "quantity": str(int(quantity)),
            "validity": "DAY",
            "trigger_price": str(tick(trigger_price)) if otype in ("SL", "SL-M") and trigger_price > 0 else "0",
            "disclosed_quantity": "0",
            "amo": "NO",
        }

        with self._order_book_lock:
            self.invalidate_order_book_cache()
            try:
                res = self._call("modify_order", **params, retry_on_token_error=False)
                if isinstance(res, dict):
                    stat_up = str(res.get("stat") or "").strip().upper()
                    if stat_up in {"NOT_OK", "REJECTED", "ERROR"}:
                        log.error("modify_order rejected for order %s: %r", order_id, res)
                        return False
                    return bool(res.get("nOrdNo") or res.get("order_id") or stat_up == "OK")
                return bool(res)
            except Exception as exc:
                log.error("modify_order failed for order %s: %s", order_id, exc)
                return False
            finally:
                self.invalidate_order_book_cache()

    def cancel_order(self, order_id: str, variety: str = "NORMAL") -> bool:
        _require_gates(True)
        if not order_id:
            raise BrokerSafetyError("cancel_order requires an order ID")
        with self._order_book_lock:
            self.invalidate_order_book_cache()
            try:
                res = self._call("cancel_order", order_id=str(order_id), amo="NO", retry_on_token_error=False)
                if isinstance(res, dict):
                    return str(res.get("stat") or "").strip().upper() not in {"NOT_OK", "REJECTED", "ERROR"}
                return bool(res)
            except Exception as exc:
                log.error("cancel_order failed for order %s: %s", order_id, exc)
                return False
            finally:
                self.invalidate_order_book_cache()

    # ── reads ────────────────────────────────────────────────────────────
    def invalidate_order_book_cache(self):
        """Invalidate the cached broker order book."""
        with self._order_book_lock:
            self._order_book_cache = None
            self._order_book_cache_at = 0.0

    def order_book(self, *, force_refresh=False):
        with self._order_book_lock:
            now = time.monotonic()
            if not force_refresh and self._order_book_cache is not None:
                if (now - self._order_book_cache_at) <= self._order_book_cache_ttl:
                    return [dict(row) for row in self._order_book_cache]

            wall_now = time.time()
            if wall_now < self._order_book_backoff_until:
                remaining = int(self._order_book_backoff_until - wall_now) + 1
                raise BrokerSafetyError(
                    f"Order book unavailable during broker backoff; retry in ~{remaining}s"
                )

            try:
                response = self._call("order_report")
                if isinstance(response, dict):
                    if str(response.get("stat") or "").upper() == "NOT_OK":
                        raise BrokerSafetyError(f"order_report failed: {response!r}")
                    data = response.get("data")
                    if data is None:
                        data = []
                elif isinstance(response, list):
                    data = response
                else:
                    raise BrokerSafetyError(f"Invalid order_report response: {response!r}")

                if not isinstance(data, list) or any(not isinstance(row, dict) for row in data):
                    raise BrokerSafetyError("Order book response is not a valid list of dicts")

                validated = [dict(row) for row in data]
                self._order_book_failures = 0
                self._order_book_backoff_until = 0.0
                self._order_book_cache = validated
                self._order_book_cache_at = time.monotonic()
                return [dict(row) for row in validated]
            except Exception as exc:
                self._order_book_cache = None
                self._order_book_cache_at = 0.0
                self._order_book_failures += 1
                delay = min(30 * (2 ** (self._order_book_failures - 1)), 300)
                self._order_book_backoff_until = time.time() + delay
                log.error(
                    "Order book unavailable. Failure=%s Backoff=%ss Error=%s",
                    self._order_book_failures, delay, exc,
                )
                if isinstance(exc, BrokerSafetyError):
                    raise
                raise BrokerSafetyError(f"Order book request failed: {type(exc).__name__}: {exc}") from exc

    def position_book(self) -> list:
        res = self._call("positions")
        if isinstance(res, dict):
            if str(res.get("stat") or "").upper() == "NOT_OK":
                raise BrokerSafetyError(f"positions API failed: {res!r}")
            data = res.get("data")
            if data is None:
                return []
        elif isinstance(res, list):
            data = res
        else:
            raise BrokerSafetyError(f"Invalid positions response type: {type(res).__name__}")

        if not isinstance(data, list) or any(not isinstance(row, dict) for row in data):
            raise BrokerSafetyError("positions response is not a valid list of dicts")

        normalized_rows = []
        for raw in data:
            row = dict(raw)
            buy_qty = _num(row.get("flBuyQty"), int, 0) + _num(row.get("cfBuyQty"), int, 0)
            sell_qty = _num(row.get("flSellQty"), int, 0) + _num(row.get("cfSellQty"), int, 0)
            net_qty = _num(row.get("netqty"), int, buy_qty - sell_qty) if "netqty" in row else (buy_qty - sell_qty)
            row.setdefault("netqty", str(net_qty))
            row.setdefault("net_qty", net_qty)
            row.setdefault("tradingsymbol", str(row.get("trdSym") or row.get("trading_symbol") or ""))
            row.setdefault("symboltoken", str(row.get("tok") or row.get("instrument_token") or ""))
            row.setdefault("exchange", str(row.get("exSeg") or row.get("exchange_segment") or "").lower())
            row.setdefault("product", str(row.get("prod") or row.get("product") or "").upper())
            normalized_rows.append(row)
        return normalized_rows

    @staticmethod
    def _normalise(row: dict) -> dict:
        quantity = _num(row.get("qty") or row.get("quantity") or row.get("orderqty"), int, 0)
        filled = _num(row.get("fldQty") or row.get("filledshares") or row.get("filled"), int, 0)
        raw_side = str(
            row.get("trnsTp") or row.get("trantype") or row.get("transaction_type") or row.get("transactiontype") or ""
        ).strip().upper()
        side = {"B": "BUY", "S": "SELL", "BUY": "BUY", "SELL": "SELL"}.get(raw_side, raw_side)
        raw_type = str(row.get("prcTp") or row.get("order_type") or row.get("ordertype") or "").strip().upper()
        type_norm = {
            "L": "LIMIT",
            "SL": "STOPLOSS_LIMIT",
            "SL-M": "STOPLOSS_MARKET",
            "MKT": "MARKET",
        }.get(raw_type, raw_type)
        trig = _num(row.get("trgPrc") or row.get("trigger_price") or row.get("triggerprice"), float, 0.0)
        variety = "STOPLOSS" if (raw_type in {"SL", "SL-M"} or trig > 0) else str(row.get("variety") or "NORMAL").upper()
        rej = str(row.get("rejRsn") or row.get("text") or "").strip()
        if rej == "--":
            rej = ""
        return {
            "order_id": str(row.get("nOrdNo") or row.get("order_id") or row.get("orderid") or ""),
            "status": norm_status(row.get("ordSt") or row.get("orderstatus") or row.get("status")),
            "filled": filled,
            "quantity": quantity,
            "remaining": max(0, quantity - filled),
            "avg": _num(row.get("avgPrc") or row.get("averageprice"), float, 0.0),
            "tag": str(row.get("tag") or row.get("ordertag") or ""),
            "side": side,
            "symbol": str(row.get("trdSym") or row.get("trading_symbol") or row.get("tradingsymbol") or ""),
            "symboltoken": str(row.get("tok") or row.get("instrument_token") or row.get("symboltoken") or ""),
            "exchange": str(row.get("exSeg") or row.get("exchange_segment") or row.get("exchange") or "").lower(),
            "product": str(row.get("prod") or row.get("product") or row.get("producttype") or "").upper(),
            "text": rej,
            "variety": variety,
            "order_type": type_norm,
            "trigger": trig,
            "price": _num(row.get("prc") or row.get("price"), float, 0.0),
        }

    @staticmethod
    def _same_contract(row: dict, contract: dict) -> bool:
        token = str(contract.get("symboltoken") or "")
        symbol = str(contract.get("tradingsymbol") or "")
        exchange = str(contract.get("exchange") or "").lower()
        row_token = str(row.get("tok") or row.get("instrument_token") or row.get("symboltoken") or "")
        row_symbol = str(row.get("trdSym") or row.get("trading_symbol") or row.get("tradingsymbol") or row.get("symbol") or "")
        row_exchange = str(row.get("exSeg") or row.get("exchange_segment") or row.get("exchange") or "").lower()
        if exchange and row_exchange and exchange != row_exchange:
            return False
        token_match = bool(token and row_token and token == row_token)
        symbol_match = bool(symbol and row_symbol and symbol == row_symbol)
        if row_token and row_symbol and token and symbol:
            return token_match and symbol_match
        return token_match or symbol_match

    def ltp_quote(self, contract: dict) -> dict:
        requested_at = time.time()
        res = self._call(
            "quotes",
            instrument_tokens=[{
                "instrument_token": str(contract["symboltoken"]),
                "exchange_segment": str(contract["exchange"]).lower(),
            }],
            quote_type="ltp",
        )
        received_at = time.time()
        row = res[0] if isinstance(res, list) and res else (
            res.get("data", [{}])[0] if isinstance(res, dict) and isinstance(res.get("data"), list) and res["data"] else {}
        )
        ltp = _num(row.get("ltp") or row.get("last_traded_price"), float, 0.0)
        if not math.isfinite(ltp) or ltp <= 0:
            raise BrokerSafetyError("Kotak Neo returned invalid option LTP")
        feed_ts = row.get("lstup_time") or row.get("ltt") or row.get("exchFeedTime")
        return {
            "ltp": ltp,
            "requested_at_epoch": requested_at,
            "received_at_epoch": received_at,
            "request_latency_s": received_at - requested_at,
            "exchange_feed_time": feed_ts,
            "exchange_trade_time": feed_ts,
            "symbol": contract["tradingsymbol"],
            "symboltoken": contract["symboltoken"],
        }

    def market_quote(self, contract: dict, max_age_s: float = 5.0) -> dict:
        requested_at = time.time()
        seg = str(contract.get("exchange") or "").strip().lower()
        token = str(contract.get("symboltoken") or "").strip()
        symbol = str(contract.get("tradingsymbol") or "").strip()
        if seg not in DERIVATIVE_SEGMENTS or not token or not symbol:
            raise BrokerSafetyError("Invalid contract for Kotak FULL market quote")

        res = self._call(
            "quotes",
            instrument_tokens=[{"instrument_token": token, "exchange_segment": seg}],
            quote_type="all",
        )
        received_at = time.time()
        row = res[0] if isinstance(res, list) and res else (
            res.get("data", [{}])[0] if isinstance(res, dict) and isinstance(res.get("data"), list) and res["data"] else {}
        )
        ltp = _num(row.get("ltp") or row.get("last_traded_price"), float, 0.0)
        if not math.isfinite(ltp) or ltp <= 0:
            raise BrokerSafetyError("Invalid LTP in Kotak Neo quote")

        depth = row.get("depth") if isinstance(row.get("depth"), dict) else {}
        buy_levels = depth.get("buy") if isinstance(depth.get("buy"), list) else []
        sell_levels = depth.get("sell") if isinstance(depth.get("sell"), list) else []
        top_bid = _num(buy_levels[0].get("price"), float, 0.0) if buy_levels and isinstance(buy_levels[0], dict) else 0.0
        top_ask = _num(sell_levels[0].get("price"), float, 0.0) if sell_levels and isinstance(sell_levels[0], dict) else 0.0
        feed_ts = row.get("lstup_time") or row.get("ltt") or datetime.now(ZoneInfo("Asia/Kolkata")).strftime("%H:%M:%S")

        return {
            "ltp": ltp,
            "bid": top_bid or _num(row.get("buy_price") or row.get("bidPrice"), float, 0.0),
            "ask": top_ask or _num(row.get("sell_price") or row.get("askPrice"), float, 0.0),
            "requested_at_epoch": requested_at,
            "received_at_epoch": received_at,
            "request_latency_s": received_at - requested_at,
            "exchange_feed_time": feed_ts,
            "exchange_trade_time": feed_ts,
            "feed_age_s": received_at - requested_at,
            "symbol": symbol,
            "symboltoken": token,
            "exchange": seg,
        }

    def available_cash(self) -> float:
        res = self._call("limits")
        if isinstance(res, dict):
            data = res.get("data") if isinstance(res.get("data"), dict) else res
            cash = _num(
                data.get("Net") or data.get("NetMarginAvailable") or data.get("availablecash") or data.get("net"),
                float,
                -1.0,
            )
            if math.isfinite(cash) and cash >= 0:
                return cash
        raise BrokerSafetyError("Could not read available funds from Kotak Neo")
