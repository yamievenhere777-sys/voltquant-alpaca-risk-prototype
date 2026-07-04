import os
import re
import ssl
import time
import math
import json
import logging
import urllib.request
import urllib.parse
import xml.etree.ElementTree as ET

from html import unescape
from datetime import datetime, timedelta
from collections import defaultdict

import yfinance as yf
import pandas as pd
import numpy as np
import scipy.stats as si
import alpaca_trade_api as tradeapi
import gspread
from oauth2client.service_account import ServiceAccountCredentials


# =========================================================
# 🔧 CONFIG
# =========================================================

# Prefer explicit env vars and support Alpaca's common APCA_* names.
ALPACA_API_KEY = os.getenv("ALPACA_API_KEY") or os.getenv("APCA_API_KEY_ID", "")
ALPACA_SECRET_KEY = os.getenv("ALPACA_SECRET_KEY") or os.getenv("APCA_API_SECRET_KEY", "")
ALPACA_BASE_URL = os.getenv("ALPACA_BASE_URL") or os.getenv("APCA_API_BASE_URL", "https://paper-api.alpaca.markets")

GOOGLE_CREDS_FILE = os.getenv("GOOGLE_CREDS_FILE", "credentials/google_secret_credentials.json")
GOOGLE_SHEET_NAME = os.getenv("GOOGLE_SHEET_NAME", "VoltQuant_Trade_Log")

MODE = os.getenv("VQ_MODE", "paper_all").lower()   # research | paper_top_n | paper_all
TOP_N_PER_CYCLE = int(os.getenv("VQ_TOP_N_PER_CYCLE", "5"))

SCAN_INTERVAL_SECONDS = int(os.getenv("VQ_SCAN_INTERVAL", "60"))
TARGET_DTE = int(os.getenv("VQ_TARGET_DTE", "45"))
RISK_FREE_RATE = float(os.getenv("VQ_RISK_FREE_RATE", "0.042"))

MIN_PRICE = float(os.getenv("VQ_MIN_PRICE", "20.0"))
MIN_OPEN_INTEREST = int(os.getenv("VQ_MIN_OI", "100"))
MIN_BID = float(os.getenv("VQ_MIN_BID", "0.05"))
MIN_ASK = float(os.getenv("VQ_MIN_ASK", "0.10"))
MAX_DEBIT = float(os.getenv("VQ_MAX_DEBIT", "3.00"))
MAX_REL_SPREAD = float(os.getenv("VQ_MAX_REL_SPREAD", "0.20"))

TAKE_PROFIT_PCT = float(os.getenv("VQ_TAKE_PROFIT_PCT", "0.50"))
STOP_LOSS_PCT = float(os.getenv("VQ_STOP_LOSS_PCT", "-0.40"))
TRAIL_ACTIVATION_PCT = float(os.getenv("VQ_TRAIL_ACTIVATION_PCT", "0.25"))
TRAIL_DRAWDOWN_PCT = float(os.getenv("VQ_TRAIL_DRAWDOWN_PCT", "0.10"))

SOFT_WARN_TOTAL_PREMIUM_RISK = float(os.getenv("VQ_SOFT_WARN_RISK", "5000"))

# temporary cooldowns so names are NOT permanently blocked
RECENT_REJECT_COOLDOWN_MIN = int(os.getenv("VQ_REJECT_COOLDOWN_MIN", "45"))
RECENT_CLOSE_COOLDOWN_MIN = int(os.getenv("VQ_CLOSE_COOLDOWN_MIN", "30"))
RECENT_EXEC_COOLDOWN_MIN = int(os.getenv("VQ_EXEC_COOLDOWN_MIN", "15"))

# small blacklist only for obvious garbage tokens
BLACKLIST = {
    "THE", "AND", "FOR", "WITH", "FROM", "NEWS", "STOCK", "SHARES",
    "NYSE", "NASDAQ", "AMEX", "ETF", "CEO", "FDA", "SEC", "FOMC",
    "USA", "WSJ", "HTTP", "HTTPS", "WWW", "IPO", "US", "CNBC"
}

GEO_MACRO_WATCHLIST = [
    "ZIM", "CCJ", "PLTR", "URNM", "GLD", "SPY", "TSM", "RTX", "XLE", "TLT", "FCX"
]

TERMINAL_STATES = {"filled", "canceled", "expired", "rejected"}
ALLOWED_ALPACA_ASSET_CLASS = {"us_equity"}
ALLOWED_YAHOO_QUOTE_TYPES = {"EQUITY", "ETF"}

# common aliases for stubborn names
COMMON_COMPANY_ALIASES = {
    "APPLE": "AAPL",
    "APPLE INC": "AAPL",
    "MICROSOFT": "MSFT",
    "MICROSOFT CORP": "MSFT",
    "NVIDIA": "NVDA",
    "NVIDIA CORP": "NVDA",
    "GOOGLE": "GOOGL",
    "ALPHABET": "GOOGL",
    "AMAZON": "AMZN",
    "AMAZON COM": "AMZN",
    "META": "META",
    "META PLATFORMS": "META",
    "TESLA": "TSLA",
    "PALANTIR": "PLTR",
    "PALANTIR TECHNOLOGIES": "PLTR",
    "PINTEREST": "PINS",
    "PINTEREST INC": "PINS",
    "BIO TECHNE": "TECH",
    "BIO-TECHNE": "TECH",
    "GENERAL MILLS": "GIS",
    "ATT": "T",
    "AT T": "T",
    "HSBC": "HSBC",
    "ADIDAS": "ADDYY",
    "BARCLAYS": "BCS",
    "ROLLS ROYCE": "RYCEY",
    "KEYSIGHT TECHNOLOGIES": "KEYS",
    "FAIR ISAAC": "FICO",
    "AIR CANADA": "ACDVF",
}


# =========================================================
# 🧾 LOGGING
# =========================================================

logging.basicConfig(level=logging.INFO, format="%(message)s")
logger = logging.getLogger("voltquant")


# =========================================================
# 🌍 GLOBAL STATE
# =========================================================

alpaca = None
trade_sheet = None
candidate_sheet = None
rejection_sheet = None
execution_sheet = None

session_open_tickers = set()
strategy_state = {}
verified_symbol_universe = {}
verified_name_rows = []

price_history_cache = {}
options_chain_cache = {}
company_resolve_cache = {}
article_fetch_cache = {}
recent_symbol_events = {}


# =========================================================
# 🔌 CONNECTIONS
# =========================================================

ctx = ssl.create_default_context()

def connect_alpaca():
    global alpaca
    try:
        alpaca = tradeapi.REST(
            ALPACA_API_KEY,
            ALPACA_SECRET_KEY,
            ALPACA_BASE_URL,
            api_version="v2"
        )
        account = alpaca.get_account()
        logger.info(f"✅ Alpaca connected. Buying Power: ${account.buying_power}")
    except Exception as e:
        logger.info(f"❌ Alpaca connection failed: {e}")
        alpaca = None

def ensure_sheet_headers(sheet, headers):
    try:
        existing = sheet.get_all_values()
        if not existing or not existing[0] or existing[0] != headers:
            sheet.clear()
            sheet.insert_row(headers, 1)
    except Exception as e:
        logger.info(f"❌ Failed ensuring sheet headers: {e}")

def connect_google_sheets():
    global trade_sheet, candidate_sheet, rejection_sheet, execution_sheet
    try:
        scope = [
            "https://spreadsheets.google.com/feeds",
            "https://www.googleapis.com/auth/drive"
        ]
        creds = ServiceAccountCredentials.from_json_keyfile_name(GOOGLE_CREDS_FILE, scope)
        g_client = gspread.authorize(creds)
        workbook = g_client.open(GOOGLE_SHEET_NAME)

        try:
            trade_sheet = workbook.worksheet("Trades")
        except Exception:
            trade_sheet = workbook.add_worksheet(title="Trades", rows=3000, cols=24)

        try:
            candidate_sheet = workbook.worksheet("Candidates")
        except Exception:
            candidate_sheet = workbook.add_worksheet(title="Candidates", rows=8000, cols=35)

        try:
            rejection_sheet = workbook.worksheet("Rejections")
        except Exception:
            rejection_sheet = workbook.add_worksheet(title="Rejections", rows=8000, cols=20)

        try:
            execution_sheet = workbook.worksheet("Executions")
        except Exception:
            execution_sheet = workbook.add_worksheet(title="Executions", rows=8000, cols=20)

        ensure_sheet_headers(trade_sheet, [
            "Timestamp", "Ticker", "Company", "Strategy", "Target DTE", "Structure",
            "Risk (Cost)", "Max Profit", "R:R Ratio", "Win Prob (POP)",
            "IV", "RV", "Event Tag", "Headline", "Mode", "Status", "Actual P&L",
            "Exit Reason", "MFE", "MAE", "Entry Time", "Exit Time"
        ])

        ensure_sheet_headers(candidate_sheet, [
            "Timestamp", "Ticker", "Source Bucket", "Headline", "Event Tag", "Headline Score",
            "Resolve Source", "Price", "Expiry", "DTE", "Type", "Buy Strike", "Sell Strike",
            "Buy Ask", "Sell Bid", "Net Debit", "Max Profit", "RR Ratio",
            "POP", "IV", "RV", "Vol Edge (RV-IV)", "Spread Penalty", "Composite Score",
            "Strategy", "Structure", "Mode", "Decision"
        ])

        ensure_sheet_headers(rejection_sheet, [
            "Timestamp", "Ticker", "Source Bucket", "Headline", "Reason", "Resolve Source", "Price",
            "IV", "RV", "Mode"
        ])

        ensure_sheet_headers(execution_sheet, [
            "Timestamp", "Ticker", "Symbol", "Side", "Qty", "Order Type", "Limit Price",
            "Mode", "Status", "Filled Avg Price", "Order ID", "Notes"
        ])

        logger.info("✅ Google Sheets connected")
    except Exception as e:
        logger.info(f"❌ Google Sheets connection failed: {e}")
        trade_sheet = None
        candidate_sheet = None
        rejection_sheet = None
        execution_sheet = None


# =========================================================
# 🛠️ HELPERS
# =========================================================

def now_str():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

def now_dt():
    return datetime.now()

def clear_screen():
    os.system("cls" if os.name == "nt" else "clear")

def safe_float(x, default=0.0):
    try:
        return float(x)
    except Exception:
        return default

def safe_int(x, default=0):
    try:
        return int(float(x))
    except Exception:
        return default

def relative_spread(bid, ask):
    if ask <= 0:
        return math.inf
    return max(0.0, ask - bid) / ask

def normalize_company_name(name: str) -> str:
    if not name:
        return ""
    n = unescape(str(name)).upper()
    n = re.sub(r"[^A-Z0-9&.\- ]+", " ", n)
    n = re.sub(r"\s+", " ", n).strip()
    return n

def clean_company_suffixes(name: str) -> str:
    if not name:
        return ""
    n = normalize_company_name(name)
    suffixes = {
        "INC", "INC.", "CORP", "CORPORATION", "CO", "CO.", "COMPANY",
        "GROUP", "HOLDINGS", "HOLDING", "TECHNOLOGIES", "TECHNOLOGY",
        "THERAPEUTICS", "BIOSCIENCES", "PHARMACEUTICALS",
        "LIMITED", "LTD", "LTD.", "PLC", "SA", "NV", "AG"
    }
    parts = n.split()
    while parts and parts[-1] in suffixes:
        parts.pop()
    return " ".join(parts).strip()

def build_occ_symbol(ticker, expiry_str, strike, option_type="C"):
    date_str = datetime.strptime(expiry_str, "%Y-%m-%d").strftime("%y%m%d")
    strike_str = f"{int(round(strike * 1000)):08d}"
    return f"{ticker}{date_str}{option_type}{strike_str}"

def calc_yang_zhang(price_data, window=30):
    try:
        if len(price_data) < window:
            return None
        df = price_data.tail(window).copy()
        log_ho = np.log(df["High"] / df["Open"])
        log_lo = np.log(df["Low"] / df["Open"])
        log_co = np.log(df["Close"] / df["Open"])
        log_oc = np.log(df["Open"] / df["Close"].shift(1))
        vol_o = log_oc.var()
        vol_c = log_co.var()
        vol_rs = (log_ho * (log_ho - log_co) + log_lo * (log_lo - log_co)).mean()
        n = window
        k = 0.34 / (1.34 + (n + 1) / (n - 1))
        yz_var = vol_o + k * vol_c + (1 - k) * vol_rs
        return float(np.sqrt(yz_var * 252))
    except Exception as e:
        logger.info(f"❌ Yang-Zhang calc failed: {e}")
        return None

def black_scholes(S, K, T, r, sigma, opt_type="C"):
    try:
        if T <= 0 or sigma <= 0 or S <= 0 or K <= 0:
            return 0.0
        d1 = (np.log(S / K) + (r + 0.5 * sigma**2) * T) / (sigma * np.sqrt(T))
        d2 = d1 - sigma * np.sqrt(T)
        if opt_type == "C":
            return float(S * si.norm.cdf(d1) - K * np.exp(-r * T) * si.norm.cdf(d2))
        return float(K * np.exp(-r * T) * si.norm.cdf(-d2) - S * si.norm.cdf(-d1))
    except Exception:
        return 0.0

def choose_best_expiry(expirations, target_dte):
    today = datetime.now().date()
    target_date = today + timedelta(days=target_dte)
    return min(
        expirations,
        key=lambda d: abs((datetime.strptime(d, "%Y-%m-%d").date() - target_date).days)
    )

def score_candidate(rr_ratio, pop_percentage, spread_penalty, yz_rv, buy_iv, headline_score, days_to_expiry):
    vol_score = max(-20, min(20, (yz_rv - buy_iv) * 100))
    dte_penalty = 5 if days_to_expiry < 14 else 0
    return (rr_ratio * 5) + pop_percentage - spread_penalty + vol_score + headline_score - dte_penalty


# =========================================================
# 🧠 COOLDOWN / MEMORY
# =========================================================

def set_symbol_cooldown(ticker: str, reason: str, minutes: int):
    recent_symbol_events[ticker.upper()] = {
        "reason": reason,
        "expires_at": now_dt() + timedelta(minutes=minutes)
    }

def cleanup_symbol_cooldowns():
    expired = []
    for ticker, meta in recent_symbol_events.items():
        if now_dt() >= meta["expires_at"]:
            expired.append(ticker)
    for ticker in expired:
        recent_symbol_events.pop(ticker, None)

def is_symbol_temporarily_blocked(ticker: str):
    cleanup_symbol_cooldowns()
    t = ticker.upper().strip()
    if t in session_open_tickers:
        return True, "open_position_locked"
    if t in recent_symbol_events:
        return True, recent_symbol_events[t]["reason"]
    return False, ""

def refresh_open_ticker_memory():
    session_open_tickers.clear()
    if alpaca is None:
        return
    try:
        positions = alpaca.list_positions()
        grouped = group_option_positions(positions)
        for ticker in grouped.keys():
            session_open_tickers.add(ticker)
    except Exception as e:
        logger.info(f"❌ Failed refreshing open ticker memory: {e}")


# =========================================================
# 📋 LOG HELPERS
# =========================================================

def log_execution_row(row):
    if not execution_sheet:
        return
    try:
        execution_sheet.append_row(row)
    except Exception as e:
        logger.info(f"❌ Failed to log execution row: {e}")

def log_trade_row(row):
    if not trade_sheet:
        return
    try:
        trade_sheet.append_row(row)
    except Exception as e:
        logger.info(f"❌ Failed to log trade row: {e}")

def log_candidate_row(row):
    if not candidate_sheet:
        return
    try:
        candidate_sheet.append_row(row)
    except Exception as e:
        logger.info(f"❌ Failed to log candidate row: {e}")

def log_rejection_row(row):
    if not rejection_sheet:
        return
    try:
        rejection_sheet.append_row(row)
    except Exception as e:
        logger.info(f"❌ Failed to log rejection row: {e}")

def update_latest_open_trade(ticker, status, actual_pl, exit_reason="", mfe="", mae="", exit_time=""):
    if not trade_sheet:
        return
    try:
        tickers = trade_sheet.col_values(2)
        statuses = trade_sheet.col_values(16)
        row_to_update = None
        for i in range(len(tickers), 1, -1):
            if tickers[i - 1] == ticker and statuses[i - 1] in {
                "EXECUTED", "EXECUTED_SPREAD", "EXECUTED_LONG_ONLY_FALLBACK"
            }:
                row_to_update = i
                break
        if row_to_update:
            trade_sheet.update_cell(row_to_update, 16, status)
            trade_sheet.update_cell(row_to_update, 17, actual_pl)
            if exit_reason:
                trade_sheet.update_cell(row_to_update, 18, exit_reason)
            if mfe != "":
                trade_sheet.update_cell(row_to_update, 19, mfe)
            if mae != "":
                trade_sheet.update_cell(row_to_update, 20, mae)
            if exit_time:
                trade_sheet.update_cell(row_to_update, 22, exit_time)
    except Exception as e:
        logger.info(f"❌ Failed to update latest open trade: {e}")


# =========================================================
# 🧩 OPTION POSITION DETECTION / GROUPING
# =========================================================

def looks_like_occ_option_symbol(symbol: str) -> bool:
    if not symbol or not isinstance(symbol, str):
        return False
    return bool(re.match(r"^[A-Z]{1,6}\d{6}[CP]\d{8}$", symbol))

def is_option_position(pos) -> bool:
    asset_class = str(getattr(pos, "asset_class", "") or "").lower()
    symbol = str(getattr(pos, "symbol", "") or "")
    asset_id = str(getattr(pos, "asset_id", "") or "")
    exchange = str(getattr(pos, "exchange", "") or "").lower()

    if asset_class in {"us_option", "option", "options"}:
        return True
    if looks_like_occ_option_symbol(symbol):
        return True
    if "option" in asset_id.lower():
        return True
    if exchange == "opra":
        return True
    return False

def base_ticker_from_occ(symbol: str) -> str:
    m = re.match(r"^([A-Z]{1,6})\d{6}[CP]\d{8}$", symbol)
    if m:
        return m.group(1)
    m = re.match(r"^([A-Z]+)", symbol)
    if m:
        return m.group(1)
    raise ValueError(f"Could not parse OCC root from {symbol}")

def group_option_positions(positions):
    grouped = defaultdict(list)
    raw_count = 0
    opt_count = 0

    for pos in positions:
        raw_count += 1
        if not is_option_position(pos):
            continue
        opt_count += 1
        try:
            grouped[base_ticker_from_occ(getattr(pos, "symbol", ""))].append(pos)
        except Exception as e:
            logger.info(f"⚠️ Could not group option symbol {getattr(pos, 'symbol', 'UNKNOWN')}: {e}")

    logger.info(f"🧩 Position scan: {raw_count} total broker positions | {opt_count} option positions classified | {len(grouped)} grouped tickers")
    return grouped


# =========================================================
# ✅ VERIFIED SYMBOL UNIVERSE
# =========================================================

def build_verified_symbol_universe():
    global verified_symbol_universe, verified_name_rows
    verified_symbol_universe = {}
    verified_name_rows = []

    if alpaca is None:
        return

    try:
        assets = alpaca.list_assets(status="active")
        count = 0

        for a in assets:
            try:
                symbol = str(getattr(a, "symbol", "")).upper().strip()
                tradable = bool(getattr(a, "tradable", False))
                asset_class = str(getattr(a, "asset_class", "")).lower()
                name = str(getattr(a, "name", "")).strip()

                if not symbol or not tradable:
                    continue
                if asset_class not in ALLOWED_ALPACA_ASSET_CLASS:
                    continue
                if not re.fullmatch(r"[A-Z.\-]{1,8}", symbol):
                    continue

                norm_name = normalize_company_name(name)
                stripped_name = clean_company_suffixes(name)

                verified_symbol_universe[symbol] = {
                    "symbol": symbol,
                    "name": name,
                    "asset_class": asset_class,
                    "tradable": tradable
                }

                verified_name_rows.append({
                    "symbol": symbol,
                    "name": name,
                    "norm_name": norm_name,
                    "stripped_name": stripped_name,
                    "tokens": set(stripped_name.split()) if stripped_name else set()
                })
                count += 1

            except Exception:
                continue

        logger.info(f"✅ Verified symbol universe loaded: {count} tradable US symbols")
    except Exception as e:
        logger.info(f"❌ Failed to build verified symbol universe: {e}")

def symbol_in_verified_universe(symbol: str) -> bool:
    return symbol.upper().strip() in verified_symbol_universe


# =========================================================
# 📰 HEADLINE / ARTICLE PARSING
# PRIORITY:
# 1 explicit ticker in headline
# 2 company name in headline
# 3 explicit ticker in article body
# 4 company name in article body
# then verify tradable + price history + options
# =========================================================

def looks_like_valid_news_ticker(ticker: str) -> bool:
    if not ticker:
        return False

    t = str(ticker).strip().upper()

    if t in BLACKLIST:
        return False

    if len(t) < 1 or len(t) > 6:
        return False

    if not re.fullmatch(r"[A-Z]{1,6}", t):
        return False

    return True

def has_valid_price_history(ticker: str, min_rows: int = 30) -> bool:
    t = ticker.upper().strip()
    if t in price_history_cache:
        return price_history_cache[t]
    try:
        hist = yf.Ticker(t).history(period="3mo", auto_adjust=False)
        ok = hist is not None and not hist.empty and len(hist) >= min_rows
        price_history_cache[t] = ok
        return ok
    except Exception:
        price_history_cache[t] = False
        return False

def has_options_chain(ticker: str) -> bool:
    t = ticker.upper().strip()
    if t in options_chain_cache:
        return options_chain_cache[t]
    try:
        stock = yf.Ticker(t)
        exps = stock.options
        ok = bool(exps and len(exps) > 0)
        options_chain_cache[t] = ok
        return ok
    except Exception:
        options_chain_cache[t] = False
        return False

def is_verified_tradeable_optionable_symbol(symbol: str) -> bool:
    t = symbol.upper().strip()

    if not looks_like_valid_news_ticker(t):
        return False

    if has_valid_price_history(t) and has_options_chain(t):
        return True

    if symbol_in_verified_universe(t):
        return True

    return False

def fetch_url_text(url: str, timeout: int = 8) -> str:
    if not url:
        return ""
    if url in article_fetch_cache:
        return article_fetch_cache[url]
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, context=ctx, timeout=timeout) as resp:
            text = resp.read().decode("utf-8", errors="ignore")
        article_fetch_cache[url] = text
        return text
    except Exception:
        article_fetch_cache[url] = ""
        return ""

def strip_html(html: str) -> str:
    if not html:
        return ""
    text = re.sub(r"(?is)<script.*?>.*?</script>", " ", html)
    text = re.sub(r"(?is)<style.*?>.*?</style>", " ", text)
    text = re.sub(r"(?is)<[^>]+>", " ", text)
    text = unescape(text)
    text = re.sub(r"\s+", " ", text).strip()
    return text

def extract_article_text_from_html(html: str) -> str:
    if not html:
        return ""

    try:
        json_ld_blocks = re.findall(
            r'(?is)<script[^>]*type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
            html
        )
        chunks = []
        for block in json_ld_blocks:
            try:
                data = json.loads(block)
                stack = data if isinstance(data, list) else [data]
                for item in stack:
                    if isinstance(item, dict):
                        for key in ("articleBody", "description", "headline"):
                            val = item.get(key)
                            if isinstance(val, str) and len(val) > 40:
                                chunks.append(val)
            except Exception:
                pass
        if chunks:
            return " ".join(chunks)
    except Exception:
        pass

    meta_hits = re.findall(
        r'(?is)<meta[^>]+(?:name|property)=["\'](?:description|og:description|twitter:description)["\'][^>]+content=["\'](.*?)["\']',
        html
    )
    if meta_hits:
        return " ".join(meta_hits)

    return strip_html(html)

def extract_google_news_redirect_url(link: str) -> str:
    try:
        if not link:
            return ""
        parsed = urllib.parse.urlparse(link)
        qs = urllib.parse.parse_qs(parsed.query)
        if "url" in qs and qs["url"]:
            return qs["url"][0]
        return link
    except Exception:
        return link or ""

def resolve_rss_item_article_url(item) -> str:
    try:
        link_node = item.find("link")
        if link_node is None or not link_node.text:
            return ""
        return extract_google_news_redirect_url(link_node.text.strip())
    except Exception:
        return ""

def infer_explicit_tickers_from_text(text: str, max_candidates: int = 8):
    if not text:
        return []
    candidates = []
    patterns = [
        r'\b(?:NASDAQ|NYSE|AMEX|NYSEARCA|OTC)\s*[:\-]?\s*([A-Z]{1,6})\b',
        r'\(([A-Z]{1,6})\)\s*(?:stock|shares|share|ticker)?\b',
        r'\b(?:ticker|symbol)\s*[:\-]?\s*([A-Z]{1,6})\b',
        r'\b([A-Z]{1,6})\s+\((?:NASDAQ|NYSE|AMEX)\)\b',
    ]
    for pat in patterns:
        for match in re.findall(pat, text):
            t = match.strip().upper()
            if looks_like_valid_news_ticker(t):
                candidates.append(t)

    seen = set()
    out = []
    for t in candidates:
        if t not in seen:
            seen.add(t)
            out.append(t)
        if len(out) >= max_candidates:
            break
    return out

def extract_company_name_candidates(text: str, max_candidates: int = 12):
    if not text:
        return []

    candidates = []

    patterns = [
        r'\b([A-Z][a-zA-Z&.\-]+(?:\s+[A-Z][a-zA-Z&.\-]+){0,6})\s*\(([A-Z]{1,6})\)',
        r'\b([A-Z][a-zA-Z&.\-]+(?:\s+[A-Z][a-zA-Z&.\-]+){0,6})\s*\((?:NASDAQ|NYSE|AMEX)',
        r'\b([A-Z][a-zA-Z&.\-]+(?:\s+[A-Z][a-zA-Z&.\-]+){0,6}\s(?:Inc\.?|Corp\.?|Corporation|Company|Group|Holdings|Technologies|Therapeutics|Biosciences|Pharmaceuticals|Limited|Ltd\.?))\b',
        r'\b(?:shares of|stock of|maker of|owner of|operator of)\s+([A-Z][a-zA-Z&.\-]+(?:\s+[A-Z][a-zA-Z&.\-]+){0,6})\b',
    ]

    for pat in patterns:
        for match in re.findall(pat, text):
            if isinstance(match, tuple):
                company = match[0]
            else:
                company = match

            cleaned = clean_company_suffixes(company)
            if cleaned and len(cleaned) >= 3:
                candidates.append(cleaned)

    for m in re.findall(r'\b[A-Z][a-zA-Z&.\-]+(?:\s+[A-Z][a-zA-Z&.\-]+){0,4}\b', text):
        cleaned = clean_company_suffixes(m)
        if cleaned and len(cleaned) >= 3:
            candidates.append(cleaned)

    seen = set()
    out = []
    for c in candidates:
        c_norm = normalize_company_name(c)
        if c_norm in BLACKLIST:
            continue
        if c_norm not in seen:
            seen.add(c_norm)
            out.append(c_norm)
        if len(out) >= max_candidates:
            break

    return out

def resolve_company_name_against_verified_universe(name: str):
    q = normalize_company_name(name)
    if not q:
        return None

    if q in company_resolve_cache:
        return company_resolve_cache[q]

    exact = []
    partial = []

    for symbol, meta in verified_symbol_universe.items():
        asset_name = normalize_company_name(meta.get("name", ""))
        if not asset_name:
            continue

        if q == asset_name:
            exact.append(symbol)
        elif q in asset_name or asset_name in q:
            partial.append(symbol)

    if exact:
        company_resolve_cache[q] = exact[0]
        return exact[0]
    if partial:
        company_resolve_cache[q] = partial[0]
        return partial[0]

    company_resolve_cache[q] = None
    return None

def yahoo_search_symbol(query: str):
    q = normalize_company_name(query)
    if not q:
        return None

    cache_key = f"YAHOO::{q}"
    if cache_key in company_resolve_cache:
        return company_resolve_cache[cache_key]

    try:
        url = "https://query1.finance.yahoo.com/v1/finance/search?q=" + urllib.parse.quote(q)
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, context=ctx, timeout=8) as resp:
            raw = resp.read().decode("utf-8", errors="ignore")

        data = json.loads(raw)
        quotes = data.get("quotes", [])

        ranked = []
        q_norm = normalize_company_name(q)

        for item in quotes:
            symbol = str(item.get("symbol", "")).upper().strip()
            quote_type = str(item.get("quoteType", "")).upper().strip()
            shortname = normalize_company_name(item.get("shortname", "") or "")
            longname = normalize_company_name(item.get("longname", "") or "")

            if quote_type and quote_type not in ALLOWED_YAHOO_QUOTE_TYPES:
                continue
            if not looks_like_valid_news_ticker(symbol):
                continue

            if q_norm and q_norm == shortname:
                name_score = 100
            elif q_norm and q_norm == longname:
                name_score = 95
            elif q_norm and q_norm in shortname:
                name_score = 85
            elif q_norm and q_norm in longname:
                name_score = 80
            else:
                name_score = 50

            ranked.append((name_score, symbol))

        ranked.sort(reverse=True)

        for _, symbol in ranked:
            if has_valid_price_history(symbol) and has_options_chain(symbol):
                company_resolve_cache[cache_key] = symbol
                return symbol

        for _, symbol in ranked:
            if has_valid_price_history(symbol):
                company_resolve_cache[cache_key] = symbol
                return symbol

    except Exception as e:
        logger.info(f"⚠️ Yahoo search symbol resolver error for {q}: {e}")

    company_resolve_cache[cache_key] = None
    return None

def resolve_company_name_to_ticker(company_name: str):
    cleaned = clean_company_suffixes(company_name)
    if not cleaned:
        return None

    symbol = resolve_company_name_against_verified_universe(cleaned)
    if symbol and is_verified_tradeable_optionable_symbol(symbol):
        return symbol

    symbol = yahoo_search_symbol(cleaned)
    if symbol and is_verified_tradeable_optionable_symbol(symbol):
        return symbol

    return None

def resolve_best_symbol(item, title: str):
    article_url = resolve_rss_item_article_url(item)
    html = fetch_url_text(article_url, timeout=8) if article_url else ""
    article_text = extract_article_text_from_html(html)

    # 1 explicit ticker in headline
    for sym in infer_explicit_tickers_from_text(title, max_candidates=8):
        if is_verified_tradeable_optionable_symbol(sym):
            return sym, "headline_explicit_ticker", article_url, article_text

    # 2 company name in headline
    for company in extract_company_name_candidates(title, max_candidates=8):
        sym = resolve_company_name_to_ticker(company)
        if sym:
            return sym, "headline_company_name", article_url, article_text

    # 3 explicit ticker in article body
    for sym in infer_explicit_tickers_from_text(article_text, max_candidates=8):
        if is_verified_tradeable_optionable_symbol(sym):
            return sym, "article_explicit_ticker", article_url, article_text

    # 4 company name in article body
    for company in extract_company_name_candidates(article_text, max_candidates=10):
        sym = resolve_company_name_to_ticker(company)
        if sym:
            return sym, "article_company_name", article_url, article_text

    return None, "unresolved", article_url, article_text


# =========================================================
# 📰 NEWS / HOUND
# =========================================================

POSITIVE_KEYWORDS = {
    "beat": 3, "beats": 3, "upgrade": 3, "upgraded": 3, "buyback": 4,
    "repurchase": 4, "surge": 2, "record": 2, "guidance raised": 4,
    "raises guidance": 4, "institutional buying": 3, "partnership": 2,
    "contract": 2, "approval": 4, "wins": 2, "strong": 1, "growth": 1
}

NEGATIVE_KEYWORDS = {
    "downgrade": -4, "downgraded": -4, "miss": -3, "misses": -3,
    "lawsuit": -4, "probe": -4, "delay": -3, "cuts guidance": -4,
    "guidance cut": -4, "offering": -3, "dilution": -4, "fraud": -5,
    "warns": -3, "warning": -3
}

EVENT_TAG_RULES = {
    "earnings": ["earnings", "guidance", "beat", "miss"],
    "buyback": ["buyback", "repurchase"],
    "analyst": ["upgrade", "downgrade", "price target"],
    "deal": ["merger", "acquisition", "deal", "partnership", "contract"],
    "regulatory": ["approval", "fda", "probe", "lawsuit", "sec"],
    "institutional": ["institutional", "hedge fund", "stake"],
    "macro": ["fed", "inflation", "tariff", "war", "oil", "rates", "treasury"]
}

def score_headline(title: str) -> int:
    t = title.lower()
    score = 0
    for word, pts in POSITIVE_KEYWORDS.items():
        if word in t:
            score += pts
    for word, pts in NEGATIVE_KEYWORDS.items():
        if word in t:
            score += pts
    return score

def classify_event_tag(title: str) -> str:
    t = title.lower()
    for tag, keywords in EVENT_TAG_RULES.items():
        if any(k in t for k in keywords):
            return tag.upper()
    return "GENERAL"

def multi_source_hound(
    keywords="Earnings Beat OR Upgraded OR Share Buyback OR Institutional Buying",
    limit_per_source=12
):
    logger.info("🐕 THE HOUND: scanning sources for catalysts...")
    found = []

    q_general = urllib.parse.quote(f"{keywords} stock market")
    q_yahoo = urllib.parse.quote(keywords)

    urls = [
        ("Google", f"https://news.google.com/rss/search?q={q_general}&hl=en-US&gl=US&ceid=US:en"),
        ("Yahoo", f"https://news.google.com/rss/search?q={q_yahoo}+site:finance.yahoo.com&hl=en-US&gl=US&ceid=US:en")
    ]

    seen_titles = set()
    seen_tickers = set()

    for source_name, url in urls:
        try:
            time.sleep(0.5)
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            response = urllib.request.urlopen(req, context=ctx, timeout=10)
            xml_data = response.read()
            root = ET.fromstring(xml_data)

            source_count = 0

            for item in root.findall("./channel/item"):
                try:
                    title_node = item.find("title")
                    if title_node is None or not title_node.text:
                        continue

                    title = title_node.text.strip()
                    if title in seen_titles:
                        continue
                    seen_titles.add(title)

                    headline_score = score_headline(title)
                    event_tag = classify_event_tag(title)

                    best_ticker, resolve_source, article_url, article_text = resolve_best_symbol(item, title)

                    if not best_ticker:
                        continue

                    blocked, block_reason = is_symbol_temporarily_blocked(best_ticker)
                    if blocked:
                        logger.info(f"⛔ HOUND SKIP {best_ticker}: {block_reason}")
                        continue

                    if best_ticker in seen_tickers:
                        continue

                    seen_tickers.add(best_ticker)

                    found.append({
                        "ticker": best_ticker,
                        "headline": title,
                        "headline_score": headline_score,
                        "event_tag": event_tag,
                        "source_bucket": "NEWS",
                        "source_name": source_name,
                        "resolve_source": resolve_source,
                        "article_url": article_url,
                        "article_text": article_text[:2000] if article_text else "",
                    })

                    source_count += 1
                    logger.info(
                        f"📰 [{source_name}] {best_ticker} | via={resolve_source} | "
                        f"tag={event_tag} | score={headline_score} | {title}"
                    )

                    if source_count >= limit_per_source:
                        break

                except Exception as inner_e:
                    logger.info(f"⚠️ Hound item error: {inner_e}")
                    continue

        except Exception as e:
            logger.info(f"❌ Hound error on {source_name}: {e}")

    return found


# =========================================================
# 📊 CANDIDATE ENGINE
# =========================================================

def reject_candidate(ticker, source_bucket, headline, reason, resolve_source="", price="", iv="", rv=""):
    logger.info(f"⛔ REJECTED {ticker}: {reason}")
    log_rejection_row([now_str(), ticker, source_bucket, headline, reason, resolve_source, price, iv, rv, MODE])

def build_candidate_record(
    ticker_symbol, company_name, current_price, best_expiry, days_to_expiry,
    headline, headline_score, event_tag, source_bucket, resolve_source, best_trade
):
    if best_trade["rr_ratio"] >= 5.0 and best_trade["buy_a"] <= 1.50 and best_trade["iv"] <= best_trade["rv"]:
        strategy = f"LONG {best_trade['type']}"
        structure_text = f"Buy {best_trade['buy_s']}{best_trade['type']}"
    else:
        strategy = "BULL CALL SPREAD" if best_trade["type"] == "C" else "BEAR PUT SPREAD"
        structure_text = f"Buy {best_trade['buy_s']}{best_trade['type']} / Sell {best_trade['sell_s']}{best_trade['type']}"

    return {
        "timestamp": now_str(),
        "ticker": ticker_symbol,
        "company_name": company_name,
        "source_bucket": source_bucket,
        "headline": headline,
        "headline_score": headline_score,
        "event_tag": event_tag,
        "resolve_source": resolve_source,
        "price": current_price,
        "expiry": best_expiry,
        "dte": days_to_expiry,
        "type": best_trade["type"],
        "buy_s": best_trade["buy_s"],
        "sell_s": best_trade["sell_s"],
        "buy_a": best_trade["buy_a"],
        "sell_b": best_trade["sell_b"],
        "cost": best_trade["cost"],
        "profit": best_trade["profit"],
        "rr_ratio": best_trade["rr_ratio"],
        "pop": best_trade["pop"],
        "iv": best_trade["iv"],
        "rv": best_trade["rv"],
        "vol_edge": best_trade["rv"] - best_trade["iv"],
        "spread_penalty": best_trade["spread_penalty"],
        "score": best_trade["score"],
        "strategy": strategy,
        "structure_text": structure_text,
    }

def quant_engine(
    ticker_symbol, source_bucket="WATCHLIST", headline="", headline_score=0,
    event_tag="WATCHLIST", resolve_source="watchlist", target_dte=TARGET_DTE, silent_rejects=False
):
    blocked, block_reason = is_symbol_temporarily_blocked(ticker_symbol)
    if blocked:
        reject_candidate(ticker_symbol, source_bucket, headline, block_reason, resolve_source=resolve_source)
        return None

    try:
        stock = yf.Ticker(ticker_symbol)
        history = stock.history(period="3mo", auto_adjust=False)

        if history.empty or len(history) < 30:
            reject_candidate(ticker_symbol, source_bucket, headline, "insufficient_price_history", resolve_source=resolve_source)
            set_symbol_cooldown(ticker_symbol, "recent_reject_insufficient_history", RECENT_REJECT_COOLDOWN_MIN)
            return None

        current_price = round(float(history["Close"].iloc[-1]), 2)
        if current_price < MIN_PRICE:
            reject_candidate(ticker_symbol, source_bucket, headline, "price_below_minimum", resolve_source=resolve_source, price=current_price)
            set_symbol_cooldown(ticker_symbol, "recent_reject_price_below_min", RECENT_REJECT_COOLDOWN_MIN)
            return None

        yz_rv = calc_yang_zhang(history, window=30)
        if not yz_rv:
            reject_candidate(ticker_symbol, source_bucket, headline, "rv_calc_failed", resolve_source=resolve_source, price=current_price)
            set_symbol_cooldown(ticker_symbol, "recent_reject_rv_failed", RECENT_REJECT_COOLDOWN_MIN)
            return None

        expirations = stock.options
        if not expirations:
            reject_candidate(ticker_symbol, source_bucket, headline, "no_option_expirations", resolve_source=resolve_source, price=current_price, rv=yz_rv)
            set_symbol_cooldown(ticker_symbol, "recent_reject_no_options", RECENT_REJECT_COOLDOWN_MIN)
            return None

        best_expiry = choose_best_expiry(expirations, target_dte)
        expiry_date = datetime.strptime(best_expiry, "%Y-%m-%d").date()
        today = datetime.now().date()
        days_to_expiry = max((expiry_date - today).days, 1)
        T_years = days_to_expiry / 365.0

        opt_chain = stock.option_chain(best_expiry)
        best_trade = None

        for opt_type, chain in [("C", opt_chain.calls), ("P", opt_chain.puts)]:
            if chain is None or chain.empty:
                continue

            if opt_type == "C":
                otm_opts = chain[chain["strike"] > current_price].reset_index(drop=True)
            else:
                otm_opts = chain[chain["strike"] < current_price].sort_values(by="strike", ascending=False).reset_index(drop=True)

            if otm_opts.empty:
                continue

            for i in range(len(otm_opts) - 1):
                buy_strike = float(otm_opts.iloc[i]["strike"])
                buy_ask = float(otm_opts.iloc[i]["ask"])
                buy_bid = float(otm_opts.iloc[i]["bid"])
                buy_iv = float(otm_opts.iloc[i]["impliedVolatility"]) if pd.notna(otm_opts.iloc[i]["impliedVolatility"]) else np.nan
                open_int = int(otm_opts.iloc[i]["openInterest"]) if pd.notna(otm_opts.iloc[i]["openInterest"]) else 0

                if buy_ask <= MIN_ASK or pd.isna(buy_iv) or open_int < MIN_OPEN_INTEREST:
                    continue
                if relative_spread(buy_bid, buy_ask) > MAX_REL_SPREAD:
                    continue

                bs_fair_value = black_scholes(current_price, buy_strike, T_years, RISK_FREE_RATE, yz_rv, opt_type)
                if buy_ask > (bs_fair_value * 1.5):
                    continue

                for j in range(i + 1, min(i + 5, len(otm_opts))):
                    sell_strike = float(otm_opts.iloc[j]["strike"])
                    sell_bid = float(otm_opts.iloc[j]["bid"])
                    sell_ask = float(otm_opts.iloc[j]["ask"])

                    if sell_bid <= MIN_BID:
                        continue
                    if relative_spread(sell_bid, sell_ask) > MAX_REL_SPREAD:
                        continue

                    net_debit = buy_ask - sell_bid
                    if net_debit <= 0 or net_debit > MAX_DEBIT:
                        continue

                    width = (sell_strike - buy_strike) if opt_type == "C" else (buy_strike - sell_strike)
                    if width <= 0:
                        continue

                    max_profit = width - net_debit
                    rr_ratio = max_profit / net_debit if net_debit > 0 else 0
                    if rr_ratio < 2.0:
                        continue

                    cost_basis = buy_ask if (rr_ratio >= 5.0 and buy_ask <= 1.50 and buy_iv <= yz_rv) else net_debit
                    breakeven = buy_strike + cost_basis if opt_type == "C" else buy_strike - cost_basis

                    try:
                        d1_be = (
                            np.log(current_price / breakeven)
                            + (RISK_FREE_RATE + 0.5 * buy_iv**2) * T_years
                        ) / (buy_iv * np.sqrt(T_years))
                        d2_be = d1_be - buy_iv * np.sqrt(T_years)
                        pop_percentage = si.norm.cdf(d2_be if opt_type == "C" else -d2_be) * 100
                    except Exception:
                        pop_percentage = 0.0

                    spread_penalty = (buy_ask - buy_bid) * 10
                    composite_score = score_candidate(
                        rr_ratio, pop_percentage, spread_penalty, yz_rv, buy_iv, headline_score, days_to_expiry
                    )

                    candidate = {
                        "type": opt_type,
                        "buy_s": buy_strike,
                        "sell_s": sell_strike,
                        "buy_a": buy_ask,
                        "sell_b": sell_bid,
                        "cost": net_debit,
                        "profit": max_profit,
                        "rr_ratio": rr_ratio,
                        "pop": pop_percentage,
                        "score": composite_score,
                        "iv": buy_iv,
                        "rv": yz_rv,
                        "spread_penalty": spread_penalty,
                    }

                    if best_trade is None or candidate["score"] > best_trade["score"]:
                        best_trade = candidate

        if not best_trade:
            if not silent_rejects:
                reject_candidate(ticker_symbol, source_bucket, headline, "no_mathematical_edge", resolve_source=resolve_source, price=current_price, rv=yz_rv)
            set_symbol_cooldown(ticker_symbol, "recent_reject_no_edge", RECENT_REJECT_COOLDOWN_MIN)
            return None

        company_name = ticker_symbol
        candidate_record = build_candidate_record(
            ticker_symbol, company_name, current_price, best_expiry, days_to_expiry,
            headline, headline_score, event_tag, source_bucket, resolve_source, best_trade
        )

        log_candidate_row([
            candidate_record["timestamp"], candidate_record["ticker"], candidate_record["source_bucket"],
            candidate_record["headline"], candidate_record["event_tag"], candidate_record["headline_score"],
            candidate_record["resolve_source"], candidate_record["price"], candidate_record["expiry"],
            candidate_record["dte"], candidate_record["type"], candidate_record["buy_s"], candidate_record["sell_s"],
            candidate_record["buy_a"], candidate_record["sell_b"], candidate_record["cost"],
            candidate_record["profit"], candidate_record["rr_ratio"], f"{candidate_record['pop']:.1f}%",
            f"{candidate_record['iv']:.2%}", f"{candidate_record['rv']:.2%}",
            f"{candidate_record['vol_edge']:.2%}", candidate_record["spread_penalty"],
            candidate_record["score"], candidate_record["strategy"], candidate_record["structure_text"],
            MODE, "CANDIDATE"
        ])

        logger.info("============================================================")
        logger.info(f"🚨 CANDIDATE FOUND: {ticker_symbol} | via={resolve_source} | {candidate_record['strategy']}")
        logger.info(
            f"💵 Price ${current_price:.2f} | 🎯 R:R {best_trade['rr_ratio']:.2f}:1 | "
            f"📊 POP {best_trade['pop']:.1f}% | 🌪️ IV {best_trade['iv']:.2%} | "
            f"📉 RV {best_trade['rv']:.2%} | 🧠 Score {best_trade['score']:.1f}"
        )
        if headline:
            logger.info(f"📰 {headline}")
        logger.info("============================================================")

        return candidate_record

    except Exception as e:
        logger.info(f"❌ Engine error on {ticker_symbol}: {e}")
        reject_candidate(ticker_symbol, source_bucket, headline, "engine_exception", resolve_source=resolve_source)
        set_symbol_cooldown(ticker_symbol, "recent_reject_engine_exception", RECENT_REJECT_COOLDOWN_MIN)
        return None


# =========================================================
# 🚀 EXECUTION
# =========================================================

def log_execution_row_submit(symbol, side, qty, limit_price, order_id):
    log_execution_row([
        now_str(), symbol[:6], symbol, side.upper(), qty, "LIMIT",
        round(limit_price, 2), MODE, "SUBMITTED", "", order_id, ""
    ])

def place_limit_order(symbol, qty, side, limit_price):
    logger.info(f"⚡ LIMIT ORDER: {side.upper()} {qty} {symbol} @ ${limit_price:.2f}")
    order = alpaca.submit_order(
        symbol=symbol,
        qty=qty,
        side=side,
        type="limit",
        limit_price=round(limit_price, 2),
        time_in_force="day"
    )
    log_execution_row_submit(symbol, side, qty, limit_price, order.id)
    return order

def wait_for_fill(order_id, symbol, timeout_seconds=30, poll_seconds=1.0):
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        live = alpaca.get_order(order_id)
        status = str(live.status).lower()

        if status == "filled":
            filled_avg = getattr(live, "filled_avg_price", "")
            log_execution_row([
                now_str(), symbol[:6], symbol, "", "", "LIMIT",
                "", MODE, "FILLED", filled_avg, live.id, ""
            ])
            logger.info(f"✅ FILLED: {symbol}")
            return live

        if status in TERMINAL_STATES:
            log_execution_row([
                now_str(), symbol[:6], symbol, "", "", "LIMIT",
                "", MODE, status.upper(), "", live.id, ""
            ])
            raise RuntimeError(f"Order {symbol} ended in state={status}")

        time.sleep(poll_seconds)

    alpaca.cancel_order(order_id)
    log_execution_row([
        now_str(), symbol[:6], symbol, "", "", "LIMIT",
        "", MODE, "TIMEOUT_CANCEL", "", order_id, ""
    ])
    raise TimeoutError(f"Order {symbol} did not fill within {timeout_seconds}s")

def place_limit_order_and_wait(symbol, qty, side, limit_price, timeout_seconds=30):
    order = place_limit_order(symbol, qty, side, limit_price)
    return wait_for_fill(order.id, symbol, timeout_seconds=timeout_seconds)

def execute_long_option_safe(ticker, expiry, buy_strike, buy_limit, opt_type="C"):
    buy_occ = build_occ_symbol(ticker, expiry, buy_strike, opt_type)
    result = {"status": "failed", "mode": "long_option", "ticker": ticker, "legs": []}
    try:
        fill = place_limit_order_and_wait(symbol=buy_occ, qty=1, side="buy", limit_price=buy_limit)
        result["status"] = "filled"
        result["legs"].append(fill)
        return result
    except Exception as e:
        logger.info(f"❌ Long option entry failed for {ticker}: {e}")
        return result

def execute_spread_safe(ticker, expiry, buy_strike, sell_strike, buy_limit, sell_limit, opt_type="C"):
    buy_occ = build_occ_symbol(ticker, expiry, buy_strike, opt_type)
    sell_occ = build_occ_symbol(ticker, expiry, sell_strike, opt_type)

    result = {
        "status": "failed",
        "mode": None,
        "ticker": ticker,
        "long_filled": False,
        "short_filled": False,
        "legs": []
    }

    try:
        buy_fill = place_limit_order_and_wait(symbol=buy_occ, qty=1, side="buy", limit_price=buy_limit)
        result["long_filled"] = True
        result["legs"].append(buy_fill)

        try:
            sell_fill = place_limit_order_and_wait(symbol=sell_occ, qty=1, side="sell", limit_price=sell_limit)
            result["short_filled"] = True
            result["legs"].append(sell_fill)
            result["status"] = "filled"
            result["mode"] = "spread"
            return result
        except Exception as e:
            logger.info(f"⚠️ Short leg failed for {ticker}; holding long-only fallback. Error: {e}")
            result["status"] = "partial_fill"
            result["mode"] = "long_only"
            return result

    except Exception as e:
        logger.info(f"❌ Spread entry aborted for {ticker}: {e}")
        return result

def execute_candidate(candidate_record):
    ticker_symbol = candidate_record["ticker"]
    best_expiry = candidate_record["expiry"]
    best_type = candidate_record["type"]
    buy_s = candidate_record["buy_s"]
    sell_s = candidate_record["sell_s"]
    buy_a = candidate_record["buy_a"]
    sell_b = candidate_record["sell_b"]

    strategy = candidate_record["strategy"]
    structure_text = candidate_record["structure_text"]
    risk_text = f"${candidate_record['buy_a'] * 100:.2f}" if strategy.startswith("LONG") else f"${candidate_record['cost'] * 100:.2f}"
    profit_text = "INFINITE" if strategy.startswith("LONG") else f"${candidate_record['profit'] * 100:.2f}"

    if MODE == "research":
        logger.info(f"🧪 RESEARCH MODE: logged candidate only -> {ticker_symbol}")
        log_trade_row([
            now_str(), ticker_symbol, candidate_record["company_name"], strategy,
            best_expiry, structure_text, risk_text, profit_text,
            f"{candidate_record['rr_ratio']:.2f}:1", f"{candidate_record['pop']:.1f}%",
            f"{candidate_record['iv']:.2%}", f"{candidate_record['rv']:.2%}",
            candidate_record["event_tag"], candidate_record["headline"], MODE,
            "RESEARCH_ONLY", "", "", "", "", now_str(), ""
        ])
        return True

    if strategy.startswith("LONG"):
        execution_result = execute_long_option_safe(ticker_symbol, best_expiry, buy_s, buy_a, best_type)
    else:
        execution_result = execute_spread_safe(ticker_symbol, best_expiry, buy_s, sell_s, buy_a, sell_b, best_type)

    if execution_result["status"] in {"filled", "partial_fill"}:
        set_symbol_cooldown(ticker_symbol, "recent_execution", RECENT_EXEC_COOLDOWN_MIN)
        refresh_open_ticker_memory()

        if execution_result["status"] == "filled" and execution_result.get("mode") == "spread":
            sheet_status = "EXECUTED_SPREAD"
        elif execution_result["status"] == "filled":
            sheet_status = "EXECUTED"
        else:
            sheet_status = "EXECUTED_LONG_ONLY_FALLBACK"

        log_trade_row([
            now_str(), ticker_symbol, candidate_record["company_name"], strategy,
            best_expiry, structure_text, risk_text, profit_text,
            f"{candidate_record['rr_ratio']:.2f}:1", f"{candidate_record['pop']:.1f}%",
            f"{candidate_record['iv']:.2%}", f"{candidate_record['rv']:.2%}",
            candidate_record["event_tag"], candidate_record["headline"], MODE,
            sheet_status, "", "", "", "", now_str(), ""
        ])
        logger.info(f"✅ EXECUTED: {ticker_symbol} [{sheet_status}]")
        return True

    log_trade_row([
        now_str(), ticker_symbol, candidate_record["company_name"], strategy,
        best_expiry, structure_text, risk_text, profit_text,
        f"{candidate_record['rr_ratio']:.2f}:1", f"{candidate_record['pop']:.1f}%",
        f"{candidate_record['iv']:.2%}", f"{candidate_record['rv']:.2%}",
        candidate_record["event_tag"], candidate_record["headline"], MODE,
        "FAILED_ENTRY", "", "FAILED_ENTRY", "", "", now_str(), now_str()
    ])
    logger.info(f"⚠️ FAILED ENTRY: {ticker_symbol}")
    set_symbol_cooldown(ticker_symbol, "recent_failed_entry", RECENT_REJECT_COOLDOWN_MIN)
    return False

def close_leg_limit(symbol, qty, side, timeout_seconds=20):
    pos = alpaca.get_position(symbol)
    current_px = safe_float(getattr(pos, "current_price", 0), 0.0)
    avg_px = abs(safe_float(getattr(pos, "avg_entry_price", 0), 0.0))
    px = current_px if current_px > 0 else avg_px
    px = max(px, 0.05)

    if side == "sell":
        first_limit = max(0.05, round(px * 0.98, 2))
        second_limit = max(0.05, round(px * 0.93, 2))
    else:
        first_limit = max(0.05, round(px * 1.02, 2))
        second_limit = max(0.05, round(px * 1.07, 2))

    try:
        return place_limit_order_and_wait(symbol, qty, side, first_limit, timeout_seconds)
    except Exception as e:
        logger.info(f"⚠️ First close attempt failed for {symbol}: {e}")

    logger.info(f"🔁 Retrying close for {symbol}...")
    return place_limit_order_and_wait(symbol, qty, side, second_limit, timeout_seconds)


# =========================================================
# 🧠 STRATEGY STATE / SYNC
# =========================================================

def build_strategy_key(ticker, legs):
    leg_sig = "|".join(sorted(f"{getattr(leg, 'symbol', 'UNK')}:{safe_int(getattr(leg, 'qty', 0))}" for leg in legs))
    return f"{ticker}|{leg_sig}"

def ensure_strategy_state(strategy_key, ticker, pl_pct=0.0):
    if strategy_key not in strategy_state:
        strategy_state[strategy_key] = {
            "ticker": ticker,
            "entry_time": now_str(),
            "high_pct": pl_pct,
            "armed": False,
            "mfe": pl_pct,
            "mae": pl_pct,
        }
    return strategy_state[strategy_key]

def update_strategy_path_stats(strategy_key, pl_pct):
    state = strategy_state[strategy_key]
    state["mfe"] = max(state["mfe"], pl_pct)
    state["mae"] = min(state["mae"], pl_pct)
    state["high_pct"] = max(state["high_pct"], pl_pct)
    if pl_pct >= TRAIL_ACTIVATION_PCT:
        state["armed"] = True
    return state

def clear_strategy_state(strategy_key):
    strategy_state.pop(strategy_key, None)

def sync_smart_memory():
    logger.info("🧠 BOOT SYNC: restoring from broker...")
    refresh_open_ticker_memory()
    if alpaca is None:
        return
    try:
        grouped = group_option_positions(alpaca.list_positions())
        for ticker, legs in grouped.items():
            strategy_key = build_strategy_key(ticker, legs)
            ensure_strategy_state(strategy_key, ticker, 0.0)
        logger.info(f"✅ Memory restored. Active open locked tickers: {len(session_open_tickers)}")
    except Exception as e:
        logger.info(f"❌ Could not sync smart memory: {e}")


# =========================================================
# 🛡️ RISK MANAGER / DASHBOARD
# =========================================================

def get_exit_signal(pl_pct, state):
    if pl_pct >= TAKE_PROFIT_PCT:
        return "💰 TAKE PROFIT"
    if pl_pct <= STOP_LOSS_PCT:
        return "🩸 HARD STOP"
    if state["armed"]:
        trail_stop = state["high_pct"] - TRAIL_DRAWDOWN_PCT
        if pl_pct <= trail_stop:
            return "🎯 TRAILING STOP"
    return None

def age_since(entry_time_str):
    try:
        dt = datetime.strptime(entry_time_str, "%Y-%m-%d %H:%M:%S")
        delta = datetime.now() - dt
        total_min = int(delta.total_seconds() // 60)
        if total_min < 60:
            return f"{total_min}m"
        hrs = total_min // 60
        mins = total_min % 60
        if hrs < 24:
            return f"{hrs}h{mins:02d}m"
        days = hrs // 24
        hrs = hrs % 24
        return f"{days}d{hrs}h"
    except Exception:
        return "--"

def render_dashboard(rows, cycle_num):
    clear_screen()
    print("═" * 142)
    print(f"🛡️ VOLTQUANT LIVE RISK DESK | Cycle #{cycle_num} | {now_str()} | MODE={MODE}")
    print("═" * 142)
    print(f"{'TICKER':<8} {'LEGS':>4} {'NET COST':>10} {'LIVE P&L%':>10} {'HIGH%':>10} {'TRAIL%':>10} {'MFE%':>10} {'MAE%':>10} {'AGE':>10} {'EXIT READY':<14} {'STATUS':<32}")
    print("─" * 142)

    if not rows:
        print("✅ No open option positions.")
        print("═" * 142)
        return

    for row in rows:
        high_txt = f"{row['high_pct']*100:.1f}%" if row["high_pct"] is not None else "--"
        trail_txt = f"{row['trail_stop']*100:.1f}%" if row["trail_stop"] is not None else "--"
        mfe_txt = f"{row['mfe']*100:.1f}%" if row["mfe"] is not None else "--"
        mae_txt = f"{row['mae']*100:.1f}%" if row["mae"] is not None else "--"
        exit_ready = "YES" if row["exit_signal"] else "NO"

        print(
            f"{row['ticker']:<8} "
            f"{row['leg_count']:>4} "
            f"${row['net_cost']:>9.2f} "
            f"{row['pl_pct']*100:>9.1f}% "
            f"{high_txt:>10} "
            f"{trail_txt:>10} "
            f"{mfe_txt:>10} "
            f"{mae_txt:>10} "
            f"{row['age']:>10} "
            f"{exit_ready:<14} "
            f"{row['status']:<32}"
        )

    print("═" * 142)

def manage_open_positions(cycle_num=0):
    if alpaca is None:
        render_dashboard([], cycle_num)
        return

    dashboard_rows = []

    try:
        positions = alpaca.list_positions()
        if not positions:
            refresh_open_ticker_memory()
            render_dashboard([], cycle_num)
            return

        grouped_positions = group_option_positions(positions)
        refresh_open_ticker_memory()

        if not grouped_positions:
            render_dashboard([], cycle_num)
            return

        for ticker, legs in grouped_positions.items():
            net_cost_basis = sum(
                abs(safe_float(getattr(p, "avg_entry_price", 0)) * abs(safe_float(getattr(p, "qty", 0))) * 100)
                for p in legs
            )
            net_unrealized_pl = sum(safe_float(getattr(p, "unrealized_pl", 0)) for p in legs)
            pl_pct = (net_unrealized_pl / net_cost_basis) if net_cost_basis > 0 else 0.0

            strategy_key = build_strategy_key(ticker, legs)
            state = ensure_strategy_state(strategy_key, ticker, pl_pct)
            state = update_strategy_path_stats(strategy_key, pl_pct)

            trail_stop = (state["high_pct"] - TRAIL_DRAWDOWN_PCT) if state["armed"] else None
            exit_signal = get_exit_signal(pl_pct, state)

            status = "🟡 TRAIL ARMED" if state["armed"] else "🟢 MONITOR"
            if MODE == "research":
                status = "🔵 RESEARCH | TRAIL ARMED" if state["armed"] else "🔵 RESEARCH | MONITOR"
            if exit_signal:
                status = f"🚨 {exit_signal}" if MODE != "research" else f"🚨 {exit_signal} | RESEARCH ONLY"

            dashboard_rows.append({
                "ticker": ticker,
                "leg_count": len(legs),
                "net_cost": net_cost_basis,
                "pl_pct": pl_pct,
                "high_pct": state["high_pct"],
                "trail_stop": trail_stop,
                "mfe": state["mfe"],
                "mae": state["mae"],
                "age": age_since(state["entry_time"]),
                "status": status,
                "dist_to_stop": (pl_pct - trail_stop) if trail_stop is not None else 999,
                "strategy_key": strategy_key,
                "legs": legs,
                "net_unrealized_pl": net_unrealized_pl,
                "exit_signal": exit_signal,
            })

        dashboard_rows.sort(key=lambda r: (
            0 if "🚨" in r["status"] else 1,
            r["dist_to_stop"]
        ))

        render_dashboard(dashboard_rows, cycle_num)

        if MODE == "research":
            return

        for row in dashboard_rows:
            if not row["exit_signal"]:
                continue

            ticker = row["ticker"]
            strategy_key = row["strategy_key"]
            legs = row["legs"]
            pl_pct = row["pl_pct"]
            net_unrealized_pl = row["net_unrealized_pl"]

            close_ok = True
            logger.info(f"🚨 EXIT TRIGGERED: {ticker} | {row['exit_signal']} | P&L {pl_pct*100:.1f}%")

            for leg in sorted(legs, key=lambda x: safe_int(getattr(x, "qty", 0))):
                current_qty = safe_int(getattr(leg, "qty", 0))
                trade_side = "sell" if current_qty > 0 else "buy"
                abs_qty = abs(current_qty)

                try:
                    close_leg_limit(getattr(leg, "symbol", ""), abs_qty, trade_side, timeout_seconds=20)
                except Exception as e:
                    close_ok = False
                    logger.info(f"❌ Failed closing leg {getattr(leg, 'symbol', 'UNKNOWN')}: {e}")

            if close_ok:
                exit_reason = (
                    "CLOSED_TP" if row["exit_signal"] == "💰 TAKE PROFIT"
                    else "CLOSED_TRAIL" if row["exit_signal"] == "🎯 TRAILING STOP"
                    else "CLOSED_SL"
                )

                state = strategy_state.get(strategy_key, {})
                mfe_txt = f"{state.get('mfe', 0.0)*100:.1f}%"
                mae_txt = f"{state.get('mae', 0.0)*100:.1f}%"

                clear_strategy_state(strategy_key)
                refresh_open_ticker_memory()
                set_symbol_cooldown(ticker, "recent_closed_trade", RECENT_CLOSE_COOLDOWN_MIN)

                status_msg = (
                    "CLOSED [TP]" if exit_reason == "CLOSED_TP"
                    else "CLOSED [TRAIL]" if exit_reason == "CLOSED_TRAIL"
                    else "CLOSED [SL]"
                )

                pl_msg = f"${net_unrealized_pl:.2f} ({pl_pct*100:.1f}%)"
                update_latest_open_trade(
                    ticker=ticker,
                    status=status_msg,
                    actual_pl=pl_msg,
                    exit_reason=exit_reason,
                    mfe=mfe_txt,
                    mae=mae_txt,
                    exit_time=now_str()
                )

                logger.info(f"🧹 {ticker} fully closed and cooldown set | {exit_reason}")
            else:
                logger.info(f"⚠️ {ticker} not fully closed; keeping state intact")

    except Exception as e:
        logger.info(f"❌ Risk desk error: {e}")


# =========================================================
# 📈 WATCHLIST / NEWS ORCHESTRATION
# =========================================================

def gather_watchlist_candidates():
    records = []
    logger.info("🌍 MACRO DESK: scanning watchlist...")
    for ticker in GEO_MACRO_WATCHLIST:
        try:
            time.sleep(0.5)
            blocked, reason = is_symbol_temporarily_blocked(ticker)
            if blocked:
                logger.info(f"⛔ REJECTED {ticker}: {reason}")
                continue

            rec = quant_engine(
                ticker_symbol=ticker,
                source_bucket="WATCHLIST",
                headline="",
                headline_score=0,
                event_tag="WATCHLIST",
                resolve_source="watchlist",
                silent_rejects=True
            )
            if rec:
                records.append(rec)
        except Exception as e:
            logger.info(f"❌ Watchlist item error on {ticker}: {e}")
            continue
    return records

def gather_news_candidates():
    records = []
    hot_items = multi_source_hound()
    for item in hot_items:
        try:
            time.sleep(0.75)
            rec = quant_engine(
                ticker_symbol=item["ticker"],
                source_bucket=item["source_bucket"],
                headline=item["headline"],
                headline_score=item["headline_score"],
                event_tag=item["event_tag"],
                resolve_source=item.get("resolve_source", "news"),
                silent_rejects=False
            )
            if rec:
                records.append(rec)
        except Exception as e:
            logger.info(f"❌ News item error on {item.get('ticker', 'UNKNOWN')}: {e}")
            continue
    return records

def dedupe_candidates(candidates):
    best_by_ticker = {}
    for c in candidates:
        t = c["ticker"]
        if t not in best_by_ticker or c["score"] > best_by_ticker[t]["score"]:
            best_by_ticker[t] = c
    return list(best_by_ticker.values())

def rank_candidates(candidates):
    return sorted(candidates, key=lambda x: x["score"], reverse=True)

def execute_cycle_candidates(candidates):
    if not candidates:
        return

    ranked = rank_candidates(candidates)

    if MODE == "paper_top_n":
        selected = ranked[:TOP_N_PER_CYCLE]
        logger.info(f"🎯 PAPER_TOP_N mode: executing top {len(selected)} of {len(ranked)} candidates")
    elif MODE == "paper_all":
        selected = ranked
        logger.info(f"🚀 PAPER_ALL mode: executing all {len(selected)} candidates")
    else:
        selected = ranked
        logger.info(f"🧪 RESEARCH mode: logging all {len(selected)} candidates without execution")

    for candidate in selected:
        try:
            execute_candidate(candidate)
            time.sleep(0.75)
        except Exception as e:
            logger.info(f"❌ Candidate execution error on {candidate.get('ticker', 'UNKNOWN')}: {e}")
            continue

def current_option_risk():
    if alpaca is None:
        return 0.0
    total = 0.0
    try:
        for pos in alpaca.list_positions():
            if is_option_position(pos):
                total += abs(
                    safe_float(getattr(pos, "avg_entry_price", 0))
                    * abs(safe_float(getattr(pos, "qty", 0)))
                    * 100
                )
    except Exception as e:
        logger.info(f"❌ Failed to calculate option risk: {e}")
    return total

def log_portfolio_diagnostics():
    if alpaca is None:
        return
    try:
        risk = current_option_risk()
        if risk >= SOFT_WARN_TOTAL_PREMIUM_RISK:
            logger.info(f"⚠️ Soft exposure warning: option premium risk = ${risk:.2f}")
        else:
            logger.info(f"📊 Current option premium risk = ${risk:.2f}")
    except Exception as e:
        logger.info(f"❌ Failed portfolio diagnostics: {e}")


# =========================================================
# 🏁 MAIN LOOP
# =========================================================

def main():
    logger.info("=========================================================")
    logger.info("🔋 VOLTQUANT SCOUT V43")
    logger.info(f"🧪 MODE = {MODE}")
    logger.info("📰 Raw + cleaned headline parsing in parallel")
    logger.info("✅ Priority: raw ticker -> clean ticker -> raw company -> clean company -> article ticker -> article company")
    logger.info("✅ Verified using Alpaca universe + Yahoo resolver + price history + options chain")
    logger.info("♻️ Temporary cooldown memory added (not permanent)")
    logger.info("🔁 Full-cycle protection added so one failure does NOT stop the cycle")
    logger.info(f"💰 Take Profit = {TAKE_PROFIT_PCT*100:.0f}%")
    logger.info(f"🩸 Stop Loss = {STOP_LOSS_PCT*100:.0f}%")
    logger.info("⚡ Press CTRL+C to stop")
    logger.info("=========================================================")

    connect_alpaca()
    connect_google_sheets()
    build_verified_symbol_universe()
    sync_smart_memory()

    scan_cycle = 1

    while True:
        try:
            cleanup_symbol_cooldowns()
            refresh_open_ticker_memory()

            manage_open_positions(scan_cycle)
            log_portfolio_diagnostics()

            logger.info(f"\n--- 🚨 INITIATING SCAN CYCLE #{scan_cycle} ---")
            watchlist_candidates = gather_watchlist_candidates()
            news_candidates = gather_news_candidates()

            merged = dedupe_candidates(watchlist_candidates + news_candidates)
            ranked = rank_candidates(merged)

            logger.info(
                f"🧠 Cycle summary: {len(watchlist_candidates)} watchlist | "
                f"{len(news_candidates)} news | {len(ranked)} unique final"
            )

            execute_cycle_candidates(ranked)

            scan_cycle += 1
            logger.info(f"⏳ Cycle complete. Sleeping {SCAN_INTERVAL_SECONDS}s...")
            time.sleep(SCAN_INTERVAL_SECONDS)

        except KeyboardInterrupt:
            logger.info("🛑 System offline. Goodbye.")
            break
        except Exception as e:
            logger.info(f"❌ Main loop error: {e}")
            time.sleep(5)


if __name__ == "__main__":
    main()
