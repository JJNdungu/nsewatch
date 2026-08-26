#!/usr/bin/env python3
"""nsewatch - a terminal share price monitor for the NSE and elsewhere.

Standard library only. No pip install, no browser, no API key in client code.

  python3 nsewatch.py add SCOM --name "Safaricom Plc" --low 30 --high 40
  python3 nsewatch.py update
  python3 nsewatch.py watch --interval 60 --market-hours

Sources are read from the config file or the environment; every configured
source is queried on each pass and the results are compared against each other.
"""

from __future__ import annotations

import argparse
import csv
import html
import http.server
import io
import json
import os
import random
import pathlib
import re
import secrets
import shutil
import signal
import socket
import struct
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zlib
from datetime import datetime, timedelta, timezone
from pathlib import Path

APP = "nsewatch"
CONFIG_PATH = Path(os.environ.get("NSEWATCH_CONFIG", Path.home() / ".config" / APP / "config.json"))
DB_PATH = Path(os.environ.get("NSEWATCH_DB", Path.home() / ".local" / "share" / APP / "prices.db"))

RETRYABLE = {408, 429, 500, 502, 503, 529}
SPREAD_WARN_PCT = 3.0
STALE_WARN_DAYS = 7
PRICE_KEYS = ("price", "last", "lastPrice", "close", "previousClose", "regularMarketPrice",
              "lastSalePrice", "currentPrice", "c", "latestPrice", "ask", "bid")

BLOCKS = "▁▂▃▄▅▆▇█"
RESET, DIM, RED, GREEN, YELLOW, BOLD = "\033[0m", "\033[2m", "\033[31m", "\033[32m", "\033[33m", "\033[1m"


# --------------------------------------------------------------------------- config

DEFAULT_CONFIG = {
    "access_token": "",
    "apify_actor": "",
    "apify_token": "",
    "apify_dataset_url": "",
    "rapidapi_url": "",
    "rapidapi_host": "",
    "rapidapi_key": "",
    "rapidapi_price_path": "",
    "anthropic_api_key": "",
    "anthropic_model": "claude-sonnet-4-6",
}

ENV_MAP = {
    "access_token": "NSEWATCH_TOKEN",
    "apify_actor": "APIFY_ACTOR",
    "apify_token": "APIFY_TOKEN",
    "apify_dataset_url": "APIFY_DATASET_URL",
    "rapidapi_url": "RAPIDAPI_URL",
    "rapidapi_host": "RAPIDAPI_HOST",
    "rapidapi_key": "RAPIDAPI_KEY",
    "rapidapi_price_path": "RAPIDAPI_PRICE_PATH",
    "anthropic_api_key": "ANTHROPIC_API_KEY",
    "anthropic_model": "ANTHROPIC_MODEL",
}


def is_secret(key: str) -> bool:
    """Config values that must never be echoed back out once stored."""
    return "key" in key or "token" in key


def load_config() -> dict:
    cfg = dict(DEFAULT_CONFIG)
    if CONFIG_PATH.exists():
        try:
            cfg.update(json.loads(CONFIG_PATH.read_text()))
        except json.JSONDecodeError as exc:
            die(f"{CONFIG_PATH} is not valid JSON ({exc}). Fix it or delete it.")
    # Environment wins, so secrets can stay out of the file entirely.
    for key, env in ENV_MAP.items():
        if os.environ.get(env):
            cfg[key] = os.environ[env]
    return cfg


def secure_file(path: Path) -> str:
    """Restrict a file to the current user. Returns what actually happened.

    chmod(0o600) is a no-op for POSIX bits on Windows - it only toggles the
    read-only flag - so a config holding an API token would otherwise sit at
    whatever the parent directory's inherited ACL allows. Fall back to icacls
    there, and report the outcome instead of assuming it worked.
    """
    try:
        path.chmod(0o600)
    except OSError as exc:
        if os.name != "nt":
            return f"could not restrict permissions ({exc})"
    if os.name != "nt":
        return "permissions 600"

    user = os.environ.get("USERNAME") or ""
    if not user:
        return "could not restrict permissions (USERNAME is unset)"
    try:
        done = subprocess.run(
            ["icacls", str(path), "/inheritance:r", "/grant:r", f"{user}:F"],
            capture_output=True, text=True, timeout=20)
    except (OSError, subprocess.SubprocessError) as exc:
        return f"could not restrict permissions ({exc})"
    if done.returncode != 0:
        detail = (done.stderr or done.stdout or "").strip().splitlines()
        return f"could not restrict permissions ({detail[0] if detail else 'icacls failed'})"
    return f"readable only by {user}"


def write_config(cfg: dict) -> str:
    CONFIG_PATH.parent.mkdir(parents=True, exist_ok=True)
    CONFIG_PATH.write_text(json.dumps(cfg, indent=2) + "\n", encoding="utf-8")
    return secure_file(CONFIG_PATH)


# --------------------------------------------------------------------------- storage

SCHEMA = """
CREATE TABLE IF NOT EXISTS stocks (
    symbol TEXT PRIMARY KEY,
    name   TEXT DEFAULT '',
    market TEXT DEFAULT 'NSE Kenya',
    low    REAL,
    high   REAL,
    added  TEXT
);
CREATE TABLE IF NOT EXISTS readings (
    id     INTEGER PRIMARY KEY AUTOINCREMENT,
    symbol TEXT NOT NULL,
    ts     TEXT NOT NULL,
    price  REAL NOT NULL,
    source TEXT NOT NULL,
    as_of  TEXT,
    currency TEXT DEFAULT '',
    FOREIGN KEY (symbol) REFERENCES stocks(symbol) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_readings ON readings(symbol, ts);
"""


def db() -> sqlite3.Connection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA)
    columns = {row["name"] for row in conn.execute("PRAGMA table_info(stocks)")}
    if "hidden" not in columns:
        # Added later; existing watchlists start out fully visible.
        conn.execute("ALTER TABLE stocks ADD COLUMN hidden INTEGER NOT NULL DEFAULT 0")
        conn.commit()
    return conn


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# --------------------------------------------------------------------------- http

def http_json(url: str, headers: dict | None = None, payload: dict | None = None,
              attempt: int = 0, timeout: int = 45):
    """GET or POST returning parsed JSON, retrying transient failures."""
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(url, data=data, headers=headers or {})
    if data:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        if exc.code in RETRYABLE and attempt < 4:
            retry_after = exc.headers.get("Retry-After") if exc.headers else None
            wait = float(retry_after) if (retry_after or "").isdigit() else 2 ** attempt + random.random()
            label = {529: "overloaded", 429: "rate limited"}.get(exc.code, f"error {exc.code}")
            print(f"  {DIM}service {label}, retrying in {wait:.0f}s{RESET}", file=sys.stderr)
            time.sleep(wait)
            return http_json(url, headers, payload, attempt + 1, timeout)
        body = exc.read().decode(errors="replace")[:200]
        raise RuntimeError(f"HTTP {exc.code} {body}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"could not reach {urllib.parse.urlparse(url).netloc}: {exc.reason}") from exc


# --------------------------------------------------------------------------- sources

def dig(obj, path: str):
    for key in path.split("."):
        if obj is None:
            return None
        obj = obj.get(key) if isinstance(obj, dict) else None
    return obj


def find_price(obj, depth: int = 0):
    """Locate the first plausible price field in an unfamiliar response shape."""
    if depth > 6 or obj is None:
        return None
    if isinstance(obj, list):
        for item in obj[:20]:
            found = find_price(item, depth + 1)
            if found is not None:
                return found
        return None
    if not isinstance(obj, dict):
        return None
    for key in PRICE_KEYS:
        if key in obj:
            try:
                value = float(str(obj[key]).replace(",", "").strip("$ "))
                if value > 0:
                    return value
            except (TypeError, ValueError):
                pass
    for value in list(obj.values())[:30]:
        found = find_price(value, depth + 1)
        if found is not None:
            return found
    return None


FEED_SYMBOL_KEYS = ("symbol", "ticker", "code")
FEED_PRICE_KEYS = ("price", "last", "lastprice", "close", "closing",
                   "closingprice", "closeprice", "priceclose", "adjclose",
                   "adjustedclose", "currentprice", "dayprice", "marketprice",
                   "shareprice", "lasttradedprice")
FEED_DATE_KEYS = ("asof", "asofdate", "scrapedat", "date", "timestamp", "time")
FEED_CURRENCY_KEYS = ("currency", "ccy")
# price_kes, priceUSD, price_ngn ... the suffix is the currency.
FEED_PRICE_CCY = re.compile(r"^price([a-z]{3})$")


def flat_key(key) -> str:
    """Normalise a column or field name for matching.

    Feeds and spreadsheets name the same thing every possible way: `price_kes`,
    `lastPrice`, `Closing Price`, `adj-close`. Strip case, spaces, underscores
    and dashes and one spelling list covers them all.
    """
    return "".join(ch for ch in str(key).lower() if ch.isalnum())


def feed_field(item: dict, names) -> tuple[str, object] | tuple[None, None]:
    """Look a value up by normalised name, returning the real key and value."""
    for key, value in item.items():
        if flat_key(key) in names and value not in (None, ""):
            return str(key), value
    return None, None


def feed_price(item: dict) -> tuple[float | None, str]:
    """A price and, where the field name reveals it, its currency."""
    key, raw = feed_field(item, FEED_PRICE_KEYS)
    currency = ""
    if key is None:
        # fall back to a price_<ccy> style field
        for name, value in item.items():
            match = FEED_PRICE_CCY.match(flat_key(name))
            if match and value not in (None, ""):
                key, raw, currency = name, value, match.group(1).upper()
                break
    if key is None:
        return None, ""
    try:
        return float(str(raw).replace(",", "").strip("$ ")), currency
    except (TypeError, ValueError):
        return None, currency


def apify_endpoint(cfg: dict) -> tuple[str, str]:
    """Where to read Apify rows from, and a label for error messages.

    An actor beats a dataset id: a dataset is one frozen run, so a watchlist
    pointed at one keeps re-reading the same prices forever. Reading the actor's
    last successful run instead gives whatever it scraped most recently.
    """
    token = (cfg.get("apify_token") or "").strip()
    actor = (cfg.get("apify_actor") or "").strip().replace("/", "~")
    if actor:
        params = {"clean": "true", "format": "json", "status": "SUCCEEDED"}
        if token:
            params["token"] = token
        return (f"https://api.apify.com/v2/actors/{urllib.parse.quote(actor, safe='~')}"
                f"/runs/last/dataset/items?{urllib.parse.urlencode(params)}",
                f"actor {actor}")

    url = (cfg.get("apify_dataset_url") or "").strip()
    if not url:
        raise RuntimeError("no Apify actor or dataset configured")
    # Query params are an Apify API feature; a plain file or static JSON has none.
    if url.startswith(("http://", "https://")):
        base = url.split("?")[0].rstrip("/")
        params = {"clean": "true", "desc": "true", "limit": "500"}
        if token:
            params["token"] = token
        return f"{base}?{urllib.parse.urlencode(params)}", "dataset"
    return url, "dataset"


def feed_rows(payload) -> list[dict]:
    """Every row of a price feed, whatever wrapper it arrived in.

    A list already; a dict of named lists (gainers / losers / most-traded); or
    an envelope such as {"success": true, "data": [...]}. All three show up in
    the wild, so unwrap rather than fail."""
    if isinstance(payload, list):
        return [row for row in payload if isinstance(row, dict)]
    if isinstance(payload, dict):
        found = []
        for value in payload.values():
            if isinstance(value, list):
                found.extend(row for row in value if isinstance(row, dict))
        return found
    return []


def source_apify(cfg: dict, symbols: list[str]) -> dict:
    """Newest row per ticker from an Apify actor run or dataset."""
    url, label = apify_endpoint(cfg)
    rows = feed_rows(http_json(url))
    if not rows:
        raise RuntimeError(f"{label} returned no usable rows")
    out = {}
    for item in rows:
        _, raw_symbol = feed_field(item, FEED_SYMBOL_KEYS)
        sym = str(raw_symbol or "").strip().upper()
        if not sym or sym in out or sym not in symbols:
            continue
        price, currency = feed_price(item)
        # Rows that carry no price at all are normal for some actors - a
        # most-traded-by-volume entry has a ticker and a volume and nothing else.
        if price is None or price <= 0:
            continue
        _, as_of = feed_field(item, FEED_DATE_KEYS)
        if not currency:
            _, named = feed_field(item, FEED_CURRENCY_KEYS)
            currency = str(named or "")
        out[sym] = {"price": price, "as_of": str(as_of or ""), "currency": currency}
    return out


def source_rapidapi(cfg: dict, symbols: list[str]) -> dict:
    """RapidAPI quotes, in either of the two shapes these endpoints come in.

    With {symbol} in the URL it is a per-ticker quote and we ask once per
    ticker. Without it the endpoint returns the whole market in one response,
    so we fetch once and pick our rows out of it - which is both correct and a
    great deal kinder to a rate limit than five identical requests.
    """
    headers = {"x-rapidapi-key": cfg["rapidapi_key"]}
    if cfg["rapidapi_host"]:
        headers["x-rapidapi-host"] = cfg["rapidapi_host"]
    template = cfg["rapidapi_url"]
    path = cfg["rapidapi_price_path"]

    if "{symbol}" not in template:
        try:
            data = http_json(template, headers=headers)
        except RuntimeError as exc:
            print(f"  {DIM}RapidAPI: {exc}{RESET}", file=sys.stderr)
            return {}
        wanted, out = set(symbols), {}
        for row in feed_rows(data):
            _, raw = feed_field(row, FEED_SYMBOL_KEYS)
            sym = str(raw or "").strip().upper()
            if sym not in wanted or sym in out:
                continue
            price, currency = feed_price(row)
            if price is None or price <= 0:
                continue
            _, as_of = feed_field(row, FEED_DATE_KEYS)
            if not currency:
                _, named = feed_field(row, FEED_CURRENCY_KEYS)
                currency = str(named or "")
            out[sym] = {"price": price, "as_of": str(as_of or "")[:10] or now_iso()[:10],
                        "currency": currency}
        return out

    out = {}
    for sym in symbols:
        url = template.replace("{symbol}", sym)
        try:
            data = http_json(url, headers=headers)
        except RuntimeError as exc:
            print(f"  {DIM}RapidAPI {sym}: {exc}{RESET}", file=sys.stderr)
            continue
        price = dig(data, path) if path else find_price(data)
        try:
            price = float(str(price).replace(",", "").strip("$ "))
        except (TypeError, ValueError):
            continue
        if price > 0:
            out[sym] = {"price": price, "as_of": now_iso()[:10], "currency": ""}
    return out


SEARCH_PROMPT = """Search the web for the most recent available share price of each security below.

{lines}

For Nairobi Securities Exchange tickers try mystocks.co.ke or kenyanstocks.com. \
The most recent close is acceptable. Cross-check each price against a second independent site.

Reply with ONLY a JSON object, no markdown fences and no commentary:
{{"quotes":[{{"symbol":"SCOM","name":"Safaricom Plc","price":36.50,"currency":"KES",\
"asOfDate":"2026-08-21","secondPrice":36.45,"note":""}}]}}

price and secondPrice must be plain numbers or null. secondPrice must come from a different \
site than price - it is a cross-check, so do not copy the same number twice. asOfDate is the \
ISO date the quote refers to, or null if the page does not say."""


def source_search(cfg: dict, stocks: list[sqlite3.Row]) -> dict:
    if not cfg["anthropic_api_key"]:
        raise RuntimeError("no Anthropic API key configured")
    lines = "\n".join(f"- {s['symbol']}"
                      + (f" ({s['name']})" if s["name"] else "")
                      + f" on {s['market']}" for s in stocks)
    body = {
        "model": cfg["anthropic_model"],
        "max_tokens": 1500,
        "messages": [{"role": "user", "content": SEARCH_PROMPT.format(lines=lines)}],
        "tools": [{"type": "web_search_20250305", "name": "web_search"}],
    }
    data = http_json(
        "https://api.anthropic.com/v1/messages",
        headers={"x-api-key": cfg["anthropic_api_key"], "anthropic-version": "2023-06-01"},
        payload=body, timeout=180,
    )
    text = "\n".join(b.get("text", "") for b in data.get("content", []) if b.get("type") == "text")
    text = text.replace("```json", "").replace("```", "").strip()
    start, end = text.find("{"), text.rfind("}")
    if start < 0 or end < 0:
        raise RuntimeError("no JSON in the model reply")
    quotes = json.loads(text[start:end + 1]).get("quotes", [])
    out = {}
    for q in quotes:
        sym = str(q.get("symbol", "")).upper()
        price = q.get("price")
        if not sym or not isinstance(price, (int, float)):
            continue
        out[sym] = {"price": float(price), "as_of": q.get("asOfDate") or "",
                    "currency": q.get("currency", ""), "second": q.get("secondPrice")}
    return out


# --------------------------------------------------------------------------- symbol list

NSE_LISTED_URL = "https://www.nse.co.ke/listed-companies/"
SYMBOLS_PATH = Path(os.environ.get("NSEWATCH_SYMBOLS", DB_PATH.parent / "nse_symbols.json"))
SYMBOLS_MAX_AGE_DAYS = 7

_TAGS = re.compile(r"<[^>]+>")
_HEADING = re.compile(r"<h6[^>]*>(.*?)</h6>", re.S | re.I)
_TRADING_SYMBOL = re.compile(r"Trading\s*Symbol\s*:", re.I)


def _plain(fragment: str) -> str:
    return html.unescape(_TAGS.sub(" ", fragment)).strip()


def parse_listed(page: str) -> list[dict]:
    """Pull {symbol, name} pairs out of the NSE listed-companies page.

    Anchored backwards, from each "Trading Symbol:" to the nearest heading
    above it. Scanning forwards from the heading instead looks natural and is
    wrong: a few entries wrap the symbol in a tag, and a forward scan runs
    straight past those into the next company, which silently shifts every
    later name onto the wrong symbol (Safaricom disappears entirely).
    """
    out, seen = [], set()
    for match in _TRADING_SYMBOL.finditer(page):
        tail = _plain(page[match.end():match.end() + 200])
        token = re.match(r"([A-Za-z0-9]+(?:\.[A-Za-z0-9]+)?)", tail)
        if not token:
            continue
        symbol = token.group(1).upper()
        if symbol in seen:
            continue
        headings = _HEADING.findall(page[:match.start()])
        seen.add(symbol)
        out.append({"symbol": symbol,
                    "name": re.sub(r"\s+", " ", _plain(headings[-1])) if headings else ""})
    return out


def fetch_symbols(timeout: int = 30) -> list[dict]:
    request = urllib.request.Request(NSE_LISTED_URL, headers={"User-Agent": f"{APP} (listed companies)"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as resp:
            page = resp.read().decode("utf-8", "replace")
    except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError) as exc:
        raise RuntimeError(f"could not read {NSE_LISTED_URL}: {exc}") from exc
    rows = parse_listed(page)
    # A layout change would parse as a handful of stray matches rather than an
    # error. Refuse to overwrite a good cache with that.
    if len(rows) < 20:
        raise RuntimeError(f"only {len(rows)} companies parsed from {NSE_LISTED_URL}; "
                           "the page layout has probably changed")
    return rows


def read_symbol_cache() -> dict | None:
    if not SYMBOLS_PATH.exists():
        return None
    try:
        cached = json.loads(SYMBOLS_PATH.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return None
    return cached if isinstance(cached, dict) and cached.get("symbols") else None


def cache_age_days(cached: dict | None) -> float | None:
    when = stale_days((cached or {}).get("fetched", ""))
    return None if when is None else float(when)


def ensure_symbols(force: bool = False) -> tuple[list[dict], str]:
    """Listed companies from the on-disk cache, refreshed from the NSE when due.

    Returns the rows plus a human-readable note about where they came from, so
    the interface can be honest about showing a week-old list.
    """
    cached = read_symbol_cache()
    age = cache_age_days(cached)
    fresh_enough = cached is not None and age is not None and age <= SYMBOLS_MAX_AGE_DAYS
    if not force and fresh_enough:
        return cached["symbols"], f"cached {cached.get('fetched', '')[:10]}"
    try:
        rows = fetch_symbols()
    except RuntimeError as exc:
        if cached:
            return cached["symbols"], f"{cached.get('fetched', '')[:10]} (refresh failed: {exc})"
        raise
    SYMBOLS_PATH.parent.mkdir(parents=True, exist_ok=True)
    SYMBOLS_PATH.write_text(json.dumps(
        {"fetched": now_iso(), "source": NSE_LISTED_URL, "symbols": rows}, indent=2) + "\n",
        encoding="utf-8")
    return rows, f"fetched {now_iso()[:10]} from nse.co.ke"


def known_symbols(conn: sqlite3.Connection) -> tuple[list[dict], str]:
    """The NSE list, plus anything already on the watchlist that it doesn't cover."""
    try:
        rows, origin = ensure_symbols()
    except RuntimeError as exc:
        rows, origin = [], f"unavailable ({exc})"
    seen = {r["symbol"] for r in rows}
    for stock in conn.execute("SELECT symbol, name FROM stocks ORDER BY symbol").fetchall():
        if stock["symbol"] not in seen:
            rows.append({"symbol": stock["symbol"], "name": stock["name"] or "", "own": True})
    return rows, origin


def suggest_symbols(query: str, rows: list[dict], limit: int = 8) -> list[dict]:
    """Rank by how directly the text matches: symbol first, then company name."""
    q = (query or "").strip().upper()
    if not q:
        return sorted(rows, key=lambda r: r["symbol"])[:limit]
    scored = []
    for row in rows:
        symbol, name = row["symbol"], (row.get("name") or "").upper()
        if symbol == q:
            rank = 0
        elif symbol.startswith(q):
            rank = 1
        elif name.startswith(q):
            rank = 2
        elif q in symbol:
            rank = 3
        elif q in name:
            rank = 4
        else:
            continue
        scored.append((rank, symbol, row))
    scored.sort(key=lambda item: (item[0], item[1]))
    return [row for _, _, row in scored[:limit]]


def active_sources(cfg: dict) -> list[str]:
    names = []
    if cfg["apify_actor"] or cfg["apify_dataset_url"]:
        names.append("dataset")
    if cfg["rapidapi_url"] and cfg["rapidapi_key"]:
        names.append("rapidapi")
    if cfg["anthropic_api_key"]:
        names.append("search")
    return names


# --------------------------------------------------------------------------- update

def gather(cfg: dict, stocks: list[sqlite3.Row]) -> dict:
    """Query every configured source. Returns {symbol: {source: reading}}."""
    symbols = [s["symbol"] for s in stocks]
    results: dict[str, dict] = {s: {} for s in symbols}
    runners = {
        "dataset": lambda: source_apify(cfg, symbols),
        "rapidapi": lambda: source_rapidapi(cfg, symbols),
        "search": lambda: source_search(cfg, stocks),
    }
    for name in active_sources(cfg):
        try:
            for sym, reading in runners[name]().items():
                if sym in results:
                    results[sym][name] = reading
        except (RuntimeError, json.JSONDecodeError, KeyError) as exc:
            print(f"  {YELLOW}{name} failed: {exc}{RESET}", file=sys.stderr)
    return results


def contemporary(readings: dict, within_days: int = STALE_WARN_DAYS) -> dict:
    """The readings recent enough to be compared with each other.

    Two sources only disagree if they are talking about the same moment. Once
    historical prices are imported, the newest row from an archive that stopped
    years ago sits alongside today's live quote, and comparing them reports a
    200% "disagreement" that is really just the passage of time.
    """
    stamped = {name: r for name, r in readings.items() if r.get("ts")}
    if len(stamped) < 2:
        return readings
    newest = max(r["ts"] for r in stamped.values())
    cutoff = (datetime.fromisoformat(newest) - timedelta(days=within_days)).isoformat()
    fresh = {name: r for name, r in stamped.items() if r["ts"] >= cutoff}
    return fresh or readings


def spread_of(readings: dict) -> float:
    prices = [r["price"] for r in readings.values()]
    if len(prices) < 2:
        return 0.0
    return (max(prices) - min(prices)) / min(prices) * 100


def stale_days(as_of: str) -> int | None:
    if not as_of:
        return None
    for fmt in ("%Y-%m-%d", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%S%z"):
        try:
            when = datetime.strptime(as_of[:len(datetime.now().strftime(fmt))], fmt)
            if when.tzinfo is None:
                when = when.replace(tzinfo=timezone.utc)
            return (datetime.now(timezone.utc) - when).days
        except ValueError:
            continue
    return None


def do_update(cfg: dict, conn: sqlite3.Connection, quiet: bool = False) -> tuple[int, int]:
    stocks = conn.execute("SELECT * FROM stocks ORDER BY symbol").fetchall()
    if not stocks:
        print("Nothing on the watchlist. Add one: nsewatch.py add SCOM")
        return 0, 0
    if not active_sources(cfg):
        die("No sources configured. Run: nsewatch.py config --help")

    results = gather(cfg, stocks)
    ts = now_iso()
    found = failed = 0

    for stock in stocks:
        sym = stock["symbol"]
        readings = results.get(sym, {})
        if not readings:
            failed += 1
            if not quiet:
                print(f"{sym:<6} {RED}no price from any source{RESET}")
            continue
        found += 1

        for source, reading in readings.items():
            reading["ts"] = ts
            conn.execute(
                "INSERT INTO readings (symbol, ts, price, source, as_of, currency) VALUES (?,?,?,?,?,?)",
                (sym, ts, reading["price"], source, reading.get("as_of", ""), reading.get("currency", "")),
            )

        if not quiet:
            print(format_line(stock, readings, conn))
    conn.commit()
    return found, failed


# --------------------------------------------------------------------------- display

def sparkline(values: list[float], width: int = 24) -> str:
    if not values:
        return " " * width
    points = values[-width:]
    lo, hi = min(points), max(points)
    if hi == lo:
        return BLOCKS[len(BLOCKS) // 2] * len(points)
    return "".join(BLOCKS[int((v - lo) / (hi - lo) * (len(BLOCKS) - 1))] for v in points)


PRIORITY = ("manual", "dataset", "rapidapi", "search")


def preferred(readings: dict) -> tuple[str, dict]:
    """Newest reading wins; where timestamps tie, fall back to source priority."""
    def rank(item):
        name, reading = item
        order = PRIORITY.index(name) if name in PRIORITY else len(PRIORITY)
        return (reading.get("ts", ""), -order)
    return max(readings.items(), key=rank)


def latest_readings(conn: sqlite3.Connection, symbol: str) -> dict:
    """The newest reading from each source that has ever quoted this symbol."""
    rows = conn.execute("""
        SELECT r.source, r.price, r.as_of, r.currency, r.ts
        FROM readings r
        JOIN (SELECT source, MAX(ts) AS newest FROM readings WHERE symbol=? GROUP BY source) latest
          ON r.source = latest.source AND r.ts = latest.newest
        WHERE r.symbol=?
    """, (symbol, symbol)).fetchall()
    return {r["source"]: {"price": r["price"], "as_of": r["as_of"],
                          "currency": r["currency"], "ts": r["ts"]} for r in rows}


def describe(stock: sqlite3.Row, readings: dict, conn: sqlite3.Connection) -> dict:
    """Everything a renderer needs for one row, as plain data.

    The terminal and the web interface both read this, so the alert bands and
    the cross-check warnings are decided in exactly one place.
    """
    sym = stock["symbol"]
    source, reading = preferred(readings)
    price = reading["price"]

    # The caller has already inserted this reading (uncommitted reads are
    # visible on the same connection), so the row is in here once already.
    history = [r["price"] for r in conn.execute(
        "SELECT price FROM readings WHERE symbol=? AND source=? ORDER BY ts", (sym, source)
    ).fetchall()] or [price]

    state, band = "plain", ""
    if stock["low"] is not None and price < stock["low"]:
        state, band = "low", f"below {stock['low']:g}"
    elif stock["high"] is not None and price > stock["high"]:
        state, band = "high", f"above {stock['high']:g}"
    elif stock["low"] is not None or stock["high"] is not None:
        state = "ok"

    # "text" is the full terminal wording; "short" is what fits on a chip in the
    # browser, where the per-source numbers are a hover away in the table anyway.
    flags = []
    current = contemporary(readings)
    spread = spread_of(current)
    if spread > SPREAD_WARN_PCT:
        detail = " ".join(f"{n}={r['price']:g}" for n, r in current.items())
        flags.append({"level": "bad", "short": f"sources disagree {spread:.1f}%",
                      "text": f"sources disagree {spread:.1f}% ({detail})"})
    elif len(current) > 1:
        label = f"{len(current)} sources agree"
        flags.append({"level": "dim", "short": label, "text": label})
    age = stale_days(reading.get("as_of", ""))
    if age is not None and age > STALE_WARN_DAYS:
        label = f"quote is {age}d old"
        flags.append({"level": "warn", "short": label, "text": label})
    elif age is None and reading.get("as_of"):
        flags.append({"level": "warn", "short": "undated", "text": "undated"})

    return {
        "symbol": sym, "name": stock["name"] or "", "market": stock["market"] or "",
        "low": stock["low"], "high": stock["high"],
        "price": price, "currency": reading.get("currency") or "", "source": source,
        "as_of": reading.get("as_of", ""), "ts": reading.get("ts", ""),
        "state": state, "band": band, "flags": flags, "history": history,
        "spread": round(spread, 2), "age_days": age,
        "sources": {name: r["price"] for name, r in sorted(readings.items())},
        "compared": sorted(current),
    }


LAMPS = {"low": RED + "▼", "high": GREEN + "▲", "ok": GREEN + "●", "plain": DIM + "·"}
FLAG_COLOUR = {"bad": RED, "warn": YELLOW, "dim": DIM}


def format_line(stock: sqlite3.Row, readings: dict, conn: sqlite3.Connection) -> str:
    row = describe(stock, readings, conn)
    band = ""
    if row["state"] == "low":
        band = f" {RED}{row['band']}{RESET}"
    elif row["state"] == "high":
        band = f" {GREEN}{row['band']}{RESET}"
    flags = "  ".join(f"{FLAG_COLOUR[f['level']]}{f['text']}{RESET}" for f in row["flags"])
    return (f"{LAMPS[row['state']]}{RESET} {BOLD}{row['symbol']:<6}{RESET} "
            f"{row['price']:>10,.2f} {row['currency']:<4} "
            f"{DIM}{sparkline(row['history'])}{RESET}{band}  " + flags)


# --------------------------------------------------------------------------- market hours

def nse_open(when: datetime | None = None) -> bool:
    """NSE trades 09:30-15:00 EAT (UTC+3), Monday to Friday."""
    when = when or datetime.now(timezone.utc)
    if when.weekday() >= 5:
        return False
    minutes = when.hour * 60 + when.minute
    return 390 <= minutes <= 720


# --------------------------------------------------------------------------- web page

# Series colours are the three all-pairs-validated categorical slots, bound to a
# source by name so a source never changes colour when another one drops out.
# "manual" deliberately gets no hue: it is hand-entered, sparse, and a fourth
# hue does not clear the colour-blindness floor against the other three, so it
# is drawn as neutral diamonds instead (shape carrying identity, not colour).

UNLOCK_PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<title>nsewatch</title>
<style>
:root{color-scheme:light dark}
*{box-sizing:border-box}
body{margin:0;min-height:100dvh;display:flex;align-items:center;justify-content:center;
  font:16px/1.5 system-ui,-apple-system,"Segoe UI",sans-serif;
  background:#f9f9f7;color:#0b0b0b;padding:24px}
@media (prefers-color-scheme:dark){body{background:#0d0d0d;color:#fff}}
form{width:100%;max-width:320px;text-align:center}
h1{font-size:20px;margin:0 0 6px}
p{color:#898781;font-size:13px;margin:0 0 20px}
input{width:100%;font:inherit;text-align:center;letter-spacing:.18em;padding:13px;
  border-radius:12px;border:1px solid rgba(128,128,128,.4);background:transparent;
  color:inherit;margin-bottom:12px}
button{width:100%;font:inherit;padding:13px;border-radius:12px;border:0;
  background:#2a78d6;color:#fff;font-weight:600}
.bad{color:#d03b3b;font-size:13px;min-height:20px}
</style></head><body>
<form id="f">
  <h1>nsewatch</h1>
  <p>Enter the passcode for this watchlist</p>
  <input id="k" type="password" inputmode="numeric" autocomplete="current-password"
         placeholder="passcode" autofocus>
  <button type="submit">Unlock</button>
  <p class="bad" id="e"></p>
</form>
<script>
function remember(key){
  // A cookie, not just localStorage: the page itself is a navigation, and a
  // navigation cannot carry a header, so localStorage alone can never get the
  // document loaded - only its fetches.
  document.cookie = "nsewatch=" + encodeURIComponent(key) +
                    "; path=/; max-age=31536000; SameSite=Lax";
  try{ localStorage.setItem("nsewatch-token", key); }catch(e){}
}
async function tryKey(key){
  // Only ever remember a passcode the service has actually accepted.
  const res = await fetch("/api/state", {headers: {"X-Access-Token": key}});
  if(!res.ok) return false;
  remember(key);
  return true;
}
const note = document.getElementById("e");
document.getElementById("f").onsubmit = async (ev) => {
  ev.preventDefault();
  const key = document.getElementById("k").value.trim();
  if(await tryKey(key)) location.replace("/");
  else note.textContent = "That passcode was not accepted.";
};
// A home-screen icon keeps whatever URL it was saved with, so it can arrive
// carrying a passcode that has since been changed. Never store one unchecked:
// doing so overwrites a good saved passcode with a stale one on every launch.
const fromUrl = new URLSearchParams(location.search).get("key");
if(fromUrl){
  history.replaceState(null, "", location.pathname);
  tryKey(fromUrl).then((ok) => {
    if(ok) location.replace("/");
    else note.textContent = "The saved passcode is out of date - enter the current one.";
  });
}
</script></body></html>
"""

CLOSED_PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>nsewatch</title>
<style>*{box-sizing:border-box}
body{margin:0;min-height:100dvh;display:flex;align-items:center;justify-content:center;padding:24px;
 font:16px/1.6 system-ui,-apple-system,"Segoe UI",sans-serif;background:#f9f9f7;color:#0b0b0b}
@media (prefers-color-scheme:dark){body{background:#0d0d0d;color:#fff}}
div{max-width:420px}code{background:rgba(128,128,128,.18);padding:2px 6px;border-radius:5px}
</style></head><body><div>
<h1>Locked</h1>
<p>This nsewatch has no passcode set, so it will not accept connections from other
devices. Set one on the machine running it:</p>
<p><code>nsewatch.py config --access-token YOUR-PASSCODE</code></p>
</div></body></html>
"""


def png_icon(size: int, scale: int = 1) -> bytes:
    """A small PNG drawn by hand - a sparkline on a dark tile.

    Written out byte by byte because the standard library has no image writer
    and the whole point of this project is that there is nothing to install.
    """
    bg = (26, 26, 25)
    ink = (58, 135, 229)
    w = h = size
    # a rising line, the same shape the tiles draw
    points = [0.55, 0.62, 0.48, 0.66, 0.58, 0.74, 0.70, 0.86, 0.80, 0.93]
    thickness = max(2, size // 16)
    pad = size // 6
    rows = []
    span = w - 2 * pad
    for y in range(h):
        row = bytearray([0])                     # filter byte: none
        for x in range(w):
            colour = bg
            if pad <= x < w - pad:
                t = (x - pad) / max(span - 1, 1) * (len(points) - 1)
                i = min(int(t), len(points) - 2)
                frac = t - i
                value = points[i] + (points[i + 1] - points[i]) * frac
                line_y = (h - pad) - value * (h - 2 * pad)
                if abs(y - line_y) <= thickness / 2:
                    colour = ink
            row += bytes(colour)
        rows.append(bytes(row))

    raw = b"".join(rows)

    def chunk(tag: bytes, data: bytes) -> bytes:
        import binascii
        return (len(data).to_bytes(4, "big") + tag + data
                + (binascii.crc32(tag + data) & 0xFFFFFFFF).to_bytes(4, "big"))

    header = w.to_bytes(4, "big") + h.to_bytes(4, "big") + bytes([8, 2, 0, 0, 0])
    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", header)
            + chunk(b"IDAT", zlib.compress(raw, 9)) + chunk(b"IEND", b""))


def ico_bytes(sizes=(16, 32, 48, 64, 128, 256)) -> bytes:
    """A multi-size .ico wrapping the same PNGs the web app uses.

    Vista and later accept PNG payloads inside an icon directory, so the whole
    file is a small header plus the images already generated above.
    """
    images = [png_icon(size) for size in sizes]
    header = struct.pack("<HHH", 0, 1, len(images))
    offset = 6 + 16 * len(images)
    entries, blob = b"", b""
    for size, data in zip(sizes, images):
        entries += struct.pack("<BBBBHHII", size % 256, size % 256, 0, 0, 1, 32,
                               len(data), offset)
        blob += data
        offset += len(data)
    return header + entries + blob


MANIFEST = json.dumps({
    "name": "nsewatch",
    "short_name": "nsewatch",
    "description": "Nairobi Securities Exchange watchlist",
    "start_url": "/",
    "scope": "/",
    "display": "standalone",
    "orientation": "portrait",
    "background_color": "#1a1a19",
    "theme_color": "#1a1a19",
    "icons": [
        {"src": "/icon-192.png", "sizes": "192x192", "type": "image/png", "purpose": "any"},
        {"src": "/icon-512.png", "sizes": "512x512", "type": "image/png", "purpose": "any"},
        {"src": "/icon-180.png", "sizes": "180x180", "type": "image/png"},
    ],
}, indent=2)


PAGE = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<title>nsewatch</title>
<link rel="manifest" href="/manifest.webmanifest">
<link rel="apple-touch-icon" href="/icon-180.png">
<link rel="icon" type="image/png" href="/icon-192.png">
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-title" content="nsewatch">
<meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">
<meta name="theme-color" content="#fcfcfb" media="(prefers-color-scheme: light)">
<meta name="theme-color" content="#1a1a19" media="(prefers-color-scheme: dark)">
<meta name="mobile-web-app-capable" content="yes">
<style>
:root{
  color-scheme:light;
  --surface-1:#fcfcfb; --page:#f9f9f7;
  --text-primary:#0b0b0b; --text-secondary:#52514e; --muted:#898781;
  --grid:#e1e0d9; --axis:#c3c2b7; --border:rgba(11,11,11,.10); --wash:rgba(11,11,11,.045);
  --series-1:#2a78d6; --series-2:#eb6834; --series-3:#1baf7a;
  --good:#0ca30c; --warning:#fab219; --serious:#ec835a; --critical:#d03b3b;
  --success-text:#006300;
}
@media (prefers-color-scheme:dark){
  :root:where(:not([data-theme="light"])){
    color-scheme:dark;
    --surface-1:#1a1a19; --page:#0d0d0d;
    --text-primary:#ffffff; --text-secondary:#c3c2b7; --muted:#898781;
    --grid:#2c2c2a; --axis:#383835; --border:rgba(255,255,255,.10); --wash:rgba(255,255,255,.06);
    --series-1:#3987e5; --series-2:#d95926; --series-3:#199e70;
    --success-text:#0ca30c;
  }
}
:root[data-theme="dark"]{
  color-scheme:dark;
  --surface-1:#1a1a19; --page:#0d0d0d;
  --text-primary:#ffffff; --text-secondary:#c3c2b7; --muted:#898781;
  --grid:#2c2c2a; --axis:#383835; --border:rgba(255,255,255,.10); --wash:rgba(255,255,255,.06);
  --series-1:#3987e5; --series-2:#d95926; --series-3:#199e70;
  --success-text:#0ca30c;
}
*{box-sizing:border-box}
body{
  margin:0; background:var(--page); color:var(--text-primary);
  font:15px/1.5 system-ui,-apple-system,"Segoe UI",sans-serif;
}
.wrap{max-width:1080px; margin:0 auto; padding:28px 20px 64px}
h1{font-size:20px; margin:0; letter-spacing:-.01em}
h2{font-size:15px; margin:0 0 12px; font-weight:600}
.sub{margin:3px 0 0; color:var(--text-secondary); font-size:13px}
.top{display:flex; justify-content:space-between; align-items:flex-start; gap:16px; flex-wrap:wrap}
.top-right{display:flex; align-items:center; gap:8px; flex-wrap:wrap}

.btn{
  font:inherit; font-size:13px; padding:7px 12px; border-radius:8px;
  border:1px solid var(--border); background:var(--surface-1); color:var(--text-primary);
  cursor:pointer; text-decoration:none; display:inline-block; white-space:nowrap;
}
.btn:hover{background:var(--wash)}
.btn[hidden],[hidden]{display:none !important}
.btn:disabled{opacity:.5; cursor:default}
.btn.primary{background:var(--text-primary); color:var(--surface-1); border-color:var(--text-primary)}
.btn.danger{color:var(--critical)}
.btn.small{padding:4px 9px; font-size:12px}

.tabs{display:flex; gap:2px; background:var(--wash); padding:3px; border-radius:9px}
.tab{font:inherit; font-size:13px; padding:5px 12px; border:0; border-radius:7px;
     background:transparent; color:var(--text-secondary); cursor:pointer}
.tab.on{background:var(--surface-1); color:var(--text-primary); box-shadow:0 1px 2px rgba(0,0,0,.06)}

.filters{display:flex; align-items:center; gap:10px; flex-wrap:wrap; margin:22px 0 16px}
.seg{display:flex; gap:2px; background:var(--wash); padding:3px; border-radius:9px}
.seg button{font:inherit; font-size:12px; padding:4px 10px; border:0; border-radius:7px;
            background:transparent; color:var(--text-secondary); cursor:pointer}
.seg button.on{background:var(--surface-1); color:var(--text-primary); font-weight:600}
.ctl{font-size:12px; color:var(--text-secondary); display:flex; align-items:center; gap:6px}
select,input{
  font:inherit; font-size:13px; padding:6px 8px; border-radius:8px;
  border:1px solid var(--border); background:var(--surface-1); color:var(--text-primary);
}
.grow{flex:1}
.spacer{flex:1}

.panel{
  background:var(--surface-1); border:1px solid var(--border);
  border-radius:12px; padding:18px; margin-bottom:18px;
}
.msg{
  border-radius:10px; padding:10px 13px; margin-bottom:14px; font-size:13px;
  border:1px solid var(--border); background:var(--surface-1);
}
.msg.bad{border-color:var(--critical); color:var(--critical)}

.tiles{display:grid; gap:12px; grid-template-columns:repeat(auto-fill,minmax(320px,1fr))}
.tile{
  background:var(--surface-1); border:1px solid var(--border); border-radius:12px;
  padding:15px 16px; cursor:pointer; text-align:left; font:inherit; color:inherit;
  display:flex; flex-direction:column; gap:9px; width:100%; min-width:0; overflow:hidden;
}
.tile:hover{background:var(--wash)}
.tile.muted{opacity:.55}
.tile.on{border-color:var(--text-secondary)}
.tile-head{display:flex; justify-content:space-between; align-items:baseline; gap:10px}
.sym{font-weight:650; letter-spacing:.01em}
.nm{color:var(--text-secondary); font-size:12px; font-weight:400}
.val{font-size:26px; font-weight:600; line-height:1.1}
.cur{font-size:12px; color:var(--text-secondary); font-weight:400; margin-left:4px}
.tile-foot{display:flex; align-items:flex-end; justify-content:space-between; gap:12px; min-width:0}
.chips{display:flex; flex-wrap:wrap; gap:5px; min-width:0}
.chip{
  font-size:11px; padding:2px 7px; border-radius:999px; border:1px solid var(--border);
  color:var(--text-secondary); display:inline-flex; align-items:center; gap:4px;
  min-width:0; max-width:100%; overflow-wrap:anywhere;
}
.tile-foot svg{flex:none}
.chip.crit{border-color:var(--critical); color:var(--critical)}
.chip.warn{border-color:var(--warning); color:var(--text-primary)}
.chip.good{border-color:var(--good); color:var(--success-text)}
.chip i{font-style:normal}
.none{color:var(--muted); font-size:13px; padding:26px 0; text-align:center}

.detail-head{display:flex; justify-content:space-between; align-items:flex-start; gap:14px; flex-wrap:wrap}
.hero{font-size:48px; font-weight:600; line-height:1.05; letter-spacing:-.02em; margin:6px 0 0}
.hero-cur{font-size:16px; font-weight:400; color:var(--text-secondary); margin-left:6px}
.meta{color:var(--text-secondary); font-size:12px; margin-top:4px}
.chart-wrap{position:relative; margin-top:14px}
.legend{display:flex; flex-wrap:wrap; gap:14px; margin-top:10px; font-size:12px; color:var(--text-secondary)}
.legend span{display:inline-flex; align-items:center; gap:6px}
.tip{
  position:absolute; pointer-events:none; opacity:0; transition:opacity .08s;
  background:var(--surface-1); border:1px solid var(--border); border-radius:9px;
  padding:8px 10px; font-size:12px; box-shadow:0 4px 14px rgba(0,0,0,.13);
  min-width:132px; z-index:5;
}
.tip.on{opacity:1}
.tip .when{color:var(--text-secondary); margin-bottom:5px}
.tip-row{display:flex; align-items:center; gap:7px; justify-content:space-between}
.tip-row b{font-weight:600; font-variant-numeric:tabular-nums}
.tip-row span{color:var(--text-secondary)}
table{width:100%; border-collapse:collapse; font-size:13px; margin-top:12px}
th,td{text-align:left; padding:7px 9px; border-bottom:1px solid var(--grid)}
th{color:var(--text-secondary); font-weight:600; font-size:12px}
td.num{text-align:right; font-variant-numeric:tabular-nums}
.rowform{display:flex; gap:8px; flex-wrap:wrap; align-items:flex-end}
.field{display:flex; flex-direction:column; gap:4px}
.field label{font-size:12px; color:var(--text-secondary)}
.field input{width:150px}
.ac-wrap{position:relative}
.ac-wrap input{width:240px}
.ac{
  position:absolute; top:100%; left:0; right:0; z-index:20; margin:4px 0 0; padding:4px;
  list-style:none; background:var(--surface-1); border:1px solid var(--border);
  border-radius:10px; box-shadow:0 6px 20px rgba(0,0,0,.15);
  max-height:264px; overflow-y:auto;
}
.ac-item{
  display:flex; gap:9px; align-items:baseline; padding:6px 8px;
  border-radius:7px; cursor:pointer; min-width:0;
}
.ac-item.on,.ac-item:hover{background:var(--wash)}
.ac-sym{font-weight:650; font-size:13px; min-width:68px; flex:none}
.ac-name{
  color:var(--text-secondary); font-size:12px;
  overflow:hidden; text-overflow:ellipsis; white-space:nowrap;
}
.hint{font-size:11px; color:var(--muted); margin-top:6px}
.cfg{display:flex; flex-direction:column; gap:12px}
.cfg-row{display:flex; gap:10px; align-items:center; flex-wrap:wrap}
.cfg-row label{font-size:13px; width:190px; color:var(--text-secondary)}
.cfg-row input{flex:1; min-width:220px}
.tag{font-size:11px; color:var(--muted); border:1px solid var(--border); border-radius:999px; padding:1px 7px}
.loading{opacity:.55}

/* Phone. Installed to the home screen there is no browser chrome, so the page
   owns the notch and the home indicator - hence the safe-area padding. */
@media (max-width: 620px){
  .wrap{padding:calc(14px + env(safe-area-inset-top)) 14px
        calc(28px + env(safe-area-inset-bottom));}
  .top{gap:10px}
  .top-right{width:100%; justify-content:space-between}
  h1{font-size:18px}
  .tiles{grid-template-columns:1fr; gap:10px}
  .filters{gap:8px; margin:16px 0 12px}
  .filters .spacer{display:none}
  .btn{padding:10px 14px}          /* a comfortable touch target */
  .seg button{padding:8px 12px}
  select,input{padding:9px 10px; font-size:16px}   /* 16px stops iOS zooming in */
  .field input,.ac-wrap input{width:100%}
  .field,.field.grow{flex:1 1 100%}
  .rowform{gap:10px}
  .val{font-size:24px}
  .hero{font-size:40px}
  .detail-head{gap:10px}
  .panel{padding:14px}
  .cfg-row label{width:100%}
  .cfg-row input{min-width:0; width:100%}
  table{font-size:12px}
  th,td{padding:6px 5px}
}
@media (display-mode: standalone){
  /* Installed: nothing to go "back" to, so make the header feel like a title bar */
  body{overscroll-behavior-y:contain}
}
</style>
</head>
<body>
<main class="wrap">
  <header class="top">
    <div>
      <h1>nsewatch</h1>
      <p class="sub" id="sub">Loading…</p>
    </div>
    <div class="top-right">
      <span class="chip" id="market"></span>
      <span class="chip" id="auto-state" hidden></span>
      <nav class="tabs">
        <button class="tab on" data-view="watch" type="button">Watchlist</button>
        <button class="tab" data-view="sources" type="button">Sources</button>
      </nav>
      <select id="theme" class="btn" title="Colour theme">
        <option value="system">Theme: system</option>
        <option value="light">Theme: light</option>
        <option value="dark">Theme: dark</option>
      </select>
    </div>
  </header>

  <div id="msg" class="msg" hidden></div>

  <section id="view-watch">
    <div class="filters">
      <span class="ctl">Chart range</span>
      <div class="seg" id="range">
        <button type="button" data-days="7">7d</button>
        <button type="button" data-days="30">30d</button>
        <button type="button" data-days="90">90d</button>
        <button type="button" data-days="0" class="on">All</button>
      </div>
      <label class="ctl">Auto-refresh
        <select id="auto">
          <option value="0">off</option>
          <option value="60">60s</option>
          <option value="300">5m</option>
          <option value="900">15m</option>
        </select>
      </label>
      <span class="spacer"></span>
      <button class="btn primary" id="btn-update" type="button">Update now</button>
      <button class="btn" id="btn-add" type="button">Add ticker</button>
      <a class="btn" id="btn-export" href="/api/export.csv">Export CSV</a>
      <button class="btn" id="btn-hide-all" type="button">Hide all</button>
      <button class="btn" id="btn-show-all" type="button" hidden></button>
    </div>

    <form class="panel" id="addform" hidden>
      <h2>Add a ticker</h2>
      <div class="rowform">
        <div class="field ac-wrap">
          <label for="f-sym">Symbol or company</label>
          <input id="f-sym" required placeholder="Type SCOM or Safaricom" autocomplete="off"
                 role="combobox" aria-expanded="false" aria-autocomplete="list"
                 aria-controls="f-sym-list">
          <ul id="f-sym-list" class="ac" role="listbox" aria-label="Matching companies" hidden></ul>
        </div>
        <div class="field grow"><label for="f-name">Name</label><input id="f-name" placeholder="filled in for you"></div>
        <div class="field"><label for="f-mkt">Market</label><input id="f-mkt" value="NSE Kenya"></div>
        <div class="field"><label for="f-low">Alert below</label><input id="f-low" type="number" step="any" min="0"></div>
        <div class="field"><label for="f-high">Alert above</label><input id="f-high" type="number" step="any" min="0"></div>
        <button class="btn primary" type="submit">Save</button>
      </div>
      <p class="hint" id="f-sym-hint"></p>
    </form>

    <div id="tiles" class="tiles"></div>
    <section class="panel detail" id="detail" hidden></section>
  </section>

  <section id="view-sources" hidden>
    <div class="panel">
      <h2>Sources</h2>
      <p class="sub" id="cfg-note"></p>
      <form class="cfg" id="cfgform"></form>
      <div style="margin-top:14px"><button class="btn primary" type="submit" form="cfgform">Save sources</button></div>
    </div>
  </section>
</main>

<script>
"use strict";
// A home-screen shortcut can only carry the passcode in the URL. Take it,
// remember it on this device, and scrub it from the address so it is not left
// sitting in history or a shared screenshot.
(() => {
  const key = new URLSearchParams(location.search).get("key");
  if(!key) return;
  document.cookie = "nsewatch=" + encodeURIComponent(key) +
                    "; path=/; max-age=31536000; SameSite=Lax";
  try{ localStorage.setItem("nsewatch-token", key); }catch(e){}
  history.replaceState(null, "", location.pathname + location.hash);
})();
const NS = "http://www.w3.org/2000/svg";
// Fixed entity -> colour slot. Never reassigned by rank or series count.
const SERIES = { dataset:"var(--series-1)", rapidapi:"var(--series-2)", search:"var(--series-3)" };
const ORDER = ["history","dataset","rapidapi","search","manual"];
// Only hand-logged prices are drawn as separate points; an imported archive is
// a continuous series like any feed, just recessive - it is context for the
// live line, not a fourth thing competing with it for a colour.
const isDots = (name) => name === "manual";
const seriesColour = (name) => SERIES[name] || "var(--muted)";
const ui = { data:null, sel:null, days:0, hist:null, table:false, timer:null,
             busy:false, showHidden:false };

const $ = (s) => document.querySelector(s);
function el(tag, cls, text){ const e=document.createElement(tag); if(cls) e.className=cls;
  if(text!=null) e.textContent=text; return e; }
function svg(tag, attrs){ const e=document.createElementNS(NS,tag);
  for(const k in attrs) e.setAttribute(k, attrs[k]); return e; }
function colourOf(src){ return seriesColour(src); }
function money(n){ return n==null ? "—" :
  n.toLocaleString(undefined,{minimumFractionDigits:2, maximumFractionDigits:2}); }
// Axis labels have to carry the year once a chart covers more than one, or two
// decades of history read as a few months.
function axisDate(ms, spanMs){
  const d = new Date(ms);
  if(isNaN(d)) return "";
  const DAY = 86400000;
  if(spanMs > 3*365*DAY) return d.toLocaleDateString(undefined,{year:"numeric"});
  if(spanMs > 180*DAY)   return d.toLocaleDateString(undefined,{month:"short", year:"numeric"});
  if(spanMs > 20*DAY)    return d.toLocaleDateString(undefined,{month:"short", day:"numeric"});
  return d.toLocaleDateString(undefined,{month:"short", day:"numeric"});
}
function shortDate(iso){ const d=new Date(iso); return isNaN(d) ? String(iso).slice(0,10) :
  d.toLocaleDateString(undefined,{month:"short", day:"numeric"}); }
function stamp(iso){ const d=new Date(iso); return isNaN(d) ? String(iso) :
  d.toLocaleString(undefined,{dateStyle:"medium", timeStyle:"short"}); }

function authHeaders(extra){
  const h = Object.assign({}, extra || {});
  let token = "";
  try{ token = localStorage.getItem("nsewatch-token") || ""; }catch(e){}
  if(token) h["X-Access-Token"] = token;
  return h;
}
async function api(path, body){
  const opts = body
    ? { method:"POST", headers:authHeaders({"Content-Type":"application/json"}),
        body:JSON.stringify(body) }
    : { headers:authHeaders() };
  const res = await fetch(path, opts);
  if(res.status === 401){
    // The passcode changed or was cleared on the server; ask for it again.
    // Clear the cookie too, or the reload authenticates with the same stale
    // value and lands straight back here.
    document.cookie = "nsewatch=; path=/; max-age=0; SameSite=Lax";
    try{ localStorage.removeItem("nsewatch-token"); }catch(e){}
    location.reload();
    throw new Error("passcode required");
  }
  const data = await res.json().catch(() => ({ error:"bad response from nsewatch" }));
  if(!res.ok) throw new Error(data.error || ("request failed (" + res.status + ")"));
  return data;
}
function say(text, bad){
  const box = $("#msg");
  if(!text){ box.hidden = true; return; }
  box.hidden = false; box.textContent = text;
  box.className = bad ? "msg bad" : "msg";
}

// ---- watchlist -------------------------------------------------------------
function render(){
  const d = ui.data;
  $("#sub").textContent = d.sources.length
    ? ("Sources: " + d.sources.join(", ") + " · cross-checked on every pass")
    : "No sources configured yet — open Sources to add one.";
  const m = $("#market");
  m.textContent = d.market_open ? "NSE open" : "NSE closed";
  m.className = d.market_open ? "chip good" : "chip";

  // Say plainly whether anything is updating by itself, and when it last did.
  const auto = $("#auto-state");
  const poll = d.poll || {};
  if(!poll.running){
    auto.hidden = true;
  } else {
    auto.hidden = false;
    const every = poll.interval >= 60
      ? Math.round(poll.interval / 60) + "m"
      : poll.interval + "s";
    const bits = ["updating every " + every];
    if(poll.market_hours) bits.push("market hours only");
    if(poll.last) bits.push("last " + stamp(poll.last));
    else if(poll.note) bits.push(poll.note);
    auto.textContent = bits.join(" · ");
    auto.title = poll.note || "";
  }

  const host = $("#tiles");
  host.textContent = "";
  const hiddenCount = d.stocks.filter((s) => s.hidden).length;
  const shown = ui.showHidden ? d.stocks : d.stocks.filter((s) => !s.hidden);

  // Hidden tickers are still polled, so say so rather than let them look dropped.
  const restore = $("#btn-show-all");
  restore.hidden = hiddenCount === 0;
  restore.textContent = ui.showHidden
    ? "Hide " + hiddenCount + " again"
    : "Show " + hiddenCount + " hidden";
  $("#btn-hide-all").hidden = shown.length === 0 && !ui.showHidden;

  if(!d.stocks.length){
    host.appendChild(el("p","none","Watchlist is empty. Add a ticker to start."));
    return;
  }
  if(!shown.length){
    const note = el("p","none",
      hiddenCount + " tickers hidden from view — still updating in the background.");
    host.appendChild(note);
    return;
  }
  for(const s of shown) host.appendChild(tile(s));
}

function tile(s){
  const b = el("button","tile"); b.type = "button";
  if(s.symbol === ui.sel) b.classList.add("on");
  if(s.hidden) b.classList.add("muted");

  const head = el("div","tile-head");
  const left = el("div");
  left.appendChild(el("span","sym", s.symbol));
  if(s.name) left.appendChild(el("span","nm", " " + s.name));
  head.appendChild(left);
  if(s.state === "low" || s.state === "high"){
    const c = el("span", s.state === "low" ? "chip crit" : "chip good");
    c.appendChild(el("i", null, s.state === "low" ? "▼" : "▲"));
    c.appendChild(el("span", null, s.band));
    head.appendChild(c);
  }
  b.appendChild(head);

  if(s.price == null){
    b.appendChild(el("p","none","No readings yet"));
  } else {
    const v = el("div","val");
    v.appendChild(el("span", null, money(s.price)));
    if(s.currency) v.appendChild(el("span","cur", s.currency));
    b.appendChild(v);

    const foot = el("div","tile-foot");
    const chips = el("div","chips");
    for(const f of s.flags){
      const cls = f.level === "bad" ? "chip crit" : f.level === "warn" ? "chip warn" : "chip";
      const c = el("span", cls);
      c.appendChild(el("i", null, f.level === "bad" ? "✕" : f.level === "warn" ? "⚠" : "✓"));
      c.appendChild(el("span", null, f.short || f.text));
      c.title = f.text;
      chips.appendChild(c);
    }
    foot.appendChild(chips);
    foot.appendChild(spark(s.history));
    b.appendChild(foot);
  }
  b.onclick = () => open(s.symbol);
  return b;
}

// Stat-tile trend glyph: de-emphasis line, current point in the accent.
function spark(vals){
  const W=132, H=32, P=3;
  const s = svg("svg",{ width:W, height:H, viewBox:"0 0 "+W+" "+H, "aria-hidden":"true" });
  if(!vals || !vals.length) return s;
  const pts = vals.slice(-24);
  if(pts.length === 1) pts.unshift(pts[0]);
  const lo=Math.min.apply(null,pts), hi=Math.max.apply(null,pts);
  const x=(i)=> P + i*(W-2*P)/(pts.length-1);
  const y=(v)=> hi===lo ? H/2 : H-P-((v-lo)/(hi-lo))*(H-2*P);
  s.appendChild(svg("polyline",{ fill:"none", stroke:"var(--muted)", "stroke-width":"2",
    "stroke-linejoin":"round", "stroke-linecap":"round",
    points: pts.map((v,i)=> x(i)+","+y(v)).join(" ") }));
  s.appendChild(svg("circle",{ cx:x(pts.length-1), cy:y(pts[pts.length-1]), r:"4",
    fill:"var(--series-1)", stroke:"var(--surface-1)", "stroke-width":"2" }));
  return s;
}

// ---- detail ----------------------------------------------------------------
async function open(sym){
  if(ui.sel === sym){
    ui.sel=null; ui.hist=null; $("#detail").hidden=true;
    history.replaceState(null,"",location.pathname);
    render(); return;
  }
  ui.sel = sym;
  history.replaceState(null,"","#" + encodeURIComponent(sym));
  render();
  try{
    ui.hist = await api("/api/history?symbol=" + encodeURIComponent(sym) + "&days=" + ui.days);
    drawDetail();
  }catch(err){ say(err.message, true); }
}

function drawDetail(){
  const h = ui.hist, box = $("#detail");
  box.hidden = false;
  box.textContent = "";

  const head = el("div","detail-head");
  const left = el("div");
  const title = el("div");
  title.appendChild(el("span","sym", h.symbol));
  if(h.name) title.appendChild(el("span","nm", " " + h.name));
  left.appendChild(title);

  const last = lastReading(h);
  const hero = el("div","hero");
  hero.appendChild(el("span", null, last ? money(last.price) : "—"));
  if(h.currency) hero.appendChild(el("span","hero-cur", h.currency));
  left.appendChild(hero);
  const bits = [];
  if(last) bits.push("latest " + last.source + " · " + stamp(last.ts));
  if(h.low != null) bits.push("alert below " + h.low);
  if(h.high != null) bits.push("alert above " + h.high);
  bits.push(h.count + " reading" + (h.count===1?"":"s") + (ui.days?(" in the last "+ui.days+" days"):""));
  left.appendChild(el("div","meta", bits.join("  ·  ")));
  head.appendChild(left);

  const acts = el("div","chips");
  const logBtn = el("button","btn small","Log price"); logBtn.type="button";
  logBtn.onclick = () => logPrice(h.symbol);
  const tblBtn = el("button","btn small", ui.table ? "Hide table" : "Show table"); tblBtn.type="button";
  tblBtn.onclick = () => { ui.table = !ui.table; drawDetail(); };
  const isHidden = (ui.data.stocks.find((s) => s.symbol === h.symbol) || {}).hidden;
  const hideBtn = el("button","btn small", isHidden ? "Unhide" : "Hide"); hideBtn.type="button";
  hideBtn.onclick = () => setVisibility([h.symbol], !isHidden);
  const rmBtn = el("button","btn small danger","Remove"); rmBtn.type="button";
  rmBtn.onclick = () => removeTicker(h.symbol);
  const clBtn = el("button","btn small","Close"); clBtn.type="button";
  clBtn.onclick = () => open(h.symbol);
  acts.append(logBtn, tblBtn, hideBtn, rmBtn, clBtn);
  head.appendChild(acts);
  box.appendChild(head);

  const wrap = el("div","chart-wrap");
  box.appendChild(wrap);
  chart(wrap, h);

  if(ui.table) box.appendChild(readingTable(h));
}

function lastReading(h){
  let best = null;
  for(const src in h.series)
    for(const r of h.series[src])
      if(!best || r.ts > best.ts) best = { ts:r.ts, price:r.price, source:src };
  return best;
}

function niceTicks(min, max, want){
  if(!(max > min)) return [min];
  const step0 = (max-min)/want;
  const mag = Math.pow(10, Math.floor(Math.log10(step0)));
  const n = step0/mag;
  const step = (n >= 5 ? 10 : n >= 2 ? 5 : n >= 1 ? 2 : 1) * mag;
  const out = [];
  for(let v = Math.ceil(min/step)*step; v <= max + step*1e-6; v += step) out.push(v);
  return out;
}

function chart(host, h){
  const names = ORDER.filter((n) => h.series[n] && h.series[n].length)
    .concat(Object.keys(h.series).filter((n) => ORDER.indexOf(n) < 0 && h.series[n].length));
  if(!names.length){ host.appendChild(el("p","none","No readings in this range.")); return; }

  const data = {};
  const MAX_POINTS = 900;
  for(const n of names){
    let pts = h.series[n].map((r) => ({ x:Date.parse(r.ts), y:r.price }))
                         .filter((p) => !isNaN(p.x));
    // Thin evenly, always keeping the last point so the end label is the real
    // latest price rather than whatever survived the sampling.
    if(pts.length > MAX_POINTS){
      const step = Math.ceil(pts.length / MAX_POINTS);
      const thinned = pts.filter((_, i) => i % step === 0);
      if(thinned[thinned.length-1] !== pts[pts.length-1]) thinned.push(pts[pts.length-1]);
      pts = thinned;
    }
    data[n] = pts;
  }

  const W = Math.max(340, host.clientWidth || 640), H = 268;
  const M = { t:16, r:96, b:30, l:58 };
  const iw = W-M.l-M.r, ih = H-M.t-M.b;

  let xs=[], ys=[];
  for(const n of names) for(const p of data[n]){ xs.push(p.x); ys.push(p.y); }
  if(h.low != null) ys.push(h.low);
  if(h.high != null) ys.push(h.high);
  let x0=Math.min.apply(null,xs), x1=Math.max.apply(null,xs);
  let y0=Math.min.apply(null,ys), y1=Math.max.apply(null,ys);
  if(y0===y1){ y0-=Math.abs(y0)*0.05+0.5; y1+=Math.abs(y1)*0.05+0.5; }
  const pad=(y1-y0)*0.08; y0-=pad; y1+=pad;
  const X=(v)=> x1===x0 ? M.l+iw/2 : M.l+((v-x0)/(x1-x0))*iw;
  const Y=(v)=> M.t+ih-((v-y0)/(y1-y0))*ih;

  const s = svg("svg",{ width:"100%", height:H, viewBox:"0 0 "+W+" "+H,
    role:"img", "aria-label":"Price history for "+h.symbol });

  for(const t of niceTicks(y0,y1,5)){
    s.appendChild(svg("line",{ x1:M.l, x2:M.l+iw, y1:Y(t), y2:Y(t),
      stroke:"var(--grid)", "stroke-width":"1" }));
    const lab = svg("text",{ x:M.l-9, y:Y(t)+4, "text-anchor":"end", fill:"var(--muted)",
      "font-size":"11", "font-variant-numeric":"tabular-nums" });
    lab.textContent = money(t);
    s.appendChild(lab);
  }
  s.appendChild(svg("line",{ x1:M.l, x2:M.l+iw, y1:M.t+ih, y2:M.t+ih,
    stroke:"var(--axis)", "stroke-width":"1" }));

  const ticks = x1===x0 ? [x0]
    : [0, 0.25, 0.5, 0.75, 1].map((f) => x0 + (x1-x0)*f);
  ticks.forEach((t,i) => {
    const lab = svg("text",{ x:X(t), y:H-9, fill:"var(--muted)", "font-size":"11",
      "text-anchor": i===0 ? "start" : i===ticks.length-1 ? "end" : "middle" });
    lab.textContent = axisDate(t, x1 - x0);
    s.appendChild(lab);
  });

  // Alert bands: annotations, dashed so they never read as gridlines. Labelled
  // inside the plot on the left - the right-hand strip belongs to the end-labels.
  for(const b of [{v:h.low,t:"alert below"},{v:h.high,t:"alert above"}]){
    if(b.v == null || b.v < y0 || b.v > y1) continue;
    s.appendChild(svg("line",{ x1:M.l, x2:M.l+iw, y1:Y(b.v), y2:Y(b.v),
      stroke:"var(--text-secondary)", "stroke-width":"1", "stroke-dasharray":"4 4", opacity:".7" }));
    const lab = svg("text",{ x:M.l+7, y:Y(b.v)-6, fill:"var(--text-secondary)", "font-size":"11" });
    lab.textContent = b.t + " " + b.v;
    s.appendChild(lab);
  }

  const ends = [];
  for(const n of names){
    const pts = data[n], col = colourOf(n), manual = isDots(n);
    if(manual){
      // Hand-logged readings are sparse and unrelated to each other, so they get
      // diamonds and no connecting line - a line between two points weeks apart
      // would draw a trend that was never measured. Shape, not a fourth hue,
      // carries their identity (no 4th slot clears the CVD floor here).
      for(const p of pts){
        const r=4.5;
        s.appendChild(svg("path",{ fill:col, stroke:"var(--surface-1)", "stroke-width":"2",
          d:"M "+X(p.x)+" "+(Y(p.y)-r)+" L "+(X(p.x)+r)+" "+Y(p.y)+
            " L "+X(p.x)+" "+(Y(p.y)+r)+" L "+(X(p.x)-r)+" "+Y(p.y)+" Z" }));
      }
      continue;
    }
    if(pts.length > 1){
      s.appendChild(svg("polyline",{ fill:"none", stroke:col, "stroke-width":"2",
        "stroke-linejoin":"round", "stroke-linecap":"round",
        points: pts.map((p)=> X(p.x)+","+Y(p.y)).join(" ") }));
    }
    const end = pts[pts.length-1];
    s.appendChild(svg("circle",{ cx:X(end.x), cy:Y(end.y), r:"4", fill:col,
      stroke:"var(--surface-1)", "stroke-width":"2" }));
    ends.push({ x:X(end.x), y:Y(end.y), at:Y(end.y), text:money(end.y) });
  }

  // Direct end-labels are the relief for aqua's sub-3:1 contrast on light, but
  // converging series stack them on top of each other. Push them apart to a
  // legible gap and run a leader line back to the mark, rather than letting
  // them collide or silently dropping the values.
  const GAP = 13, top = M.t + 4, bottom = M.t + ih;
  ends.sort((a,b) => a.at - b.at);
  for(let i=1; i<ends.length; i++)
    if(ends[i].y - ends[i-1].y < GAP) ends[i].y = ends[i-1].y + GAP;
  for(let i=ends.length-1; i>=0; i--){
    if(ends[i].y > bottom) ends[i].y = bottom;
    if(i > 0 && ends[i].y - ends[i-1].y < GAP) ends[i-1].y = ends[i].y - GAP;
  }
  if(ends.length && ends[0].y < top){
    const shift = top - ends[0].y;
    for(const e of ends) e.y += shift;
  }
  for(const e of ends){
    if(Math.abs(e.y - e.at) > 1.5)
      s.appendChild(svg("polyline",{ fill:"none", stroke:"var(--axis)", "stroke-width":"1",
        points:(e.x+5)+","+e.at+" "+(e.x+9)+","+e.at+" "+(e.x+12)+","+e.y+" "+(e.x+16)+","+e.y }));
    const lab = svg("text",{ x:e.x + (Math.abs(e.y-e.at) > 1.5 ? 19 : 9), y:e.y+4,
      fill:"var(--text-primary)", "font-size":"11", "font-weight":"600",
      "font-variant-numeric":"tabular-nums" });
    lab.textContent = e.text;
    s.appendChild(lab);
  }

  const hair = svg("line",{ y1:M.t, y2:M.t+ih, stroke:"var(--axis)", "stroke-width":"1", opacity:"0" });
  s.appendChild(hair);
  host.appendChild(s);

  const tip = el("div","tip");
  host.appendChild(tip);
  // One series needs no legend box — the meta line above already names the source.
  if(names.length > 1) host.appendChild(legend(names));

  const flat = [];
  for(const n of names) for(const p of data[n]) flat.push(p.x);
  const uniq = Array.from(new Set(flat)).sort((a,b)=>a-b);

  function move(ev){
    const box = s.getBoundingClientRect();
    const px = (ev.clientX - box.left) * (W / box.width);
    if(!uniq.length) return;
    let best = uniq[0];
    for(const u of uniq) if(Math.abs(X(u)-px) < Math.abs(X(best)-px)) best = u;
    hair.setAttribute("x1", X(best)); hair.setAttribute("x2", X(best));
    hair.setAttribute("opacity",".8");
    tip.textContent = "";
    tip.appendChild(el("div","when", stamp(new Date(best).toISOString())));
    for(const n of names){
      const hit = data[n].filter((p)=> p.x === best);
      if(!hit.length) continue;
      const row = el("div","tip-row");
      const key = el("span");
      const k = svg("svg",{ width:"14", height:"10" });
      if(!isDots(n)) k.appendChild(svg("line",{ x1:"0", y1:"5", x2:"14", y2:"5",
        stroke:colourOf(n), "stroke-width":"2", "stroke-linecap":"round" }));
      else k.appendChild(svg("path",{ d:"M 7 1 L 11 5 L 7 9 L 3 5 Z", fill:colourOf(n) }));
      key.appendChild(k); key.appendChild(el("span", null, " " + n));
      row.appendChild(el("b", null, money(hit[0].y)));
      row.appendChild(key);
      tip.appendChild(row);
    }
    tip.classList.add("on");
    const bx = box.width * (X(best)/W);
    tip.style.left = Math.min(Math.max(bx+14, 0), box.width-150) + "px";
    tip.style.top = "8px";
  }
  s.addEventListener("pointermove", move);
  s.addEventListener("pointerleave", () => {
    tip.classList.remove("on"); hair.setAttribute("opacity","0");
  });
}

function legend(names){
  const box = el("div","legend");
  for(const n of names){
    const item = el("span");
    const k = svg("svg",{ width:"16", height:"10", "aria-hidden":"true" });
    if(!isDots(n)) k.appendChild(svg("line",{ x1:"0", y1:"5", x2:"16", y2:"5",
      stroke:colourOf(n), "stroke-width":"2", "stroke-linecap":"round" }));
    else k.appendChild(svg("path",{ d:"M 8 1 L 12 5 L 8 9 L 4 5 Z", fill:colourOf(n) }));
    item.appendChild(k);
    item.appendChild(el("span", null,
      n === "manual" ? "manual (hand-logged)" : n === "history" ? "history (imported)" : n));
    box.appendChild(item);
  }
  return box;
}

function readingTable(h){
  const t = el("table");
  const thead = el("thead"), tr = el("tr");
  for(const c of ["Source","Taken","Price","Quote date"]) tr.appendChild(el("th", null, c));
  thead.appendChild(tr); t.appendChild(thead);
  const tb = el("tbody");
  for(const r of h.rows.slice().reverse()){
    const row = el("tr");
    row.appendChild(el("td", null, r.source));
    row.appendChild(el("td", null, stamp(r.ts)));
    const p = el("td","num", money(r.price) + (r.currency ? " " + r.currency : ""));
    row.appendChild(p);
    row.appendChild(el("td", null, r.as_of || "—"));
    tb.appendChild(row);
  }
  t.appendChild(tb);
  return t;
}

// ---- actions ---------------------------------------------------------------
async function refresh(keepFrame){
  if(keepFrame) $("#tiles").classList.add("loading");
  try{
    ui.data = await api("/api/state");
    render();
    if(ui.sel){
      ui.hist = await api("/api/history?symbol=" + encodeURIComponent(ui.sel) + "&days=" + ui.days);
      drawDetail();
    }
  }catch(err){ say(err.message, true); }
  finally{ $("#tiles").classList.remove("loading"); }
}

async function doUpdate(){
  if(ui.busy) return;
  ui.busy = true;
  const b = $("#btn-update");
  b.disabled = true; b.textContent = "Updating…";
  $("#tiles").classList.add("loading");
  try{
    const d = await api("/api/update", {});
    ui.data = d; say(d.message);
    render();
    if(ui.sel){
      ui.hist = await api("/api/history?symbol=" + encodeURIComponent(ui.sel) + "&days=" + ui.days);
      drawDetail();
    }
  }catch(err){ say(err.message, true); }
  finally{
    ui.busy=false; b.disabled=false; b.textContent="Update now";
    $("#tiles").classList.remove("loading");
  }
}

async function logPrice(sym){
  const raw = prompt("Price for " + sym + ":");
  if(raw == null) return;
  try{
    const d = await api("/api/log", { symbol:sym, price:raw.trim() });
    ui.data = d; say(d.message); render();
    ui.hist = await api("/api/history?symbol=" + encodeURIComponent(sym) + "&days=" + ui.days);
    drawDetail();
  }catch(err){ say(err.message, true); }
}

async function removeTicker(sym){
  if(!confirm("Remove " + sym + " and every reading ever taken for it?")) return;
  try{
    const d = await api("/api/remove", { symbol:sym });
    ui.sel=null; ui.hist=null; $("#detail").hidden=true;
    ui.data=d; say(d.message); render();
  }catch(err){ say(err.message, true); }
}

function drawConfig(payload){
  const form = $("#cfgform");
  form.textContent = "";
  $("#cfg-note").textContent = payload.sources.length
    ? ("Active: " + payload.sources.join(", ")
       + ". Every active source is queried each pass and the prices compared.")
    : "Nothing active yet. A dataset URL needs no key; RapidAPI and web-search need one.";
  for(const item of payload.config){
    const row = el("div","cfg-row");
    const id = "cfg-" + item.key;
    const lab = el("label", null, item.key.replace(/_/g," "));
    lab.htmlFor = id;
    row.appendChild(lab);
    const input = el("input");
    input.id = id; input.name = item.key;
    input.type = item.secret ? "password" : "text";
    input.value = item.secret ? "" : item.value;
    input.placeholder = item.secret
      ? (item.set ? item.display + " — type to replace" : "not set")
      : "not set";
    input.disabled = item.from_env;
    row.appendChild(input);
    if(item.from_env) row.appendChild(el("span","tag","from $" + item.env));
    form.appendChild(row);
  }
}

async function loadConfig(){
  try{ drawConfig(await api("/api/config")); }
  catch(err){ say(err.message, true); }
}

// ---- ticker autocomplete ---------------------------------------------------
// Matches on symbol or company name against the NSE listed-companies list.
const ac = { items: [], active: -1, timer: null };

function acClose(){
  const list = $("#f-sym-list");
  list.hidden = true; list.textContent = "";
  ac.items = []; ac.active = -1;
  const box = $("#f-sym");
  box.setAttribute("aria-expanded", "false");
  box.removeAttribute("aria-activedescendant");
}

function acRender(matches){
  const list = $("#f-sym-list");
  list.textContent = "";
  ac.items = matches || []; ac.active = -1;
  if(!ac.items.length){ acClose(); return; }
  ac.items.forEach((m, i) => {
    const row = el("li", "ac-item");
    row.id = "ac-opt-" + i;
    row.setAttribute("role", "option");
    row.setAttribute("aria-selected", "false");
    row.appendChild(el("span", "ac-sym", m.symbol));
    row.appendChild(el("span", "ac-name", m.name || (m.own ? "already on your watchlist" : "")));
    // mousedown, not click: the input's blur would tear the list down first
    row.onmousedown = (ev) => { ev.preventDefault(); acPick(i); };
    list.appendChild(row);
  });
  list.hidden = false;
  $("#f-sym").setAttribute("aria-expanded", "true");
}

function acMove(step){
  if(!ac.items.length) return;
  const n = ac.items.length;
  ac.active = (ac.active + step + n) % n;
  Array.from($("#f-sym-list").children).forEach((row, i) => {
    const on = i === ac.active;
    row.classList.toggle("on", on);
    row.setAttribute("aria-selected", on ? "true" : "false");
    if(on) row.scrollIntoView({block: "nearest"});
  });
  $("#f-sym").setAttribute("aria-activedescendant", "ac-opt-" + ac.active);
}

function acPick(i){
  const m = ac.items[i];
  if(!m) return;
  $("#f-sym").value = m.symbol;
  // Never overwrite a name the user typed themselves.
  const nameBox = $("#f-name");
  if(!nameBox.value || nameBox.dataset.auto === "1"){
    nameBox.value = m.name || "";
    nameBox.dataset.auto = "1";
  }
  if(!m.own) $("#f-mkt").value = "NSE Kenya";
  acClose();
  $("#f-low").focus();
}

async function acQuery(){
  try{
    const d = await api("/api/symbols?q=" + encodeURIComponent($("#f-sym").value));
    $("#f-sym-hint").textContent = d.count
      ? (d.count + " listed companies · " + d.origin)
      : ("Company list " + d.origin);
    acRender(d.matches);
  }catch(err){ acClose(); }
}

$("#f-sym").addEventListener("input", () => {
  clearTimeout(ac.timer);
  ac.timer = setTimeout(acQuery, 120);
});
$("#f-sym").addEventListener("focus", acQuery);
$("#f-sym").addEventListener("blur", () => setTimeout(acClose, 120));
$("#f-sym").addEventListener("keydown", (ev) => {
  if(ev.key === "ArrowDown"){ ev.preventDefault(); acMove(1); }
  else if(ev.key === "ArrowUp"){ ev.preventDefault(); acMove(-1); }
  else if(ev.key === "Enter" && ac.active >= 0){ ev.preventDefault(); acPick(ac.active); }
  else if(ev.key === "Escape"){ acClose(); }
});
// Typing a name by hand takes it out of auto-fill.
$("#f-name").addEventListener("input", (ev) => { ev.target.dataset.auto = "0"; });

// ---- wiring ----------------------------------------------------------------
function showTab(view){
  document.querySelectorAll(".tab").forEach((o) => o.classList.toggle("on", o.dataset.view === view));
  const w = view === "watch";
  $("#view-watch").hidden = !w;
  $("#view-sources").hidden = w;
  if(!w) loadConfig();
}
document.querySelectorAll(".tab").forEach((t) => { t.onclick = () => showTab(t.dataset.view); });
$("#range").onclick = (ev) => {
  const b = ev.target.closest("button");
  if(!b) return;
  ui.days = parseInt(b.dataset.days, 10);
  $("#range").querySelectorAll("button").forEach((o) => o.classList.toggle("on", o===b));
  if(ui.sel) refresh(true);
};
$("#auto").onchange = (ev) => {
  if(ui.timer) clearInterval(ui.timer);
  const secs = parseInt(ev.target.value, 10);
  ui.timer = secs ? setInterval(() => refresh(true), secs*1000) : null;
};
$("#btn-update").onclick = doUpdate;
async function setVisibility(symbols, hidden){
  try{
    const body = symbols === null ? {hidden} : {symbols, hidden};
    const res = await api("/api/visibility", body);
    ui.data = res; say(res.message);
    if(symbols !== null && hidden && ui.sel && symbols.includes(ui.sel)){
      ui.sel = null; ui.hist = null; $("#detail").hidden = true;
    }
    render();
    if(ui.sel) drawDetail();
  }catch(err){ say(err.message, true); }
}
$("#btn-hide-all").onclick = () => {
  const visible = (ui.data ? ui.data.stocks : []).filter((s) => !s.hidden);
  if(!visible.length){ say("Nothing on display to hide."); return; }
  ui.showHidden = false;
  setVisibility(visible.map((s) => s.symbol), true);
};
$("#btn-show-all").onclick = () => {
  // First press just reveals them; pressing again puts them back out of sight.
  if(!ui.showHidden){ ui.showHidden = true; render(); return; }
  ui.showHidden = false; render();
};
$("#btn-add").onclick = () => {
  const f = $("#addform");
  f.hidden = !f.hidden;
  if(!f.hidden) $("#f-sym").focus();
};
$("#addform").onsubmit = async (ev) => {
  ev.preventDefault();
  const body = { symbol:$("#f-sym").value, name:$("#f-name").value, market:$("#f-mkt").value,
                 low:$("#f-low").value, high:$("#f-high").value };
  try{
    const d = await api("/api/add", body);
    ui.data = d; say(d.message); render();
    $("#addform").reset(); $("#f-mkt").value = "NSE Kenya"; $("#addform").hidden = true;
    $("#f-name").dataset.auto = "0"; acClose();
  }catch(err){ say(err.message, true); }
};
$("#cfgform").onsubmit = async (ev) => {
  ev.preventDefault();
  const body = {};
  for(const i of $("#cfgform").querySelectorAll("input")){
    if(i.disabled) continue;
    if(i.type === "password" && i.value === "") continue;  // blank keeps the stored key
    body[i.name] = i.value;
  }
  try{
    const d = await api("/api/config", body);
    say(d.message); drawConfig(d);
    ui.data = await api("/api/state"); render();
  }catch(err){ say(err.message, true); }
};
const theme = $("#theme");
// ?theme=dark pins the theme for a kiosk screen or a screenshot; otherwise the
// last choice sticks, and "system" follows the OS.
theme.value = new URLSearchParams(location.search).get("theme")
  || localStorage.getItem("nsewatch-theme") || "system";
function applyTheme(){
  const v = theme.value;
  if(v === "system") document.documentElement.removeAttribute("data-theme");
  else document.documentElement.setAttribute("data-theme", v);
  localStorage.setItem("nsewatch-theme", v);
  if(ui.hist && ui.sel) drawDetail();
}
theme.onchange = applyTheme;
applyTheme();
let rt = null;
window.addEventListener("resize", () => {
  clearTimeout(rt);
  rt = setTimeout(() => { if(ui.hist && ui.sel) drawDetail(); }, 150);
});
// A ticker in the fragment opens straight to its chart, so a view is linkable;
// #sources goes to the settings tab.
(async () => {
  await refresh(false);
  const want = decodeURIComponent((location.hash || "").slice(1)).toUpperCase();
  if(want === "SOURCES") showTab("sources");
  else if(want && ui.data && ui.data.stocks.some((s) => s.symbol === want)) open(want);
})();
</script>
</body>
</html>
"""


# --------------------------------------------------------------------------- web api

SYMBOL_OK = set("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-_")


def clean_symbol(raw) -> str:
    sym = str(raw or "").strip().upper()
    if not sym or len(sym) > 20 or not set(sym) <= SYMBOL_OK:
        raise ValueError("symbol must be 1-20 characters of A-Z, 0-9, dot, dash or underscore")
    return sym


def opt_price(raw, label: str):
    """None stays None - an unset alert band is not the same as a band at zero."""
    if raw is None or raw == "":
        return None
    try:
        value = float(raw)
    except (TypeError, ValueError):
        raise ValueError(f"{label} must be a number")
    if value <= 0:
        raise ValueError(f"{label} must be greater than zero")
    return value


def backup_readings(conn: sqlite3.Connection) -> str:
    """Write every reading to a timestamped CSV beside the database.

    Clearing the watchlist throws away history that can take a long time to
    reassemble - years of imported prices, or months of polling. Taking a copy
    first turns an irreversible mistake into an import away from recovery.
    """
    stamp = now_iso()[:19].replace(":", "").replace("-", "")
    path = DB_PATH.parent / f"readings-{stamp}.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = conn.execute("SELECT symbol, ts, price, source, as_of, currency "
                        "FROM readings ORDER BY symbol, ts").fetchall()
    with open(path, "w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["symbol", "ts", "price", "source", "as_of", "currency"])
        writer.writerows(tuple(r) for r in rows)
    return str(path)


def api_state(conn: sqlite3.Connection, cfg: dict) -> dict:
    rows = []
    for stock in conn.execute("SELECT * FROM stocks ORDER BY symbol").fetchall():
        readings = latest_readings(conn, stock["symbol"])
        if readings:
            rows.append(describe(stock, readings, conn))
            rows[-1]["hidden"] = bool(stock["hidden"])
        else:
            rows.append({"symbol": stock["symbol"], "name": stock["name"] or "",
                         "market": stock["market"] or "", "low": stock["low"], "high": stock["high"],
                         "price": None, "currency": "", "source": "", "as_of": "", "ts": "",
                         "state": "plain", "band": "", "flags": [], "history": [],
                         "spread": 0.0, "age_days": None, "sources": {},
                         "hidden": bool(stock["hidden"])})
    return {"stocks": rows, "sources": active_sources(cfg),
            "market_open": nse_open(), "now": now_iso(),
            "spread_warn_pct": SPREAD_WARN_PCT, "stale_warn_days": STALE_WARN_DAYS}


def poll_view(server) -> dict:
    """What the background updater is doing, so the window can say so."""
    poll = dict(getattr(server, "poll", {}) or {})
    poll["running"] = bool(poll.get("interval"))
    return poll


def api_history(conn: sqlite3.Connection, symbol: str, days: int = 0) -> dict | None:
    stock = conn.execute("SELECT * FROM stocks WHERE symbol=?", (symbol,)).fetchone()
    if stock is None:
        return None
    rows = conn.execute(
        "SELECT source, ts, price, as_of, currency FROM readings WHERE symbol=? ORDER BY ts",
        (symbol,)).fetchall()
    if days > 0:
        cutoff = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat(timespec="seconds")
        rows = [r for r in rows if r["ts"] >= cutoff]
    series: dict[str, list] = {}
    for r in rows:
        series.setdefault(r["source"], []).append(
            {"ts": r["ts"], "price": r["price"], "as_of": r["as_of"] or ""})
    currency = next((r["currency"] for r in reversed(rows) if r["currency"]), "")
    return {"symbol": symbol, "name": stock["name"] or "", "market": stock["market"] or "",
            "low": stock["low"], "high": stock["high"], "currency": currency,
            "series": series, "count": len(rows),
            "rows": [{"source": r["source"], "ts": r["ts"], "price": r["price"],
                      "as_of": r["as_of"] or "", "currency": r["currency"] or ""} for r in rows]}


def config_view(cfg: dict) -> list:
    """Config for the browser. Secrets are masked going out and never echoed back."""
    out = []
    for key in DEFAULT_CONFIG:
        value, secret = cfg[key], is_secret(key)
        out.append({
            "key": key,
            "value": "" if secret else value,
            "display": (value[:6] + "… (" + str(len(value)) + " chars)") if (secret and value) else value,
            "secret": secret,
            "set": bool(value),
            "from_env": bool(os.environ.get(ENV_MAP[key])),
            "env": ENV_MAP[key],
        })
    return out


# --------------------------------------------------------------------------- web server

class NSEWatchServer(http.server.ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, addr, handler, guard_host: bool, verbose: bool):
        if ":" in addr[0]:
            self.address_family = socket.AF_INET6
        self.guard_host = guard_host
        self.verbose = verbose
        self.write_lock = threading.Lock()
        self.update_lock = threading.Lock()
        # Set when the app is closing, so background threads stop promptly
        # instead of holding the process open for a whole poll interval.
        self.stopping = threading.Event()
        self.poll = {"interval": 0, "market_hours": False, "last": "", "note": ""}
        super().__init__(addr, handler)


class NSEWatchHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "nsewatch"

    def log_message(self, fmt, *args):
        if self.server.verbose:
            super().log_message(fmt, *args)

    # -- plumbing ----------------------------------------------------------
    def _send(self, code: int, body: bytes, ctype: str = "application/json; charset=utf-8",
              extra: dict | None = None) -> None:
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        for name, value in (extra or {}).items():
            self.send_header(name, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _json(self, obj, code: int = 200) -> None:
        self._send(code, json.dumps(obj).encode("utf-8"))

    def _fail(self, code: int, msg: str) -> None:
        self._json({"error": msg}, code)

    def _unauthorised(self) -> None:
        configured = bool((load_config().get("access_token") or "").strip())
        if self.path.partition("?")[0] == "/":
            page = UNLOCK_PAGE if configured else CLOSED_PAGE
            return self._send(401, page.encode("utf-8"), "text/html; charset=utf-8")
        self._json({"error": "passcode required" if configured
                    else "this instance has no passcode set, so it refuses "
                         "connections from other devices"}, 401)

    def _payload(self) -> dict:
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            return {}
        if length <= 0 or length > 1_000_000:
            return {}
        try:
            body = json.loads(self.rfile.read(length).decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            return {}
        return body if isinstance(body, dict) else {}

    def _from_loopback(self) -> bool:
        return (self.client_address or ("",))[0] in ("127.0.0.1", "::1", "localhost")

    def _authorised(self) -> bool:
        """A passcode is required from anywhere except this machine.

        Loopback is already as trusted as the process itself - anyone with a
        local shell can read the database directly. Everything arriving over the
        network is a different matter: without this, any device on the Wi-Fi
        could rewrite the watchlist and store API keys.
        """
        if self._from_loopback():
            return True
        token = (load_config().get("access_token") or "").strip()
        if not token:
            return False                      # never expose an open instance
        offered = (self.headers.get("X-Access-Token") or "").strip()
        if not offered:
            # Navigations - opening the page, following a link, refreshing -
            # cannot set a header. Only fetch() can. So the passcode has to
            # travel as a cookie for the page itself to load at all.
            offered = self._cookie("nsewatch")
        if not offered:
            # First launch from a link or a home-screen icon.
            offered = urllib.parse.parse_qs(
                self.path.partition("?")[2]).get("key", [""])[0].strip()
        return secrets.compare_digest(offered, token)

    def _cookie(self, name: str) -> str:
        raw = self.headers.get("Cookie") or ""
        for part in raw.split(";"):
            key, _, value = part.strip().partition("=")
            if key == name:
                return urllib.parse.unquote(value).strip()
        return ""

    def _allowed(self) -> bool:
        """Block DNS-rebinding when we are on loopback: only localhost Hosts.

        A page on evil.example can point a hostname at 127.0.0.1 and script this
        API from the browser. Checking Host is the cheap standard defence.
        """
        if not self.server.guard_host:
            return True
        host = (self.headers.get("Host") or "").strip()
        if host.startswith("["):                      # [::1]:8765
            host = host[1:host.find("]")] if "]" in host else host[1:]
        elif host.count(":") == 1:
            host = host.split(":")[0]
        return host in ("localhost", "127.0.0.1", "::1", "")

    # -- routes ------------------------------------------------------------
    def do_GET(self) -> None:
        if not self._allowed():
            return self._fail(403, "Host header not allowed")
        if not self._authorised():
            return self._unauthorised()
        path, _, raw_query = self.path.partition("?")
        query = urllib.parse.parse_qs(raw_query)

        if path == "/":
            return self._send(200, PAGE.encode("utf-8"), "text/html; charset=utf-8")
        if path == "/favicon.ico":
            return self._send(200, png_icon(64), "image/png")
        if path == "/manifest.webmanifest":
            return self._send(200, MANIFEST.encode("utf-8"),
                              "application/manifest+json; charset=utf-8")
        if path.startswith("/icon-") and path.endswith(".png"):
            try:
                size = int(path[6:-4])
            except ValueError:
                return self._fail(404, "no such icon")
            if size not in (64, 180, 192, 512):
                return self._fail(404, "no such icon")
            return self._send(200, png_icon(size), "image/png")

        if path == "/api/state":
            conn = db()
            try:
                state = api_state(conn, load_config())
                state["poll"] = poll_view(self.server)
                return self._json(state)
            finally:
                conn.close()

        if path == "/api/config":
            return self._json({"config": config_view(load_config()),
                               "sources": active_sources(load_config())})

        if path == "/api/history":
            try:
                symbol = clean_symbol((query.get("symbol") or [""])[0])
                days = int((query.get("days") or ["0"])[0])
            except ValueError as exc:
                return self._fail(400, str(exc))
            conn = db()
            try:
                hist = api_history(conn, symbol, max(0, days))
            finally:
                conn.close()
            return self._json(hist) if hist else self._fail(404, f"{symbol} is not on the watchlist")

        if path == "/api/symbols":
            conn = db()
            try:
                rows, origin = known_symbols(conn)
            finally:
                conn.close()
            query_text = (query.get("q") or [""])[0]
            return self._json({"matches": suggest_symbols(query_text, rows),
                               "origin": origin, "count": len(rows)})

        if path == "/api/export.csv":
            conn = db()
            try:
                rows = conn.execute("SELECT symbol, ts, price, source, as_of, currency "
                                    "FROM readings ORDER BY ts").fetchall()
            finally:
                conn.close()
            buf = io.StringIO()
            writer = csv.writer(buf)
            writer.writerow(["symbol", "ts", "price", "source", "as_of", "currency"])
            writer.writerows(tuple(r) for r in rows)
            return self._send(200, buf.getvalue().encode("utf-8"), "text/csv; charset=utf-8",
                              {"Content-Disposition": 'attachment; filename="prices.csv"'})

        return self._fail(404, "no such endpoint")

    do_HEAD = do_GET

    def do_POST(self) -> None:
        if not self._allowed():
            return self._fail(403, "Host header not allowed")
        if not self._authorised():
            return self._unauthorised()
        # Browsers can cross-origin POST a simple form but not application/json,
        # so requiring it is a working CSRF guard for a local-only API.
        if "application/json" not in (self.headers.get("Content-Type") or ""):
            return self._fail(415, "Content-Type must be application/json")

        path = self.path.partition("?")[0]
        body = self._payload()
        handlers = {
            "/api/add": self._do_add,
            "/api/remove": self._do_remove,
            "/api/log": self._do_log,
            "/api/update": self._do_update,
            "/api/config": self._do_config,
            "/api/visibility": self._do_visibility,
        }
        if path not in handlers:
            return self._fail(404, "no such endpoint")
        try:
            handlers[path](body)
        except ValueError as exc:
            self._fail(400, str(exc))
        except sqlite3.Error as exc:
            self._fail(500, f"database error: {exc}")

    def _state_reply(self, **extra) -> None:
        conn = db()
        try:
            payload = api_state(conn, load_config())
        finally:
            conn.close()
        payload["poll"] = poll_view(self.server)
        payload.update(extra)
        self._json(payload)

    def _do_add(self, body: dict) -> None:
        symbol = clean_symbol(body.get("symbol"))
        low = opt_price(body.get("low"), "low")
        high = opt_price(body.get("high"), "high")
        if low is not None and high is not None and low >= high:
            raise ValueError("low must be below high")
        name = str(body.get("name") or "").strip()[:80]
        market = str(body.get("market") or "NSE Kenya").strip()[:60] or "NSE Kenya"
        conn = db()
        try:
            with self.server.write_lock:
                conn.execute("INSERT OR REPLACE INTO stocks (symbol, name, market, low, high, added) "
                             "VALUES (?,?,?,?,?,?)", (symbol, name, market, low, high, now_iso()))
                conn.commit()
        finally:
            conn.close()
        self._state_reply(message=f"{symbol} saved.")

    def _do_remove(self, body: dict) -> None:
        symbol = clean_symbol(body.get("symbol"))
        conn = db()
        try:
            with self.server.write_lock:
                conn.execute("DELETE FROM readings WHERE symbol=?", (symbol,))
                changed = conn.execute("DELETE FROM stocks WHERE symbol=?", (symbol,)).rowcount
                conn.commit()
        finally:
            conn.close()
        self._state_reply(message=f"{symbol} removed." if changed else f"{symbol} was not on the list.")

    def _do_log(self, body: dict) -> None:
        symbol = clean_symbol(body.get("symbol"))
        price = opt_price(body.get("price"), "price")
        if price is None:
            raise ValueError("price is required")
        conn = db()
        try:
            if not conn.execute("SELECT 1 FROM stocks WHERE symbol=?", (symbol,)).fetchone():
                raise ValueError(f"{symbol} is not on the watchlist")
            with self.server.write_lock:
                conn.execute("INSERT INTO readings (symbol, ts, price, source, as_of) VALUES (?,?,?,?,?)",
                             (symbol, now_iso(), price, "manual", now_iso()[:10]))
                conn.commit()
        finally:
            conn.close()
        self._state_reply(message=f"{symbol} logged at {price:g}.")

    def _do_update(self, body: dict) -> None:
        cfg = load_config()
        if not active_sources(cfg):
            return self._fail(409, "No sources configured. Add one on the Sources screen.")
        if not self.server.update_lock.acquire(blocking=False):
            return self._fail(409, "An update is already running.")
        try:
            conn = db()
            try:
                found, failed = do_update(cfg, conn, quiet=True)
            finally:
                conn.close()
        finally:
            self.server.update_lock.release()
        self._state_reply(message=f"{found} updated, {failed} missing.")

    def _do_visibility(self, body: dict) -> None:
        """Show or hide tickers on the watchlist. Nothing stops being tracked.

        Hidden tickers are still updated on every pass and keep their history -
        this only decides what the landing page is cluttered with.
        """
        hidden = 1 if body.get("hidden") else 0
        symbols = body.get("symbols")
        conn = db()
        try:
            with self.server.write_lock:
                if symbols is None:
                    changed = conn.execute(
                        "UPDATE stocks SET hidden=? WHERE hidden IS NOT ?",
                        (hidden, hidden)).rowcount
                else:
                    wanted = [clean_symbol(s) for s in symbols]
                    changed = 0
                    for sym in wanted:
                        changed += conn.execute(
                            "UPDATE stocks SET hidden=? WHERE symbol=?", (hidden, sym)).rowcount
                conn.commit()
        finally:
            conn.close()
        verb = "Hid" if hidden else "Restored"
        self._state_reply(message=f"{verb} {changed} ticker(s). "
                                  f"They are still updated in the background.")

    def _do_config(self, body: dict) -> None:
        stored = dict(DEFAULT_CONFIG)
        if CONFIG_PATH.exists():
            try:
                stored.update(json.loads(CONFIG_PATH.read_text()))
            except json.JSONDecodeError as exc:
                raise ValueError(f"{CONFIG_PATH} is not valid JSON ({exc})")
        changed = []
        for key in DEFAULT_CONFIG:
            if key not in body:
                continue
            value = str(body[key] if body[key] is not None else "").strip()
            if stored.get(key, "") != value:
                stored[key] = value
                changed.append(key)
        guard = ""
        if changed:
            with self.server.write_lock:
                guard = write_config(stored)
        live = load_config()
        shadowed = [k for k in changed if os.environ.get(ENV_MAP[k])]
        message = (f"Saved {len(changed)} setting(s) to {CONFIG_PATH} ({guard})."
                   if changed else "No changes.")
        if shadowed:
            message += (" Note: " + ", ".join(ENV_MAP[k] for k in shadowed)
                        + " is set in the environment and still wins over the file.")
        self._json({"config": config_view(live), "sources": active_sources(live), "message": message})


# --------------------------------------------------------------------------- desktop app

WINDOW_PROFILE = Path(os.environ.get("NSEWATCH_WINDOW", DB_PATH.parent / "window"))

BROWSER_CANDIDATES = (
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
    r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
    r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    "/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge",
    "/usr/bin/google-chrome",
    "/usr/bin/chromium",
    "/usr/bin/chromium-browser",
    "/usr/bin/microsoft-edge",
)


def windowed() -> bool:
    """True when there is no console to print to.

    Either a double-clicked shortcut running pythonw, or a bundled executable
    built without a console. In both cases a fatal message printed to stdout
    goes nowhere at all.
    """
    if os.name != "nt":
        return False
    if getattr(sys, "frozen", False):
        return sys.stdout is None or not sys.stdout.isatty()
    return Path(sys.executable).name.lower() == "pythonw.exe"


def app_die(msg: str) -> None:
    """Fail loudly even with no console.

    Double-clicked from a shortcut there is nowhere for a message to go, so a
    missing browser would look like nothing happening at all. Put it in a dialog.
    """
    if windowed():
        try:
            import ctypes
            ctypes.windll.user32.MessageBoxW(None, msg, f"{APP} could not start", 0x10)
        except Exception:
            pass
    die(msg)


RUNTIME_PATH = Path(os.environ.get("NSEWATCH_RUNTIME", DB_PATH.parent / "runtime.json"))


def write_runtime(port: int) -> None:
    RUNTIME_PATH.parent.mkdir(parents=True, exist_ok=True)
    RUNTIME_PATH.write_text(json.dumps(
        {"pid": os.getpid(), "port": port, "started": now_iso()}, indent=2), encoding="utf-8")


def read_runtime() -> dict | None:
    try:
        return json.loads(RUNTIME_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def clear_runtime() -> None:
    try:
        RUNTIME_PATH.unlink()
    except OSError:
        pass


def service_url(timeout: float = 2.0) -> str | None:
    """The address of a background service that is actually answering.

    The recorded pid is not enough on its own - it can be reused after a crash -
    so the check is whether something at that port still speaks nsewatch.
    """
    state = read_runtime()
    if not state or not state.get("port"):
        return None
    url = f"http://127.0.0.1:{state['port']}"
    try:
        req = urllib.request.Request(f"{url}/api/state", headers={"Host": "127.0.0.1"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            if resp.status == 200 and b'"stocks"' in resp.read(4096):
                return url
    except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, OSError):
        pass
    return None


def start_service(interval: int, market_hours: bool) -> str | None:
    """Launch the background service detached and wait for it to answer."""
    if getattr(sys, "frozen", False):
        # Bundled: the executable is the program, there is no script to point at.
        command = [sys.executable, "service", "--interval", str(interval)]
    else:
        runner = Path(sys.executable)
        windowless = runner.with_name("pythonw.exe")
        if windowless.exists():
            runner = windowless
        command = [str(runner), str(Path(__file__).resolve()), "service",
                   "--interval", str(interval)]
    if market_hours:
        command.append("--market-hours")

    flags = 0
    if os.name == "nt":
        # Detached, so it survives this process and shows no console of its own.
        flags = getattr(subprocess, "DETACHED_PROCESS", 0) | \
                getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
    try:
        subprocess.Popen(command, creationflags=flags, close_fds=True,
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                         start_new_session=(os.name != "nt"))
    except (OSError, ValueError) as exc:
        return None if exc else None

    for _ in range(40):                      # up to ~20s for it to bind and answer
        time.sleep(0.5)
        url = service_url(timeout=1.0)
        if url:
            return url
    return None


def lan_addresses() -> list[str]:
    """This machine's addresses on the local network, for the phone to use."""
    found = []
    try:
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            address = info[4][0]
            if not address.startswith("127.") and address not in found:
                found.append(address)
    except OSError:
        pass
    return found


def free_port() -> int:
    """Ask the OS for an unused port rather than guessing one that may be taken."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def find_browser() -> str | None:
    """A Chromium-family browser, which is what supports --app windows."""
    for path in BROWSER_CANDIDATES:
        if Path(path).exists():
            return path
    for name in ("chrome", "chromium", "msedge", "google-chrome"):
        found = shutil.which(name)
        if found:
            return found
    return None


def start_symbol_warmer() -> None:
    """Load the listed-company list before the first keystroke needs it.

    In a thread so a slow or unreachable nse.co.ke delays autocomplete only,
    never the window itself.
    """
    def warm():
        try:
            rows, origin = ensure_symbols()
            print(f"{DIM}symbols   {len(rows)} listed companies ({origin}){RESET}")
        except RuntimeError as exc:
            print(f"{YELLOW}symbols   autocomplete limited to your own watchlist: {exc}{RESET}",
                  file=sys.stderr)

    threading.Thread(target=warm, daemon=True).start()


def start_poller(server: "NSEWatchServer", interval: int, market_hours: bool) -> None:
    """Take a reading every `interval` seconds for as long as the window is open.

    Waits on the stopping event rather than sleeping, so closing the window does
    not leave the process hanging around for the rest of the interval.
    """
    server.poll.update({"interval": interval, "market_hours": market_hours})
    if interval <= 0:
        return

    def loop():
        while not server.stopping.wait(interval):
            if market_hours and not nse_open():
                server.poll["note"] = "market closed"
                continue
            cfg = load_config()
            if not active_sources(cfg):
                server.poll["note"] = "no sources configured"
                continue
            if not server.update_lock.acquire(blocking=False):
                continue                      # a manual Update now is already running
            try:
                conn = db()
                try:
                    found, failed = do_update(cfg, conn, quiet=True)
                finally:
                    conn.close()
                server.poll["last"] = now_iso()
                server.poll["note"] = f"{found} updated, {failed} missing"
            except (sqlite3.Error, OSError, RuntimeError) as exc:
                # A source being down must not kill the loop.
                server.poll["note"] = f"failed: {exc}"
            finally:
                server.update_lock.release()

    threading.Thread(target=loop, daemon=True).start()


# --------------------------------------------------------------------------- commands

def die(msg: str) -> None:
    print(f"{RED}{msg}{RESET}", file=sys.stderr)
    raise SystemExit(1)


def cmd_add(args, cfg, conn):
    sym = args.symbol.upper()
    conn.execute(
        "INSERT OR REPLACE INTO stocks (symbol, name, market, low, high, added) VALUES (?,?,?,?,?,?)",
        (sym, args.name or "", args.market, args.low, args.high, now_iso()),
    )
    conn.commit()
    print(f"{sym} added. Run 'update' to take a reading.")


def cmd_remove(args, cfg, conn):
    sym = args.symbol.upper()
    conn.execute("DELETE FROM readings WHERE symbol=?", (sym,))
    changed = conn.execute("DELETE FROM stocks WHERE symbol=?", (sym,)).rowcount
    conn.commit()
    print(f"{sym} removed." if changed else f"{sym} was not on the list.")


def cmd_list(args, cfg, conn):
    stocks = conn.execute("SELECT * FROM stocks ORDER BY symbol").fetchall()
    if not stocks:
        print("Watchlist is empty.")
        return
    for stock in stocks:
        readings = latest_readings(conn, stock["symbol"])
        if not readings:
            print(f"{DIM}·{RESET} {BOLD}{stock['symbol']:<6}{RESET} {DIM}no readings yet{RESET}")
            continue
        print(format_line(stock, readings, conn))


def cmd_log(args, cfg, conn):
    sym = args.symbol.upper()
    if not conn.execute("SELECT 1 FROM stocks WHERE symbol=?", (sym,)).fetchone():
        die(f"{sym} is not on the watchlist.")
    conn.execute("INSERT INTO readings (symbol, ts, price, source, as_of) VALUES (?,?,?,?,?)",
                 (sym, now_iso(), args.price, "manual", now_iso()[:10]))
    conn.commit()
    print(f"{sym} logged at {args.price:g}.")


def cmd_update(args, cfg, conn):
    found, failed = do_update(cfg, conn)
    print(f"{DIM}{found} updated, {failed} missing{RESET}")


def cmd_watch(args, cfg, conn):
    interval = args.interval
    if interval < 60 and "search" in active_sources(cfg) and len(active_sources(cfg)) == 1:
        print(f"{YELLOW}Search is the only source and the interval is under a minute. "
              f"That is a lot of lookups for a price that moves once a day.{RESET}")
    print(f"Watching every {interval}s"
          + (" during NSE hours only" if args.market_hours else "")
          + ". Ctrl-C to stop.\n")
    failures = 0
    try:
        while True:
            if args.market_hours and not nse_open():
                print(f"{DIM}{datetime.now().strftime('%H:%M:%S')} market closed, skipping{RESET}")
            else:
                print(f"{DIM}--- {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}{RESET}")
                found, failed = do_update(cfg, conn)
                failures = failures + 1 if (found == 0 and failed > 0) else 0
                if failures >= 3:
                    die("Three consecutive rounds returned nothing. Stopping; check your sources.")
            time.sleep(interval)
    except KeyboardInterrupt:
        print("\nStopped.")


def cmd_config(args, cfg, conn):
    stored = dict(DEFAULT_CONFIG)
    if CONFIG_PATH.exists():
        stored.update(json.loads(CONFIG_PATH.read_text()))
    changed = False
    for key in DEFAULT_CONFIG:
        value = getattr(args, key, None)
        if value is not None:
            stored[key] = value
            changed = True
    if changed:
        guard = write_config(stored)
        print(f"Saved to {CONFIG_PATH} ({guard}).")
    live = load_config()
    print(f"\nActive sources: {', '.join(active_sources(live)) or 'none'}")
    for key in DEFAULT_CONFIG:
        value = live[key]
        if is_secret(key) and value:
            value = value[:6] + "…" + f" ({len(value)} chars)"
        origin = f" {DIM}[from ${ENV_MAP[key]}]{RESET}" if os.environ.get(ENV_MAP[key]) else ""
        print(f"  {key:<22} {value or DIM + 'unset' + RESET}{origin}")


def cmd_symbols(args, cfg, conn):
    try:
        rows, origin = ensure_symbols(force=args.refresh)
    except RuntimeError as exc:
        die(str(exc))
    print(f"{len(rows)} listed companies {DIM}({origin}){RESET}")
    for row in rows:
        print(f"  {BOLD}{row['symbol']:<10}{RESET} {row['name']}")


def cmd_service(args, cfg, conn):
    """The long-lived half: serve and poll with no window attached."""
    if service_url():
        die("a background service is already running - 'nsewatch.py stop' first")
    port = args.port or free_port()
    host = getattr(args, "host", "127.0.0.1")
    loopback = host in ("127.0.0.1", "localhost", "::1")
    if not loopback and not (load_config().get("access_token") or "").strip():
        die("refusing to listen on " + host + " with no passcode set." + "\n" +
            "  Set one first:  nsewatch.py config --access-token YOUR-PASSCODE")
    try:
        server = NSEWatchServer((host, port), NSEWatchHandler,
                                guard_host=loopback, verbose=args.verbose)
    except OSError as exc:
        die(f"cannot listen on {host}:{port} ({exc})")

    write_runtime(port)
    start_symbol_warmer()
    start_poller(server, args.interval, args.market_hours)
    print(f"{BOLD}nsewatch{RESET} service on http://{host}:{port}")
    if not loopback:
        for address in lan_addresses():
            print(f"{DIM}phone     http://{address}:{port}/{RESET}")
    print(f"{DIM}database  {DB_PATH}{RESET}")
    if args.interval:
        window = " during market hours" if args.market_hours else ""
        print(f"{DIM}updates   every {args.interval}s{window}{RESET}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.stopping.set()
        server.server_close()
        clear_runtime()
        print("Service stopped.")


def cmd_stop(args, cfg, conn):
    state = read_runtime()
    running = service_url()
    if not running:
        clear_runtime()
        print("No background service is running.")
        return
    pid = (state or {}).get("pid")
    if not pid:
        die("a service is answering but its pid was not recorded; stop it manually")
    try:
        os.kill(int(pid), signal.SIGTERM)
    except (OSError, ValueError) as exc:
        die(f"could not stop pid {pid} ({exc})")
    for _ in range(20):
        time.sleep(0.25)
        if not service_url(timeout=0.5):
            break
    clear_runtime()
    print(f"Stopped the background service (pid {pid}).")


def cmd_status(args, cfg, conn):
    url = service_url()
    state = read_runtime() or {}
    if not url:
        print(f"{DIM}No background service running.{RESET}")
        print(f"{DIM}Start one with 'nsewatch.py app' or the shortcut.{RESET}")
        return
    print(f"{GREEN}Running{RESET} on {url}  {DIM}(pid {state.get('pid','?')}, "
          f"since {state.get('started','?')[:19]}){RESET}")
    try:
        with urllib.request.urlopen(f"{url}/api/state", timeout=5) as resp:
            data = json.loads(resp.read().decode())
    except (urllib.error.URLError, TimeoutError, OSError, json.JSONDecodeError) as exc:
        print(f"{YELLOW}could not read its state: {exc}{RESET}")
        return
    poll = data.get("poll") or {}
    visible = sum(1 for s in data["stocks"] if not s.get("hidden"))
    print(f"{DIM}watchlist {len(data['stocks'])} tickers ({visible} on display){RESET}")
    print(f"{DIM}sources   {', '.join(data.get('sources') or []) or 'none configured'}{RESET}")
    if poll.get("interval"):
        window = " during market hours" if poll.get("market_hours") else ""
        last = poll.get("last") or poll.get("note") or "not yet"
        print(f"{DIM}updates   every {poll['interval']}s{window} · last {last}{RESET}")
    else:
        print(f"{DIM}updates   manual only{RESET}")


def cmd_app(args, cfg, conn):
    """Open a window onto the background service, starting it if needed.

    The window is only a view. Closing it leaves the service running so prices
    keep being collected; 'nsewatch.py stop' is what actually ends it.
    """
    browser = find_browser()
    if browser is None:
        app_die("No Chrome, Chromium or Edge found.\n\nInstall one, or run "
                "'nsewatch.py serve' and open the page in any browser.")

    url = service_url()
    if url is None:
        url = start_service(args.interval, args.market_hours)
        if url is None:
            app_die("The background service did not start.\n\nRun "
                    "'nsewatch.py service' in a terminal to see why.")
        started = True
    else:
        started = False

    print(f"{BOLD}nsewatch{RESET} {'started' if started else 'already running'} at {url}")
    print(f"{DIM}database  {DB_PATH}{RESET}")
    print(f"{DIM}Closing the window leaves it collecting prices. "
          f"'nsewatch.py stop' ends it.{RESET}")

    WINDOW_PROFILE.mkdir(parents=True, exist_ok=True)
    command = [browser, f"--app={url}/",
               f"--user-data-dir={WINDOW_PROFILE}",
               f"--window-size={args.window_size}",
               "--no-first-run", "--no-default-browser-check"]
    try:
        window = subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except OSError as exc:
        app_die(f"Could not start {browser}.\n\n{exc}")

    try:
        window.wait()
    except KeyboardInterrupt:
        window.terminate()
    if args.stop_on_close:
        cmd_stop(args, cfg, conn)


def cmd_serve(args, cfg, conn):
    loopback = args.host in ("127.0.0.1", "localhost", "::1")
    try:
        server = NSEWatchServer((args.host, args.port), NSEWatchHandler,
                                guard_host=loopback, verbose=args.verbose)
    except OSError as exc:
        die(f"cannot listen on {args.host}:{args.port} ({exc})")

    start_symbol_warmer()
    start_poller(server, args.interval, args.market_hours)

    shown = f"[{args.host}]" if ":" in args.host else args.host
    print(f"{BOLD}nsewatch{RESET} interface on http://{shown}:{args.port}")
    print(f"{DIM}database  {DB_PATH}{RESET}")
    print(f"{DIM}sources   {', '.join(active_sources(cfg)) or 'none configured'}{RESET}")
    if args.interval:
        window = " during market hours" if args.market_hours else ""
        print(f"{DIM}updates   every {args.interval}s{window}{RESET}")
    if not loopback:
        print(f"{YELLOW}Listening on {args.host}, so other machines can reach this. There is no "
              f"login: anyone who can open the page can edit the watchlist and write new API "
              f"keys. Bind to 127.0.0.1 unless you meant this.{RESET}")
    print(f"{DIM}Ctrl-C to stop.{RESET}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.")
    finally:
        server.stopping.set()
        server.server_close()


DATE_FORMATS = ("%Y-%m-%d", "%Y%m%d", "%d/%m/%Y", "%m/%d/%Y", "%d-%m-%Y",
                "%d-%b-%y", "%d-%b-%Y", "%d %b %Y", "%b %d, %Y", "%Y/%m/%d")


def read_table(path: str):
    """Rows of a delimited file as dicts, tolerating real-world sloppiness.

    Picks the delimiter for the header and the body separately: exports exist
    with a semicolon-separated header over comma-separated rows, and a plain
    DictReader turns those into one giant column name and no usable data.
    """
    lines = [ln for ln in pathlib.Path(path).read_text(encoding="utf-8-sig").splitlines() if ln.strip()]
    if not lines:
        return
    pick = lambda line: max((";", ",", "	", "|"), key=lambda d: line.count(d))
    names = [n.strip() for n in lines[0].split(pick(lines[0]))]
    if len(lines) < 2:
        return
    body = pick(lines[1])
    for line in lines[1:]:
        values = [v.strip() for v in line.split(body)]
        if len(values) == 1 and not values[0]:
            continue
        yield {names[i] if i < len(names) else f"col{i}": v for i, v in enumerate(values)}


def parse_date(value) -> str:
    """An ISO date from whatever the file used, or '' if it is not a date."""
    text = str(value or "").strip()
    if not text:
        return ""
    text = text.split("T")[0].split(" ")[0] if len(text) > 10 else text
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(text, fmt).date().isoformat()
        except ValueError:
            continue
    return ""


def cmd_clear(args, cfg, conn):
    tickers = conn.execute("SELECT COUNT(*) c FROM stocks").fetchone()["c"]
    readings = conn.execute("SELECT COUNT(*) c FROM readings").fetchone()["c"]
    if not tickers and not readings:
        print("Nothing to clear.")
        return
    if not args.yes:
        print(f"{YELLOW}This deletes {tickers} tickers and {readings:,} readings.{RESET}")
        if input("Type 'clear' to confirm: ").strip().lower() != "clear":
            print("Left alone.")
            return
    saved = backup_readings(conn) if readings else ""
    conn.execute("DELETE FROM readings")
    conn.execute("DELETE FROM stocks")
    conn.commit()
    print(f"Cleared {tickers} tickers and {readings:,} readings.")
    if saved:
        print(f"{DIM}A copy was saved to {saved}{RESET}")


def cmd_import(args, cfg, conn):
    """Load historical prices from a delimited file into the reading history.

    Column names are matched the same forgiving way as a price feed, so an
    export from a vendor, a broker or a spreadsheet usually loads unchanged.
    """
    known = {row["symbol"] for row in conn.execute("SELECT symbol FROM stocks")}
    try:
        forced = clean_symbol(args.symbol) if args.symbol else ""
    except ValueError as exc:
        die(f"--symbol {args.symbol!r}: {exc}")
    added = skipped = duplicate = unknown = undated = 0
    strangers = set()

    for row in read_table(args.path):
        _, raw_symbol = feed_field(row, FEED_SYMBOL_KEYS)
        sym = forced or str(raw_symbol or "").strip().upper()
        price, currency = feed_price(row)
        _, raw_date = feed_field(row, FEED_DATE_KEYS)
        as_of = parse_date(raw_date)

        if not sym or price is None or price <= 0:
            skipped += 1
            continue
        if not as_of:
            undated += 1
            continue
        if sym not in known:
            strangers.add(sym)
            unknown += 1
            if not args.add_missing:
                continue
            conn.execute("INSERT OR IGNORE INTO stocks (symbol, name, market, added) "
                         "VALUES (?,?,?,?)", (sym, "", "NSE Kenya", now_iso()))
            known.add(sym)

        # Midday, so an imported close sorts sensibly among live readings taken
        # the same day rather than ahead of all of them.
        ts = f"{as_of}T12:00:00+00:00"
        if conn.execute("SELECT 1 FROM readings WHERE symbol=? AND source=? AND ts=?",
                        (sym, args.source, ts)).fetchone():
            duplicate += 1
            continue
        conn.execute("INSERT INTO readings (symbol, ts, price, source, as_of, currency) "
                     "VALUES (?,?,?,?,?,?)", (sym, ts, price, args.source, as_of, currency))
        added += 1

    conn.commit()
    print(f"{GREEN}{added}{RESET} readings imported as source {BOLD}{args.source}{RESET}")
    if duplicate:
        print(f"{DIM}{duplicate} already present, left alone{RESET}")
    if undated:
        print(f"{DIM}{undated} rows had no readable date{RESET}")
    if skipped:
        print(f"{DIM}{skipped} rows had no usable symbol or price{RESET}")
    if unknown and not args.add_missing:
        listed = ", ".join(sorted(strangers)[:8])
        print(f"{YELLOW}{unknown} rows were for tickers not on your watchlist "
              f"({listed}) - re-run with --add-missing to include them{RESET}")


def cmd_export(args, cfg, conn):
    rows = conn.execute("SELECT symbol, ts, price, source, as_of, currency FROM readings ORDER BY ts").fetchall()
    with open(args.path, "w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["symbol", "ts", "price", "source", "as_of", "currency"])
        writer.writerows([tuple(r) for r in rows])
    print(f"{len(rows)} readings written to {args.path}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="nsewatch", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("add", help="add a ticker to the watchlist")
    p.add_argument("symbol")
    p.add_argument("--name", default="")
    p.add_argument("--market", default="NSE Kenya")
    p.add_argument("--low", type=float, help="alert below this price")
    p.add_argument("--high", type=float, help="alert above this price")
    p.set_defaults(func=cmd_add)

    p = sub.add_parser("remove", help="remove a ticker and its history")
    p.add_argument("symbol")
    p.set_defaults(func=cmd_remove)

    p = sub.add_parser("list", help="show the watchlist with the last reading")
    p.set_defaults(func=cmd_list)

    p = sub.add_parser("update", help="take one reading from every source")
    p.set_defaults(func=cmd_update)

    p = sub.add_parser("watch", help="update on a loop")
    p.add_argument("--interval", type=int, default=300, help="seconds between passes (default 300)")
    p.add_argument("--market-hours", action="store_true", help="only run while the NSE is open")
    p.set_defaults(func=cmd_watch)

    p = sub.add_parser("app", help="run as a desktop window")
    p.add_argument("--interval", type=int, default=300,
                   help="seconds between automatic updates, 0 to disable (default 300)")
    p.add_argument("--market-hours", action="store_true",
                   help="only update while the NSE is open")
    p.add_argument("--window-size", default="1180,860", help="initial window size, W,H")
    p.add_argument("--port", type=int, default=0,
                   help="port to listen on (default: any free port)")
    p.add_argument("--stop-on-close", action="store_true",
                   help="end the background service when the window closes")
    p.add_argument("--verbose", action="store_true", help="log every request")
    p.set_defaults(func=cmd_app)

    p = sub.add_parser("service", help="run in the background with no window")
    p.add_argument("--interval", type=int, default=300,
                   help="seconds between automatic updates, 0 to disable (default 300)")
    p.add_argument("--market-hours", action="store_true",
                   help="only update while the NSE is open")
    p.add_argument("--port", type=int, default=0, help="port (default: any free port)")
    p.add_argument("--host", default="127.0.0.1",
                   help="address to bind; 0.0.0.0 to reach it from a phone "
                        "(requires --access-token to be set)")
    p.add_argument("--verbose", action="store_true", help="log every request")
    p.set_defaults(func=cmd_service)

    p = sub.add_parser("stop", help="stop the background service")
    p.set_defaults(func=cmd_stop)

    p = sub.add_parser("status", help="is the background service running")
    p.set_defaults(func=cmd_status)

    p = sub.add_parser("serve", help="open the watchlist in a browser")
    p.add_argument("--port", type=int, default=8765, help="port to listen on (default 8765)")
    p.add_argument("--host", default="127.0.0.1",
                   help="address to bind (default 127.0.0.1, this machine only)")
    p.add_argument("--interval", type=int, default=0,
                   help="seconds between automatic updates (default 0, manual only)")
    p.add_argument("--market-hours", action="store_true",
                   help="only update while the NSE is open")
    p.add_argument("--verbose", action="store_true", help="log every request")
    p.set_defaults(func=cmd_serve)

    p = sub.add_parser("clear", help="remove every ticker and its readings")
    p.add_argument("--yes", action="store_true", help="skip the confirmation prompt")
    p.set_defaults(func=cmd_clear)

    p = sub.add_parser("import", help="load historical prices from a CSV")
    p.add_argument("path")
    p.add_argument("--source", default="history",
                   help="what to record these readings as (default 'history')")
    p.add_argument("--symbol", help="ticker for files that have no symbol column")
    p.add_argument("--add-missing", action="store_true",
                   help="also add tickers that are not yet on the watchlist")
    p.set_defaults(func=cmd_import)

    p = sub.add_parser("symbols", help="list NSE-listed companies used for autocomplete")
    p.add_argument("--refresh", action="store_true", help="re-read the list from nse.co.ke now")
    p.set_defaults(func=cmd_symbols)

    p = sub.add_parser("log", help="record a price by hand")
    p.add_argument("symbol")
    p.add_argument("price", type=float)
    p.set_defaults(func=cmd_log)

    p = sub.add_parser("export", help="write every reading to CSV")
    p.add_argument("path")
    p.set_defaults(func=cmd_export)

    p = sub.add_parser("config", help="show or set source configuration")
    for key in DEFAULT_CONFIG:
        p.add_argument("--" + key.replace("_", "-"), dest=key)
    p.set_defaults(func=cmd_config)

    return parser


def use_utf8() -> None:
    """Let the sparkline and colour output survive a legacy console.

    A default Windows console is cp1252, which cannot encode the block
    characters the sparkline is drawn with - printing a watchlist there raises
    UnicodeEncodeError and takes the whole command down. Ask for UTF-8, and
    fall back to replacing the odd character rather than crashing.
    """
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except (AttributeError, OSError, ValueError):
            pass


def main() -> None:
    use_utf8()
    argv = sys.argv[1:]
    if getattr(sys, "frozen", False) and not argv:
        # Double-clicked: open the window rather than printing usage at a
        # console that is not there.
        argv = ["app"]
    args = build_parser().parse_args(argv)
    cfg = load_config()
    conn = db()
    try:
        args.func(args, cfg, conn)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
