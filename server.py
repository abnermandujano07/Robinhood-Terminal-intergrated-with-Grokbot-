#!/usr/bin/env python3
"""Abner Terminal local backend (stdlib only).

Run:  python3 server.py [--host 127.0.0.1] [--port 8765]
Serves abner_terminal.html at / and JSON APIs under /api/*.

SAFETY: this server NEVER places, cancels or modifies brokerage orders and holds no
brokerage credentials. It only moves tickets between states and (optionally) POSTs the
ticket JSON to a webhook you configure. The assistant that holds the Robinhood MCP
connector is the only one that places orders, and only after the Portfolio Manager
approves a desk ticket.
"""
import argparse, hashlib, hmac, json, os, re, secrets, sys, threading, time
import urllib.parse, urllib.request, urllib.error
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from email.utils import parsedate_to_datetime
from html import unescape
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from zoneinfo import ZoneInfo

DIR = os.path.dirname(os.path.abspath(__file__))
PT = ZoneInfo("America/Los_Angeles")
UA = "Mozilla/5.0 (X11; Linux x86_64) AbnerTerminal/3.0"
START = time.time()
ACCOUNT_LABEL = "team brokerage account"
PORT = 8765
HOST = "127.0.0.1"

F = {k: os.path.join(DIR, v) for k, v in dict(
    html="abner_terminal.html", x="x_feed.json", cats="catalysts.json", tickets="tickets.json",
    webhook="webhook.json", acct="mcp_account.json", log="activity_log.json").items()}
FILE_LOCK = threading.RLock()

# ---------------------------------------------------------------- helpers
def now_utc(): return datetime.now(timezone.utc)
def iso(dt): return dt.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
def to_pt(dt): return dt.astimezone(PT)
def pt_str(dt): return to_pt(dt).strftime("%b %d %H:%M %Z")

def read_json(path, default):
    with FILE_LOCK:
        try:
            with open(path, "r", encoding="utf-8") as fh: return json.load(fh)
        except (FileNotFoundError, json.JSONDecodeError): return default

def write_json(path, obj):
    with FILE_LOCK:
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh: json.dump(obj, fh, indent=2, ensure_ascii=False)
        os.replace(tmp, path)

def http_get(url, timeout=8, accept="*/*"):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": accept})
    with urllib.request.urlopen(req, timeout=timeout) as r: return r.read()

def safe_url(u):
    try:
        p = urllib.parse.urlparse(u or "")
        return u if p.scheme in ("http", "https") and p.netloc else ""
    except Exception: return ""

def strip_html(s):
    return re.sub(r"\s+", " ", unescape(re.sub(r"<[^>]+>", " ", s or ""))).strip()

def log_event(kind, msg, **extra):
    with FILE_LOCK:
        lg = read_json(F["log"], [])
        e = {"ts": iso(now_utc()), "pt": to_pt(now_utc()).strftime("%H:%M:%S"), "kind": kind, "msg": msg}
        e.update(extra); lg.append(e)
        write_json(F["log"], lg[-300:])
    return e

# ---------------------------------------------------------------- tagging
TAG_RULES = [
    ("FED", r"\b(fed|fomc|powell|rate (hike|cut)|rate hike|barkin|goolsbee|waller|treasury yield|yields?)\b"),
    ("CPI", r"\b(cpi|inflation|pce|ppi)\b"),
    ("JOBS", r"\b(jobs report|payrolls?|unemployment|jobless|labor market)\b"),
    ("EARNINGS", r"\b(earnings|eps|guidance|revenue|quarterly results|q[1-4] results|beats?|misses)\b"),
    ("AI", r"\b(ai|artificial intelligence|nvidia|nvda|openai|chips?|semiconductors?|data ?cent(er|re)s?|hbm)\b"),
    ("OIL", r"\b(oil|crude|opec|brent|wti|natural gas)\b"),
    ("GEO", r"\b(iran|ukraine|russia|china|tariffs?|sanctions?|ceasefire|war|blockade)\b"),
    ("HALT", r"\b(halt(ed)?|suspended|delist(ed|ing)?)\b"),
    ("SEC", r"\b(sec|lawsuit|probe|investigation|subpoena|fraud)\b"),
    ("INSIDER", r"\binsider\b"),
    ("DILUTION", r"\b(dilution|offering|share sale|secondary)\b"),
    ("BANKRUPTCY", r"\b(bankrupt(cy)?|chapter 11|default)\b"),
    ("SHORT", r"\b(short sellers?|short interest|short squeeze|shorts?)\b"),
    ("QUANTUM", r"\bquantum\b"),
    ("BTC", r"\b(bitcoin|btc)\b"), ("ETH", r"\b(ethereum|ether|eth)\b"), ("SOL", r"\b(solana|sol)\b"),
    ("HACK", r"\b(hack(ed|s)?|exploit(ed)?|breach|rug ?pull|stolen)\b"),
    ("ETF", r"\betfs?\b"), ("STABLECOIN", r"\b(stablecoins?|usdt|usdc|tether)\b"),
    ("REG", r"\b(regulat\w+|lawmakers?|congress|senate|bill)\b"),
]
TAG_RX = [(t, re.compile(p, re.I)) for t, p in TAG_RULES]
BULL = re.compile(r"\b(surge[sd]?|soar(s|ed)?|jump(s|ed)?|rall(y|ies|ied)|record high|beats?|upgrade[sd]?|gains?|rebound(s|ed)?|climb(s|ed)?|bullish|rises?|rose)\b", re.I)
BEAR = re.compile(r"\b(plunge[sd]?|tumble[sd]?|drops?|dropped|fall(s|en)?|fell|slump(s|ed)?|crash(es|ed)?|downgrade[sd]?|misses|selloff|sell-off|bearish|fear|warns?|probe|lawsuit|hack(ed)?|decline[sd]?|lowest|short)\b", re.I)

def tag_text(text, limit=3):
    out = [t for t, rx in TAG_RX if rx.search(text)]
    return out[:limit]

def sentiment(text):
    b, s = len(BULL.findall(text)), len(BEAR.findall(text))
    return "BULLISH" if b > s else "BEARISH" if s > b else "NEUTRAL"

# ---------------------------------------------------------------- RSS
def parse_dt(s):
    """Parse RSS/ISO timestamps to aware UTC datetimes. Naive strings (e.g. Investing.com 'YYYY-MM-DD HH:MM:SS') are UTC
    (verified live Dec 12 2026: newest item stamped ~15 min before now when read as UTC, ~8h in the future as US/Pacific).
    Anything still in the future is clamped to now so a feed can never show a future timestamp."""
    if not s: return None
    d = None
    try:
        d = parsedate_to_datetime(s)
    except Exception: d = None
    if d is None:
        try: d = datetime.fromisoformat(s.replace("Z", "+00:00"))
        except Exception: return None
    if d.tzinfo is None: d = d.replace(tzinfo=timezone.utc)
    n = datetime.now(timezone.utc)
    return n if d > n else d

def fetch_rss(name, url, limit=25):
    raw = http_get(url, timeout=8, accept="application/rss+xml, application/xml, text/xml, */*")
    root = ET.fromstring(raw)
    items = []
    for it in root.iter():
        tag = it.tag.split("}")[-1]
        if tag not in ("item", "entry"): continue
        g = {}
        for ch in it:
            k = ch.tag.split("}")[-1]
            if k == "link" and tag == "entry": g.setdefault("link", ch.attrib.get("href", ""))
            elif k not in g: g[k] = (ch.text or "").strip()
        title = strip_html(g.get("title", ""))
        link = safe_url(g.get("link") or g.get("guid", ""))
        dt = parse_dt(g.get("pubDate") or g.get("published") or g.get("updated") or g.get("date"))
        if not title or not link or not dt: continue
        src = name
        if name.startswith("Google News"):  # Google titles end with " - Publisher"
            m = re.match(r"^(.*) - ([^-]{2,40})$", title)
            if m: title, src = m.group(1).strip(), m.group(2).strip()
        items.append({"title": title, "url": link, "source": src, "published_utc": iso(dt), "published_pt": pt_str(dt),
                      "ts": dt.timestamp(), "summary": strip_html(g.get("description", ""))[:220],
                      "tags": tag_text(title + " " + strip_html(g.get("description", "")))})
    return items[:limit]

class Feed:
    """Multi-source RSS aggregate with TTL cache; serves stale data if all sources fail."""
    def __init__(self, label, sources, ttl=60, maxn=40):
        self.label, self.sources, self.ttl, self.maxn = label, sources, ttl, maxn
        self.lock = threading.Lock(); self.items = []; self.fetched = 0.0; self.status = {}; self.last_ok = 0.0
    def get(self, force=False):
        with self.lock:
            if not force and self.items and time.time() - self.fetched < self.ttl: return self._pack(False)
            res, status = [], {}
            def one(s):
                try: return s[0], fetch_rss(s[0], s[1]), None
                except Exception as e: return s[0], [], f"{type(e).__name__}: {e}"[:120]
            with ThreadPoolExecutor(max_workers=len(self.sources)) as ex:
                for name, its, err in ex.map(one, self.sources):
                    status[name] = {"ok": err is None, "count": len(its), "error": err}; res += its
            self.status = status; self.fetched = time.time()
            if res:
                seen, out = set(), []
                for it in sorted(res, key=lambda x: -x["ts"]):
                    k = re.sub(r"\W+", "", it["title"].lower())[:60]
                    if k in seen: continue
                    seen.add(k); out.append(it)
                self.items, self.last_ok = out[: self.maxn], time.time()
            return self._pack(True)
    def _pack(self, fresh):
        age = int(time.time() - self.fetched)
        items = [{k: v for k, v in i.items() if k != "ts"} for i in self.items]
        for i, raw in zip(items, self.items): i["age_min"] = max(0, int((time.time() - raw["ts"]) / 60))
        return {"feed": self.label, "fetched_at": iso(datetime.fromtimestamp(self.fetched, timezone.utc)) if self.fetched else None,
                "cache_age_s": age, "refreshed_now": fresh, "count": len(items), "sources": self.status,
                "stale": bool(self.items) and not any(s["ok"] for s in self.status.values()), "items": items}

GN = "https://news.google.com/rss/search?hl=en-US&gl=US&ceid=US:en&q="
STOCKS = Feed("stocks", [
    ("CNBC Finance", "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=10000664"),
    ("CNBC Investing", "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=15839069"),
    ("MarketWatch", "https://feeds.content.dowjones.io/public/rss/mw_topstories"),
    ("MarketWatch Pulse", "https://feeds.content.dowjones.io/public/rss/mw_marketpulse"),
    ("Google News Markets", GN + urllib.parse.quote("stock market OR Wall Street OR Fed OR earnings when:1d")),
])
CRYPTO = Feed("crypto", [
    ("CoinTelegraph", "https://cointelegraph.com/rss"),
    ("Decrypt", "https://decrypt.co/feed"),
    ("Google News Crypto", GN + urllib.parse.quote("crypto OR bitcoin OR ethereum OR solana when:1d")),
])
SQUAWK = Feed("squawk", [
    ("FinancialJuice", "https://www.financialjuice.com/feed.ashx?xy=rss"),
    ("ForexLive", "https://www.forexlive.com/feed/news"),
    ("SeekingAlpha", "https://seekingalpha.com/market_currents.xml"),
    ("Investing", "https://www.investing.com/rss/news_25.rss"),
], ttl=30)

# ---------------------------------------------------------------- quotes
SYM_RX = re.compile(r"^[A-Za-z0-9.\-=^]{1,12}$")
_qcache, _ncache, QLOCK = {}, {}, threading.Lock()

def market_state(meta):
    try:
        p, t = meta["currentTradingPeriod"], time.time()
        if p["regular"]["start"] <= t < p["regular"]["end"]: return "REGULAR"
        if p["pre"]["start"] <= t < p["pre"]["end"]: return "PRE"
        if p["post"]["start"] <= t < p["post"]["end"]: return "POST"
    except Exception: pass
    return "CLOSED"

def yahoo_chart(sym):
    last = None
    for host in ("query1", "query2"):
        try:
            raw = http_get(f"https://{host}.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(sym)}?range=5d&interval=1d", timeout=8)
            res = json.loads(raw)["chart"]["result"]
            if res: return res[0]
        except Exception as e: last = e
    raise RuntimeError(f"quote unavailable for {sym}: {last}")

def get_quote(sym, ttl=20):
    sym = sym.upper()
    with QLOCK:
        c = _qcache.get(sym)
        if c and time.time() - c[0] < ttl: return c[1]
    r = yahoo_chart(sym); m = r["meta"]
    closes = [x for x in (r.get("indicators", {}).get("quote", [{}])[0].get("close") or []) if x is not None]
    price = m.get("regularMarketPrice")
    prev = closes[-2] if len(closes) >= 2 else m.get("chartPreviousClose")
    chg = price - prev if price is not None and prev else None
    ts = m.get("regularMarketTime")
    dt = datetime.fromtimestamp(ts, timezone.utc) if ts else now_utc()
    q = {"symbol": m.get("symbol", sym), "name": m.get("longName") or m.get("shortName") or sym,
         "type": m.get("instrumentType"), "exchange": m.get("fullExchangeName"), "currency": m.get("currency"),
         "price": price, "prev_close": round(prev, 4) if prev is not None else None, "change": round(chg, 4) if chg is not None else None,
         "change_pct": round(chg / prev * 100, 3) if chg is not None and prev else None,
         "volume": m.get("regularMarketVolume"), "day_high": m.get("regularMarketDayHigh"), "day_low": m.get("regularMarketDayLow"),
         "week52_high": m.get("fiftyTwoWeekHigh"), "week52_low": m.get("fiftyTwoWeekLow"),
         "market_state": market_state(m), "quote_time_utc": iso(dt), "quote_time_pt": pt_str(dt),
         "source": "Yahoo Finance chart API (may be delayed)", "fetched_at": iso(now_utc())}
    with QLOCK: _qcache[sym] = (time.time(), q)
    return q

def ticker_news(sym, ttl=60):
    sym = sym.upper()
    with QLOCK:
        c = _ncache.get(sym)
        if c and time.time() - c[0] < ttl: return c[1]
    f = Feed("ticker:" + sym, [
        ("Yahoo Finance", f"https://feeds.finance.yahoo.com/rss/2.0/headline?s={urllib.parse.quote(sym)}&region=US&lang=en-US"),
        ("Google News " + sym, GN + urllib.parse.quote(f"{sym} stock when:7d")),
    ], ttl=60, maxn=12)
    out = f.get(force=True)
    with QLOCK: _ncache[sym] = (time.time(), out)
    return out

# ---------------------------------------------------------------- X feed
def normalize_x(payload):
    """Accepts X API shape {data:[...], includes:{users:[...]}} or already-normalized {posts:[...]}."""
    if isinstance(payload, list): payload = {"posts": payload}
    users = {u.get("id"): u for u in (payload.get("includes", {}) or {}).get("users", [])}
    for u in payload.get("users", []) or []: users.setdefault(u.get("id"), u)
    out = []
    for p in (payload.get("data") or []) + (payload.get("posts") or []):
        try:
            if "handle" in p and "text" in p and "created_at_utc" in p:  # already normalized
                out.append(p); continue
            u = users.get(p.get("author_id"), {})
            handle = u.get("username") or p.get("handle") or "unknown"
            dt = parse_dt(p.get("created_at"))
            if not dt: continue
            text = unescape(p.get("text", "")).strip()
            pm = p.get("public_metrics", {}) or {}
            out.append({"id": str(p["id"]), "handle": handle, "name": u.get("name") or handle, "text": text,
                "created_at_utc": iso(dt), "created_at_pt": pt_str(dt),
                "metrics": {k.replace("_count", ""): pm.get(k, 0) for k in
                            ("like_count", "retweet_count", "reply_count", "quote_count", "impression_count", "bookmark_count")},
                "url": p.get("url") or f"https://x.com/{handle}/status/{p['id']}",
                "tags": tag_text(text), "sentiment": sentiment(text)})
        except Exception: continue
    return out

def x_refresh(payload, source=None):
    new = normalize_x(payload)
    if not new: raise ValueError("no valid posts found in payload")
    with FILE_LOCK:
        cur = read_json(F["x"], {"posts": []})
        by = {p["id"]: p for p in cur.get("posts", [])}
        for p in new: by[p["id"]] = p
        posts = sorted(by.values(), key=lambda p: p["created_at_utc"], reverse=True)[:80]
        doc = {"updated_at": iso(now_utc()), "updated_at_pt": pt_str(now_utc()),
               "source": source or (payload.get("source") if isinstance(payload, dict) else None) or "x MCP (read-only public reads)",
               "query": payload.get("query") if isinstance(payload, dict) else None,
               "count": len(posts), "posts": posts}
        write_json(F["x"], doc)
    log_event("x", f"X feed refreshed: +{len(new)} posts ({len(posts)} stored)")
    return doc

# ---------------------------------------------------------------- catalysts
def cat_load(): return read_json(F["cats"], {"catalysts": []})

def cat_view():
    doc = cat_load(); today = to_pt(now_utc()).date(); out = []
    for c in doc.get("catalysts", []):
        c = dict(c)
        try:
            d = datetime.strptime(c["date"], "%Y-%m-%d").date()
            c["days_until"] = (d - today).days; c["past"] = c["days_until"] < 0
        except Exception: c["days_until"], c["past"] = None, False
        out.append(c)
    out.sort(key=lambda c: (c["date"], c.get("time") or ""))
    return {"updated_at": doc.get("updated_at"), "verified_note": doc.get("verified_note"), "today_pt": str(today),
            "count": len(out), "flagged": sum(1 for c in out if c.get("flagged_to_trade")), "catalysts": out}

def cat_update(cid, fn):
    with FILE_LOCK:
        doc = cat_load()
        for c in doc["catalysts"]:
            if c["id"] == cid:
                fn(c); doc["updated_at"] = iso(now_utc()); write_json(F["cats"], doc); return c
    return None

# ---------------------------------------------------------------- tickets
def tk_load(): return read_json(F["tickets"], [])
def tk_find(tid, lst): return next((t for t in lst if t["id"] == tid), None)

CMD_RX = re.compile(r"^(buy|sell|order)\b\s*(.*)$", re.I)
def parse_ticket(raw):
    m = CMD_RX.match(raw.strip())
    if not m: raise ValueError("command must start with buy, sell or order")
    side, rest = m.group(1).upper(), m.group(2)
    qty = re.search(r"(?<![\w.$])(\d+(?:\.\d+)?)(?![\w%])", rest)
    stop = {"SHARES", "SHARE", "OF", "AT", "LIMIT", "MKT", "MARKET", "ORDER", "USD", "DOLLARS", "OF", "A", "THE", "LMT"}
    sym = next((t.lstrip("$").upper() for t in re.split(r"[\s,]+", rest)
                if re.fullmatch(r"\$?[A-Za-z]{1,5}([.-][A-Za-z])?", t) and t.lstrip("$").upper() not in stop), None)
    price = re.search(r"(?:@|at|limit)\s*\$?(\d+(?:\.\d+)?)", rest, re.I)
    return side, {"qty": float(qty.group(1)) if qty else None, "symbol": sym,
                  "limit_price": float(price.group(1)) if price else None}

def webhook_cfg():
    c = read_json(F["webhook"], None)
    return c if isinstance(c, dict) and safe_url(c.get("url")) else None

def deliver_webhook(ticket):
    cfg = webhook_cfg()
    if not cfg: return {"webhook_configured": False, "webhook_delivered": False, "webhook_status": None, "webhook_error": "no webhook.json configured"}
    body = json.dumps({"event": "ticket.approved_by_user", "account": ACCOUNT_LABEL, "ticket": ticket,
                       "instruction": "Abner pressed OK in the terminal. Do NOT execute. Confirm details with Abner in chat and wait for his explicit final OK before placing anything on MCP.",
                       "sent_at": iso(now_utc())}).encode()
    hdr = {"Content-Type": "application/json", "User-Agent": UA}
    sec = cfg.get("secret")
    if not sec and cfg.get("secret_file"):
        try:
            with open(cfg["secret_file"], "r", encoding="utf-8") as sfh:
                sec = sfh.read().strip()
        except OSError:
            sec = None
    if sec:
        ts = str(int(time.time()))
        sig = hmac.new(sec.encode(), (ts + ".").encode() + body, hashlib.sha256).hexdigest()
        hdr[cfg.get("signature_header") or "X-Terminal-Signature"] = f"t={ts},v1={sig}"
    try:
        with urllib.request.urlopen(urllib.request.Request(cfg["url"], data=body, headers=hdr, method="POST"), timeout=8) as r:
            return {"webhook_configured": True, "webhook_delivered": 200 <= r.status < 300, "webhook_status": r.status, "webhook_error": None}
    except urllib.error.HTTPError as e:
        return {"webhook_configured": True, "webhook_delivered": False, "webhook_status": e.code, "webhook_error": f"HTTP {e.code}"}
    except Exception as e:
        return {"webhook_configured": True, "webhook_delivered": False, "webhook_status": None, "webhook_error": f"{type(e).__name__}: {e}"[:160]}

# ================================================================ GAMMA / OPTIONS / ORDER-FLOW ENGINE (stdlib only)
# Live data: CBOE delayed_quotes CDN option chains (primary; free, no auth, ~15-min delayed intraday) with a
# Yahoo Finance v7 options fallback (cookie+crumb), Yahoo v8 chart bars for pivots / volume profile / 1m proxy.
# HONESTY: no tick-level OPRA feed is used. Order-flow numbers are labeled proxies. Nothing here trades.
import gzip, math, http.cookiejar
ET_TZ = ZoneInfo("America/New_York")
BROWSER_UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
CBOE_HDR = {"User-Agent": BROWSER_UA, "Referer": "https://www.cboe.com/", "Origin": "https://www.cboe.com",
            "Accept": "application/json, text/plain, */*", "Accept-Encoding": "gzip"}
RISK_FREE, MULT, MIN_T = 0.04, 100, 1.0 / (365 * 24)
SQRT2, SQRT2PI = math.sqrt(2), math.sqrt(2 * math.pi)
INDEX_MAP = {"SPX": ("_SPX", "^SPX"), "GSPC": ("_SPX", "^SPX"), "NDX": ("_NDX", "^NDX"), "RUT": ("_RUT", "^RUT"),
             "XSP": ("_XSP", "^XSP"), "VIX": ("_VIX", "^VIX"), "DJX": ("_DJX", "^DJI")}
VOL_INDEX = {"SPX": "^VIX", "SPY": "^VIX", "XSP": "^VIX", "QQQ": "^VXN", "NDX": "^VXN", "RUT": "^RVX", "IWM": "^RVX"}
OPT_RX = re.compile(r"(\d{6})([CP])(\d{8})$")
SECTORS = {"XLC": "Comm Services", "XLK": "Technology", "XLF": "Financials", "XLE": "Energy", "XLI": "Industrials",
           "XLV": "Health Care", "XLY": "Cons Discretionary", "XLP": "Cons Staples", "XLU": "Utilities", "XLB": "Materials", "XLRE": "Real Estate"}
GEX_CONVENTION = ("Dealer-positioning convention: dealers long calls / short puts (call GEX +, put GEX -). "
                  "GEX = gamma x OI x 100 x spot^2 x 1% (USD per 1% move). Charm = dDelta/dt (BS, q=0) -> dealer $-delta drift per day. "
                  "Greeks: Black-Scholes from the feed's IV (r=4%, q=0); feed gamma used when IV is missing.")
DRIFT_NOTE = "Live chain volume x mid proxy; true aggressor flow requires paid OPRA feed"
FLOW_NOTE = "1m OHLCV proxy (non-tick): delta = volume x close-location-value; not true bid/ask aggressor footprint"
F["flow"] = os.path.join(DIR, "flow_history.json")

def clean(o):
    if isinstance(o, float): return o if math.isfinite(o) else None
    if isinstance(o, dict): return {k: clean(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)): return [clean(v) for v in o]
    return o

def r2(x, d=2): return None if x is None else round(x, d)

def resolve_symbol(raw):
    s = (raw or "SPY").strip().upper().lstrip("$")
    key = s.lstrip("^")
    if key in INDEX_MAP:
        c, y = INDEX_MAP[key]; return ("SPX" if key == "GSPC" else key), c, y
    return s, s, s

def http_get_h(url, headers, timeout=20):
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        b = r.read()
        if (r.headers.get("Content-Encoding") or "").lower() == "gzip": b = gzip.decompress(b)
        return b

_klocks, _kguard, _gcache = {}, threading.Lock(), {}
def key_lock(k):
    with _kguard: return _klocks.setdefault(k, threading.Lock())

def cached(key, ttl, fn, force=False):
    c = _gcache.get(key)
    if c and not force and time.time() - c[0] < ttl: return c[1]
    with key_lock(key):
        c = _gcache.get(key)
        if c and not force and time.time() - c[0] < ttl: return c[1]
        v = fn(); _gcache[key] = (time.time(), v); return v

def exp_dt(yymmdd):
    return datetime(2000 + int(yymmdd[:2]), int(yymmdd[2:4]), int(yymmdd[4:6]), 16, 0, tzinfo=ET_TZ)

# ---- option chain sources
def fetch_cboe(csym):
    d = json.loads(http_get_h("https://cdn.cboe.com/api/global/delayed_quotes/options/%s.json" % urllib.parse.quote(csym), CBOE_HDR, 30))
    dd = d.get("data") or {}
    rows = []
    for o in dd.get("options") or []:
        m = OPT_RX.search(o.get("option") or "")
        if not m: continue
        rows.append((m.group(1), m.group(2) == "C", int(m.group(3)) / 1000.0, float(o.get("bid") or 0), float(o.get("ask") or 0),
                     float(o.get("iv") or 0), float(o.get("open_interest") or 0), float(o.get("volume") or 0),
                     float(o.get("gamma") or 0), float(o.get("last_trade_price") or 0)))
    spot = dd.get("current_price") or dd.get("close")
    if not rows or not spot: raise RuntimeError("CBOE chain empty for %s" % csym)
    try: qt = datetime.strptime(d.get("timestamp", ""), "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    except Exception: qt = now_utc()
    return {"spot": float(spot), "close": dd.get("close"), "prev_close": dd.get("prev_day_close"), "iv30_index": dd.get("iv30"),
            "quote_time": qt, "rows": rows, "source": "CBOE delayed_quotes CDN (cdn.cboe.com; ~15-min delayed intraday)"}

_yh = {"op": None, "crumb": None, "t": 0}
def yahoo_session():
    if _yh["crumb"] and time.time() - _yh["t"] < 3600: return _yh["op"], _yh["crumb"]
    cj = http.cookiejar.CookieJar(); op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))
    op.addheaders = [("User-Agent", BROWSER_UA), ("Accept", "*/*")]
    for u in ("https://fc.yahoo.com", "https://finance.yahoo.com/"):
        try: op.open(u, timeout=8).read()
        except Exception: pass
    crumb = op.open("https://query1.finance.yahoo.com/v1/test/getcrumb", timeout=8).read().decode().strip()
    if not crumb or "<" in crumb: raise RuntimeError("no Yahoo crumb")
    _yh.update(op=op, crumb=crumb, t=time.time()); return op, crumb

def fetch_yahoo_chain(ysym, max_exp=8):
    op, crumb = yahoo_session()
    base = "https://query2.finance.yahoo.com/v7/finance/options/%s?crumb=%s" % (urllib.parse.quote(ysym), urllib.parse.quote(crumb))
    first = json.loads(op.open(base, timeout=10).read())["optionChain"]["result"][0]
    rows = []
    def add(ch):
        for side, is_call in (("calls", True), ("puts", False)):
            for o in ch.get(side, []):
                m = OPT_RX.search(o.get("contractSymbol", ""))
                if m: rows.append((m.group(1), is_call, float(o.get("strike") or 0), float(o.get("bid") or 0), float(o.get("ask") or 0),
                                   float(o.get("impliedVolatility") or 0), float(o.get("openInterest") or 0), float(o.get("volume") or 0), 0.0, float(o.get("lastPrice") or 0)))
    for ch in first.get("options", []): add(ch)
    for e in first.get("expirationDates", [])[1:max_exp]:
        try:
            for ch in json.loads(op.open(base + "&date=%d" % e, timeout=10).read())["optionChain"]["result"][0].get("options", []): add(ch)
        except Exception: pass
    q = first.get("quote", {})
    if not rows or not q.get("regularMarketPrice"): raise RuntimeError("Yahoo chain empty")
    return {"spot": float(q["regularMarketPrice"]), "close": q.get("regularMarketPrice"), "prev_close": q.get("regularMarketPreviousClose"),
            "iv30_index": None, "quote_time": datetime.fromtimestamp(q.get("regularMarketTime") or time.time(), timezone.utc), "rows": rows,
            "source": "Yahoo Finance v7 options (fallback; first %d expirations)" % max_exp}

def get_chain(disp, csym, ysym, force=False):
    def load():
        errs = []
        for name, fn in (("cboe", lambda: fetch_cboe(csym)), ("yahoo", lambda: fetch_yahoo_chain(ysym))):
            try:
                c = fn(); c["fetched_at"] = now_utc(); c["source_errors"] = errs; return c
            except Exception as e: errs.append("%s: %s" % (name, str(e)[:120]))
        raise RuntimeError("no live option chain for %s (%s)" % (disp, "; ".join(errs)))
    return cached("chain:" + disp, 60, load, force)

# ---- Yahoo chart helpers
def ychart(ysym, query):
    last = None
    for host in ("query1", "query2"):
        try:
            res = json.loads(http_get("https://%s.finance.yahoo.com/v8/finance/chart/%s?%s" % (host, urllib.parse.quote(ysym), query), timeout=10))["chart"]["result"]
            if res: return res[0]
        except Exception as e: last = e
    raise RuntimeError("Yahoo chart unavailable for %s: %s" % (ysym, last))

def ybars(res):
    ts = res.get("timestamp") or []; q = (res.get("indicators", {}).get("quote") or [{}])[0]; out = []
    _m = res.get("meta") or {}
    # crypto trades 24/7 and Yahoo stamps daily+ bars at 00:00 UTC: label them with the UTC date (ET would call Saturday's bar "Friday")
    utc_dates = (_m.get("instrumentType") == "CRYPTOCURRENCY" or str(_m.get("symbol", "")).endswith("-USD")) and _m.get("dataGranularity") in ("1d", "5d", "1wk", "1mo", "3mo")
    for i, t in enumerate(ts):
        try: o, h, l, c, v = (q[k][i] for k in ("open", "high", "low", "close", "volume"))
        except (KeyError, IndexError, TypeError): continue
        if None in (o, h, l, c): continue
        et = datetime.fromtimestamp(t, ET_TZ); mins = et.hour * 60 + et.minute
        sess = "pre" if 240 <= mins < 570 else "regular" if 570 <= mins < 960 else "post"
        out.append({"t": t, "date": (datetime.fromtimestamp(t, timezone.utc) if utc_dates else et).strftime("%Y-%m-%d"), "et": et.strftime("%H:%M"), "o": o, "h": h, "l": l, "c": c, "v": v or 0, "session": sess})
    return out

def daily_closes(ysym):
    return cached("daily:" + ysym, 600, lambda: [b["c"] for b in ybars(ychart(ysym, "range=6mo&interval=1d"))])

def hv(closes, n=30):
    if len(closes) < n + 1: return None
    rets = [math.log(closes[i] / closes[i - 1]) for i in range(len(closes) - n, len(closes)) if closes[i - 1] > 0]
    mu = sum(rets) / len(rets)
    return math.sqrt(sum((x - mu) ** 2 for x in rets) / (len(rets) - 1)) * math.sqrt(252)

# ---- flow history (rolling snapshots, persisted)
_flow = read_json(F["flow"], {}); FLOWLOCK = threading.Lock()
def record_flow(disp, snap):
    with FLOWLOCK:
        h = _flow.setdefault(disp, [])
        if h and snap["t"] - h[-1]["t"] < 50: return
        h.append(snap); del h[:-600]
        write_json(F["flow"], _flow)

def zero_cross(levels, vals, spot):
    best = None
    for i in range(1, len(levels)):
        a, b = vals[i - 1], vals[i]
        if a == 0 or (a < 0) != (b < 0):
            x = levels[i - 1] if a == b else levels[i - 1] + (levels[i] - levels[i - 1]) * (-a) / (b - a)
            if best is None or abs(x - spot) < abs(best - spot): best = x
    return best

def nice_step(lo, hi, maxbins, base):
    for s in (0.5, 1, 2, 2.5, 5, 10, 25, 50, 100, 250):
        if s >= base and (hi - lo) / s <= maxbins: return s
    return 250

# ---- GEX / Charm / IV build
def build_gex(sym, force=False):
    disp, csym, ysym = resolve_symbol(sym)
    def compute():
        t0 = time.time()
        ch = get_chain(disp, csym, ysym, force)
        S = ch["spot"]; now = now_utc(); today = now.astimezone(ET_TZ).strftime("%y%m%d")
        expT = {}
        for e in {r[0] for r in ch["rows"]}:
            try: expT[e] = (exp_dt(e) - now).total_seconds() / (365 * 86400)
            except ValueError: pass
        cprem = pprem = cvol = pvol = 0.0
        strikes, by_exp, atm, scan = {}, {}, {}, []
        for (e, is_call, K, bid, ask, iv, oi, vol, g, last) in ch["rows"]:
            T = expT.get(e)
            if T is None or K <= 0: continue
            if vol > 0 and (T > 0 or e == today):
                mid = (bid + ask) / 2 if bid > 0 and ask > 0 else (ask or last)
                if is_call: cprem += vol * mid * MULT; cvol += vol
                else: pprem += vol * mid * MULT; pvol += vol
            if T <= 0: continue
            if iv > 0 and abs(K / S - 1) < 0.15: atm.setdefault(e, {}).setdefault(K, {})["c" if is_call else "p"] = iv
            if abs(K / S - 1) > 0.30: continue
            st = strikes.setdefault(K, [0.0] * 7)
            if is_call: st[4] += vol
            else: st[5] += vol
            if oi <= 0: continue
            Te, sign = max(T, MIN_T), (1 if is_call else -1)
            charm = 0.0
            if iv > 0:
                sT = iv * math.sqrt(Te); d1 = (math.log(S / K) + (RISK_FREE + 0.5 * iv * iv) * Te) / sT; d2 = d1 - sT
                pdf = math.exp(-0.5 * d1 * d1) / SQRT2PI; gamma = pdf / (S * sT)
                charm = -pdf * (2 * RISK_FREE * Te - d2 * sT) / (2 * Te * sT)
                if abs(K / S - 1) < 0.20 and Te < 0.5: scan.append((math.log(K), iv, Te, sign * oi))
            else: gamma = g
            gex = sign * gamma * oi * MULT * S * S * 0.01
            st[0 if is_call else 1] += gex
            st[2 if is_call else 3] += oi
            st[6] += sign * charm / 365.0 * oi * MULT * S
            by_exp.setdefault(e, {}); by_exp[e][K] = by_exp[e].get(K, 0.0) + gex
        if not strikes: raise RuntimeError("no usable strikes")
        net_total = sum(v[0] + v[1] for v in strikes.values())
        # scans across hypothetical spot levels -> zero-gamma flip & charm profile
        levels = [S * (1 + x / 1000.0) for x in range(-100, 101, 5)]
        gvals, cvals = [], []
        for L in levels:
            lnL, gs, cs = math.log(L), 0.0, 0.0
            for (lnK, iv, Te, w) in scan:
                sT = iv * math.sqrt(Te); d1 = (lnL - lnK + (RISK_FREE + 0.5 * iv * iv) * Te) / sT; d2 = d1 - sT
                pdf = math.exp(-0.5 * d1 * d1) / SQRT2PI
                gs += w * pdf / (L * sT); cs += w * (-pdf * (2 * RISK_FREE * Te - d2 * sT) / (2 * Te * sT))
            gvals.append(gs * MULT * L * L * 0.01); cvals.append(cs / 365.0 * MULT * L)
        flip = zero_cross(levels, gvals, S); charm_zero = zero_cross(levels, cvals, S)
        near = {K: v for K, v in strikes.items() if abs(K / S - 1) <= 0.10}
        above = {K: v for K, v in near.items() if K >= S * 0.995} or near
        below = {K: v for K, v in near.items() if K <= S * 1.005} or near
        call_wall = max(above, key=lambda K: above[K][0]) if above else None   # largest call GEX at/above spot = magnet / resistance
        put_wall = min(below, key=lambda K: below[K][1]) if below else None    # largest put GEX at/below spot = support
        ranked = sorted(near.items(), key=lambda kv: kv[1][0] + kv[1][1])
        top_neg = [{"strike": K, "net_gex": r2(v[0] + v[1], 0)} for K, v in ranked[:6] if v[0] + v[1] < 0]
        top_pos = [{"strike": K, "net_gex": r2(v[0] + v[1], 0)} for K, v in ranked[::-1][:6] if v[0] + v[1] > 0]
        # by-strike window (binned so the chart stays readable)
        win = 0.07 if disp in ("SPX", "SPY", "QQQ", "NDX", "XSP", "IWM", "DIA", "RUT") else 0.12
        ks = sorted(K for K in strikes if abs(K / S - 1) <= win)
        base = min((b - a for a, b in zip(ks, ks[1:]) if b > a), default=1)
        step = nice_step(ks[0], ks[-1], 90, base) if ks else 1
        bins = {}
        for K in ks:
            bk = round(round(K / step) * step, 2); v = strikes[K]; b = bins.setdefault(bk, [0.0] * 7)
            for i in range(7): b[i] += v[i]
        by_strike = [{"strike": k, "call_gex": r2(b[0], 0), "put_gex": r2(b[1], 0), "net_gex": r2(b[0] + b[1], 0), "call_oi": int(b[2]), "put_oi": int(b[3]),
                      "call_vol": int(b[4]), "put_vol": int(b[5]), "charm_net": r2(b[6], 0)} for k, b in sorted(bins.items())]
        # gamma surface: strike bins x expirations
        sstep = nice_step(ks[0], ks[-1], 36, base) if ks else 1
        sbins = sorted({round(round(K / sstep) * sstep, 2) for K in ks})
        exps = sorted((e for e in by_exp if expT[e] > 0), key=lambda e: expT[e])[:12]
        z = []
        for e in exps:
            row = dict.fromkeys(sbins, 0.0)
            for K, v in by_exp[e].items():
                bk = round(round(K / sstep) * sstep, 2)
                if bk in row: row[bk] += v
            z.append([r2(row[k], 0) for k in sbins])
        # IV metrics
        term = []
        for e in sorted(atm, key=lambda e: expT[e]):
            both = [K for K, d in atm[e].items() if "c" in d and "p" in d]
            if not both: continue
            K = min(both, key=lambda k: abs(k - S)); d = atm[e][K]
            term.append({"exp": "20%s-%s-%s" % (e[:2], e[2:4], e[4:]), "dte": r2(expT[e] * 365, 2), "strike": K,
                         "call_iv": r2(d["c"] * 100), "put_iv": r2(d["p"] * 100), "atm_iv": r2((d["c"] + d["p"]) * 50), "_T": expT[e], "_iv": (d["c"] + d["p"]) / 2})
        front = term[0] if term else None
        iv30 = None
        for a, b in zip(term, term[1:]):
            if a["_T"] * 365 <= 30 <= b["_T"] * 365:
                T30 = 30 / 365.0; w = a["_iv"] ** 2 * a["_T"] + (b["_iv"] ** 2 * b["_T"] - a["_iv"] ** 2 * a["_T"]) * (T30 - a["_T"]) / (b["_T"] - a["_T"])
                iv30 = math.sqrt(max(w, 0) / T30) * 100; break
        try: hv30 = hv(daily_closes(ysym)) 
        except Exception: hv30 = None
        sig, ratio = "NEUTRAL", None
        if front and iv30:
            ratio = front["_iv"] * 100 / iv30
            sig = "BELOW_30D_AVG_BOUNCE_BIAS" if ratio < 0.95 else "ABOVE_30D_AVG_EXPANSION" if ratio > 1.05 else "NEUTRAL"
        vix = None
        if disp in VOL_INDEX:
            try:
                vc = daily_closes(VOL_INDEX[disp]); avg = sum(vc[-30:]) / len(vc[-30:])
                vix = {"symbol": VOL_INDEX[disp], "last": r2(vc[-1]), "avg_30_sessions": r2(avg), "pct_vs_avg": r2((vc[-1] / avg - 1) * 100),
                       "signal": "BELOW_30D_AVG_BOUNCE_BIAS" if vc[-1] < avg * 0.95 else "ABOVE_30D_AVG_EXPANSION" if vc[-1] > avg * 1.05 else "NEUTRAL",
                       "source": "Yahoo daily closes"}
            except Exception as e: vix = {"symbol": VOL_INDEX[disp], "error": str(e)[:100]}
        mny = list(range(-10, 11, 2)); ivs = []
        sexp = [t for t in term][:10]
        for t in sexp:
            e = t["exp"][2:].replace("-", ""); row = []
            for m in mny:
                tgt, want = S * (1 + m / 100.0), ("p" if m < 0 else "c")
                cands = [K for K, d in atm[e].items() if want in d]
                if not cands: row.append(None); continue
                K = min(cands, key=lambda k: abs(k - tgt))
                row.append(r2(atm[e][K][want] * 100) if abs(K / tgt - 1) < 0.02 else None)
            ivs.append(row)
        for t in term: t.pop("_T"); t.pop("_iv")
        snap = {"t": int(time.time()), "spot": r2(S), "call_premium_usd": r2(cprem, 0), "put_premium_usd": r2(pprem, 0),
                "net_diff_usd": r2(cprem - pprem, 0), "call_volume": int(cvol), "put_volume": int(pvol),
                "front_atm_iv": front["atm_iv"] if front else None, "iv_30d_term": r2(iv30), "net_gex_total": r2(net_total, 0)}
        record_flow(disp, snap)
        cl = [{"price": r2(L), "charm": r2(v, 0)} for L, v in zip(levels, cvals) if abs(L / S - 1) <= 0.05]
        return clean({
            "symbol": disp, "chain_symbol": csym, "yahoo_symbol": ysym, "spot": r2(S), "underlying_close": ch.get("close"), "prev_close": ch.get("prev_close"),
            "timestamp": iso(ch["quote_time"]), "timestamp_pt": pt_str(ch["quote_time"]), "fetched_at": iso(ch["fetched_at"]),
            "source": ch["source"], "source_errors": ch.get("source_errors"), "is_live": True,
            "delay_note": "Real exchange data; CBOE CDN quotes are ~15 min delayed during the session. After the close this is the final session snapshot.",
            "regime": "POSITIVE_GAMMA" if net_total >= 0 else "NEGATIVE_GAMMA", "net_gex_total": r2(net_total, 0),
            "zero_gamma_flip": r2(flip), "spot_vs_flip_pct": r2((S / flip - 1) * 100) if flip else None,
            "call_wall": call_wall, "put_wall": put_wall, "top_pos_gex_strikes": top_pos, "top_neg_gex_strikes": top_neg,
            "by_strike": by_strike, "by_strike_bin": step,
            "wall_definition": "call_wall = strike with largest call GEX at/above spot; put_wall = largest put GEX at/below spot (within +/-10%)",
            "gamma_profile": [{"price": r2(L), "net_gex": r2(v, 0)} for L, v in zip(levels, gvals)],
            "gamma_surface": {"strikes": sbins, "expirations": [{"exp": "20%s-%s-%s" % (e[:2], e[2:4], e[4:]), "dte": r2(expT[e] * 365, 2)} for e in exps],
                              "z": z, "units": "net GEX USD per 1% move, per expiration x strike bin"},
            "charm_profile": {"levels": cl, "charm_zero": r2(charm_zero), "units": "dealer $-delta change per day (BS charm x OI x 100 x spot)"},
            "iv_metrics": {"front_exp": front["exp"] if front else None, "front_dte": front["dte"] if front else None,
                           "front_atm_strike": front["strike"] if front else None,
                           "front_atm_call_iv": front["call_iv"] if front else None, "front_atm_put_iv": front["put_iv"] if front else None,
                           "front_atm_iv": front["atm_iv"] if front else None, "iv_30d_term": r2(iv30), "front_vs_30d_ratio": r2(ratio, 3),
                           "hv_30d": r2(hv30 * 100) if hv30 else None, "cboe_iv30_index": ch.get("iv30_index"), "iv_vs_30d_signal": sig,
                           "signal_basis": "front-expiry ATM IV vs 30-DTE ATM IV (variance-interpolated from the live chain); <0.95x bounce bias, >1.05x expansion",
                           "vol_index_vs_30d_avg": vix, "term_structure": term,
                           "iv_surface": {"moneyness_pct": mny, "expirations": [{"exp": t["exp"], "dte": t["dte"]} for t in sexp], "iv": ivs, "units": "OTM IV %"}},
            "net_drift": dict(snap, net_volume=int(cvol - pvol), history=_flow.get(disp, [])[-240:], data_note=DRIFT_NOTE),
            "convention": GEX_CONVENTION, "compute_ms": int((time.time() - t0) * 1000)})
    return cached("gex:" + disp, 60, compute, force)

# ---- pivots / weekly volume profile / 1m order-flow proxy
def volume_profile(bars, nb=50):
    if not bars: return None
    lo, hi = min(b["l"] for b in bars), max(b["h"] for b in bars)
    if hi <= lo: return None
    w = (hi - lo) / nb; hist = [0.0] * nb
    for b in bars:
        i0, i1 = min(nb - 1, int((b["l"] - lo) / w)), min(nb - 1, int((b["h"] - lo) / w))
        share = b["v"] / (i1 - i0 + 1)
        for i in range(i0, i1 + 1): hist[i] += share
    tot = sum(hist)
    if tot <= 0: return None
    p = max(range(nb), key=lambda i: hist[i]); a = bb = p; acc = hist[p]
    while acc < 0.7 * tot and (a > 0 or bb < nb - 1):
        up = hist[bb + 1] if bb < nb - 1 else -1; dn = hist[a - 1] if a > 0 else -1
        if up >= dn: bb += 1; acc += up
        else: a -= 1; acc += dn
    return {"poc": r2(lo + (p + 0.5) * w), "vah": r2(lo + (bb + 1) * w), "val": r2(lo + a * w), "bin_size": r2(w, 4),
            "histogram": [{"price": r2(lo + (i + 0.5) * w), "volume": int(hist[i])} for i in range(nb)], "value_area_pct": 70}

def order_flow(c1, levels, keep=20):
    sigs, cum = [], 0.0
    lv = [(k, v) for k, v in levels.items() if isinstance(v, (int, float))]
    for i, b in enumerate(c1):
        rng = b["h"] - b["l"]
        d = b["v"] * (((b["c"] - b["l"]) - (b["h"] - b["c"])) / rng) if rng > 0 else 0.0
        b["delta"] = int(d); cum += d; b["cum_delta"] = int(cum)
    for i, b in enumerate(c1):
        rng = b["h"] - b["l"]
        if i < 5 or rng <= 0: continue
        prev = c1[max(0, i - 20):i]; avgv = sum(x["v"] for x in prev) / len(prev) if prev else 0
        tol = max(b["c"] * 0.0008, 0.01)
        lw, uw = min(b["o"], b["c"]) - b["l"], b["h"] - max(b["o"], b["c"])
        hv_ = avgv > 0 and b["v"] >= 1.5 * avgv
        p = c1[i - 1]
        for name, L in lv:
            ev = None
            if hv_ and lw >= 0.5 * rng and b["c"] >= b["l"] + 0.6 * rng and b["l"] <= L + tol and b["c"] > L:
                ev = ("TRAPPED_SELLERS", "high-volume down-wick rejection at level")
            elif p["c"] < L and p.get("delta", 0) < 0 and b["c"] > L and b["c"] > p["h"] and b["delta"] > 0:
                ev = ("TRAPPED_SELLERS", "failed breakdown: negative-delta bar below level reclaimed")
            elif hv_ and uw >= 0.5 * rng and b["c"] <= b["h"] - 0.6 * rng and b["h"] >= L - tol and b["c"] < L:
                ev = ("TRAPPED_BUYERS", "high-volume up-wick rejection at level")
            elif p["c"] > L and p.get("delta", 0) > 0 and b["c"] < L and b["c"] < p["l"] and b["delta"] < 0:
                ev = ("TRAPPED_BUYERS", "failed breakout: positive-delta bar above level lost")
            if ev:
                sigs.append({"t": b["t"], "et": b["et"], "type": ev[0], "pattern": ev[1], "level": name, "level_price": r2(L), "price": r2(b["c"]),
                             "volume": b["v"], "delta_proxy": b["delta"]}); break
    return {"label": FLOW_NOTE, "cum_delta_proxy": int(cum), "signals": sigs[-keep:],
            "trapped_sellers": sum(s["type"] == "TRAPPED_SELLERS" for s in sigs), "trapped_buyers": sum(s["type"] == "TRAPPED_BUYERS" for s in sigs),
            "last_signal": sigs[-1] if sigs else None}

def build_levels(sym, extra=None, force=False):
    disp, csym, ysym = resolve_symbol(sym)
    def compute():
        d1r = ychart(ysym, "range=1mo&interval=1d"); daily = ybars(d1r); meta = d1r.get("meta", {})
        state = market_state(meta); is_crypto = ysym.endswith("-USD")
        today = datetime.now(timezone.utc if is_crypto else ET_TZ).strftime("%Y-%m-%d")   # crypto sessions are UTC days
        if not daily: raise RuntimeError("no daily bars")
        if daily[-1]["date"] == today and (state in ("REGULAR", "PRE") or is_crypto) and len(daily) > 1: prior, mode = daily[-2], "today's session"
        else: prior, mode = daily[-1], "next session"
        H, L, C = prior["h"], prior["l"], prior["c"]; P = (H + L + C) / 3
        piv = {"prior_session": prior["date"], "prior_high": r2(H), "prior_low": r2(L), "prior_close": r2(C), "pivot": r2(P),
               "r1": r2(2 * P - L), "s1": r2(2 * P - H), "r2": r2(P + (H - L)), "s2": r2(P - (H - L)), "levels_for": mode, "method": "classic floor pivots"}
        m1 = ybars(ychart(ysym, "range=1d&interval=1m&includePrePost=true"))
        last_date = m1[-1]["date"] if m1 else None
        pm = [b for b in m1 if b["date"] == last_date and b["session"] == "pre"]
        pm_src = "Yahoo 1m pre-market bars"
        if not pm and disp in ("SPX", "XSP"):
            try:
                spy = [b for b in ybars(ychart("SPY", "range=1d&interval=1m&includePrePost=true")) if b["session"] == "pre"]
                spy_close = daily_closes("SPY")[-1]; ratio = C / spy_close if spy_close else None
                if spy and ratio:
                    pm = [{"h": b["h"] * ratio, "l": b["l"] * ratio} for b in spy if b["date"] == spy[-1]["date"]]
                    pm_src = "SPY pre-market x SPX/SPY close ratio (proxy; index has no pre-market prints)"
            except Exception: pass
        if pm:
            ph, pl = max(b["h"] for b in pm), min(b["l"] for b in pm)
            piv.update(premarket_high=r2(ph), premarket_low=r2(pl), premarket_mid=r2((ph + pl) / 2), premarket_date=last_date, premarket_source=pm_src)
        else: piv.update(premarket_high=None, premarket_low=None, premarket_mid=None, premarket_source="no pre-market bars available")
        m5 = [b for b in ybars(ychart(ysym, "range=5d&interval=5m")) if b["session"] == "regular"]
        vp = volume_profile(m5)
        if vp: vp.update(window="last 5 regular sessions (rolling week), 5m bars", sessions=sorted({b["date"] for b in m5}))
        reg = [b for b in m1 if b["date"] == last_date and b["session"] == "regular"]
        c1 = reg if len(reg) >= 30 else [b for b in m1 if b["date"] == last_date]
        keys = {k: piv.get(k) for k in ("pivot", "r1", "s1", "prior_high", "prior_low", "premarket_high", "premarket_low")}
        if vp: keys.update(vah=vp["vah"], val=vp["val"], poc=vp["poc"])
        for k, v in (extra or {}).items():
            if isinstance(v, (int, float)): keys[k] = v
        of = order_flow(c1, keys)
        last_px = meta.get("regularMarketPrice") or (c1[-1]["c"] if c1 else C)
        sess_dates = sorted({b["date"] for b in m5})[-2:]
        return clean({"symbol": disp, "yahoo_symbol": ysym, "price": r2(last_px), "market_state": state, "timestamp": iso(now_utc()),
                      "source": "Yahoo Finance v8 chart (1m incl. pre/post, 5m x 5d, 1d x 1mo; may be delayed)", "is_live": True,
                      "pivots": piv, "weekly_volume_profile": vp,
                      "intraday_candles": {"1m": [{k: b[k] for k in ("t", "et", "o", "h", "l", "c", "v", "delta", "cum_delta", "session")} for b in c1],
                                           "5m": [{k: b[k] for k in ("t", "et", "o", "h", "l", "c", "v")} for b in m5 if b["date"] in sess_dates],
                                           "session_date": last_date},
                      "order_flow_proxy": of, "levels_checked": {k: r2(v) for k, v in keys.items() if v is not None}})
    key = "lv:" + disp + ":" + json.dumps(extra or {}, sort_keys=True)
    return cached(key, 30, compute, force)

# ---- Indicator engine (pure stdlib). Shared by live /api/chart and blind /api/replay/chart. Never raises into callers.
def ema_list(vals, n):
    out, e, k = [], None, 2.0 / (n + 1)
    for v in vals:
        if v is None: out.append(None); continue
        e = v if e is None else e + k * (v - e)
        out.append(e)
    return out

def rsi_wilder(closes, n=14):
    if len(closes) < n + 1: return None
    ch = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    g = sum(max(x, 0) for x in ch[:n]) / n; l = sum(max(-x, 0) for x in ch[:n]) / n
    for x in ch[n:]:
        g = (g * (n - 1) + max(x, 0)) / n; l = (l * (n - 1) + max(-x, 0)) / n
    return 100.0 if l == 0 else 100 - 100 / (1 + g / l)

def macd_series(closes, fast=12, slow=26, sig=9):
    """Per-bar lists (None-padded): line valid from bar slow-1, signal/hist from bar slow+sig-2."""
    n = len(closes)
    if n < slow: return None
    ef, es = ema_list(closes, fast), ema_list(closes, slow)
    line = [ef[i] - es[i] if i >= slow - 1 else None for i in range(n)]
    sg = [None] * (slow - 1) + ema_list(line[slow - 1:], sig)
    for i in range(slow - 1, min(n, slow - 1 + sig - 1)): sg[i] = None   # bounded: short series (first minutes after the open, crypto UTC day) must not IndexError
    hist = [line[i] - sg[i] if line[i] is not None and sg[i] is not None else None for i in range(n)]
    return {"line": line, "signal": sg, "hist": hist}

def macd_latest(m):
    if not m or m["line"][-1] is None: return None
    ln, sg, hs = m["line"][-1], m["signal"][-1], m["hist"][-1]
    state = "ABOVE_ZERO" if ln >= 0 else "BELOW_ZERO"; since = None
    h = m["hist"]
    for k in range(len(h) - 1, max(len(h) - 4, 0), -1):  # cross within the last 3 bars
        if h[k] is None or h[k - 1] is None: break
        if h[k - 1] <= 0 < h[k]: state, since = "BULLISH_CROSS", len(h) - 1 - k; break
        if h[k - 1] >= 0 > h[k]: state, since = "BEARISH_CROSS", len(h) - 1 - k; break
    return {"line": r2(ln, 4), "signal": r2(sg, 4), "hist": r2(hs, 4), "state": state, "bars_since_cross": since,
            "note": "MACD(12,26,9) on closes; cross = histogram sign flip within last 3 bars" + ("" if sg is not None else "; signal needs 34 bars")}

def adx_wilder(bars, n=14):
    m = len(bars)
    if m < 2 * n: return None
    tr, pdm, mdm = [], [], []
    for i in range(1, m):
        h, l, pc = bars[i]["h"], bars[i]["l"], bars[i - 1]["c"]
        up, dn = h - bars[i - 1]["h"], bars[i - 1]["l"] - l
        pdm.append(up if (up > dn and up > 0) else 0.0); mdm.append(dn if (dn > up and dn > 0) else 0.0)
        tr.append(max(h - l, abs(h - pc), abs(l - pc)))
    a, p, q = sum(tr[:n]), sum(pdm[:n]), sum(mdm[:n]); dxs = []; pdi = mdi = 0.0
    for j in range(n - 1, len(tr)):
        if j >= n: a = a - a / n + tr[j]; p = p - p / n + pdm[j]; q = q - q / n + mdm[j]
        pdi = 100 * p / a if a > 0 else 0.0; mdi = 100 * q / a if a > 0 else 0.0
        dxs.append(100 * abs(pdi - mdi) / (pdi + mdi) if (pdi + mdi) > 0 else 0.0)
    if len(dxs) < n: return None
    adx = sum(dxs[:n]) / n
    for d in dxs[n:]: adx = (adx * (n - 1) + d) / n
    ts = "STRONG" if adx >= 25 else "MODERATE" if adx >= 18 else "WEAK"
    return {"adx14": r2(adx, 2), "plus_di": r2(pdi, 2), "minus_di": r2(mdi, 2), "trend_strength": ts,
            "direction": "UP" if pdi > mdi else "DOWN", "note": "Wilder ADX(14); STRONG>=25, MODERATE 18-25, WEAK<18"}

def vwap_series_calc(bars, regular_only=False):
    """Cumulative sum(typical_price*vol)/sum(vol) from bars[0]. Falls back to equal-weight when the instrument reports no volume."""
    use_v = any(b.get("v") for b in bars); cp = cv = 0.0; out = []
    for b in bars:
        if regular_only and b.get("session", "regular") != "regular": out.append(None); continue
        w = (b.get("v") or 0) if use_v else 1
        cp += (b["h"] + b["l"] + b["c"]) / 3 * w; cv += w
        out.append(cp / cv if cv > 0 else None)
    return out, ("volume" if use_v else "time (no volume reported)")

def _ret_pct(a, b): return None if (a in (None, 0) or b is None) else (b / a - 1) * 100

def rs_daily(stock, spy, n):
    """Return stock-minus-SPY return over the last n common trading days. stock/spy: lists of {date,c}."""
    sd = {b["date"]: b["c"] for b in stock}; pd = {b["date"]: b["c"] for b in spy}
    common = sorted(set(sd) & set(pd))
    if len(common) < n + 1: return None
    a, z = common[-n - 1], common[-1]
    s, p = _ret_pct(sd[a], sd[z]), _ret_pct(pd[a], pd[z])
    return None if s is None or p is None else {"stock_pct": r2(s, 3), "spy_pct": r2(p, 3), "rs_pct": r2(s - p, 3), "from": a, "to": z}

def rs_pack(stock_ret, spy_ret, rs20, rs60, basis, thr, spy_last=None, same=False):
    rs = None if (stock_ret is None or spy_ret is None) else stock_ret - spy_ret
    trend = None if rs is None else ("INLINE" if same else "OUTPERFORMING" if rs > thr else "UNDERPERFORMING" if rs < -thr else "INLINE")
    return {"rs_range_pct": r2(rs, 3), "stock_ret_pct": r2(stock_ret, 3), "spy_ret_pct": r2(spy_ret, 3),
            "rs_20d_pct": rs20["rs_pct"] if rs20 else None, "rs_60d_pct": rs60["rs_pct"] if rs60 else None, "rs_ratio_trend": trend,
            "basis": basis, "spy_last_bar": spy_last, "threshold_pct": thr}

def _fof_swings(bars, w, vol_k=1.1, wick_k=0.3):
    n = len(bars); avg_v = sum(b["v"] for b in bars) / n if n else 0; found = []
    for i in range(n):
        b = bars[i]; rng = b["h"] - b["l"]
        if rng <= 0: continue
        lo_w, hi_w = max(0, i - w), min(n, i + w + 1)
        seg = bars[lo_w:hi_w]
        lw, uw = min(b["o"], b["c"]) - b["l"], b["h"] - max(b["o"], b["c"])
        hv_ = avg_v > 0 and b["v"] >= vol_k * avg_v
        if hv_ and b["l"] <= min(x["l"] for x in seg) and lw >= wick_k * rng and b["c"] >= b["l"] + 0.5 * rng:
            found.append(("TRAPPED_SELLERS", b, "SWING_LOW", b["l"], "volume-weighted swing-low absorption (long lower wick, close in upper half)"))
        elif hv_ and b["h"] >= max(x["h"] for x in seg) and uw >= wick_k * rng and b["c"] <= b["l"] + 0.5 * rng:
            found.append(("TRAPPED_BUYERS", b, "SWING_HIGH", b["h"], "volume-weighted swing-high absorption (long upper wick, close in lower half)"))
    return found

def bar_delta_proxy(b):
    """Signed-volume delta proxy for one OHLCV bar (same formula as order_flow): volume x (2*CLV - 1).
    Zero-range bar (h == l): fall back to close-vs-open direction x volume, else close-vs-previous-close x volume."""
    if b.get("delta") is not None: return int(b["delta"])
    v = b.get("v") or 0; rng = b["h"] - b["l"]
    if rng > 0: return int(v * (((b["c"] - b["l"]) - (b["h"] - b["c"])) / rng))
    ref = b.get("o") if b.get("o") is not None else b.get("pc")
    if ref is None or b["c"] == ref: return 0
    return int(v if b["c"] > ref else -v)

def order_flow_view(bars, vp, note):
    """Order-flow proxy that ALWAYS returns a meaningful structure (VA-rejection signals, else swing-absorption fallback)."""
    levels = {k: vp[k] for k in ("vah", "poc", "val")} if vp else {}
    ofb = [dict(b) for b in bars]
    of = order_flow(ofb, levels, keep=400)
    # order_flow annotates the COPIES in ofb; map t -> computed delta so fallback signals read the real value
    dmap = {x["t"]: x.get("delta") for x in ofb}
    def sig_delta(b):
        d = dmap.get(b["t"])
        return int(d) if d is not None else bar_delta_proxy(b)
    lab = {b["t"]: b.get("t_pt") for b in bars}
    def mk(s, typ):
        return {"t": s["t"], "t_pt": lab.get(s["t"]), "type": typ, "price": s["price"], "level": s["level"], "level_price": s["level_price"],
                "pattern": s["pattern"], "volume": s["volume"], "delta_proxy": s["delta_proxy"]}
    ts = [mk(s, "TRAPPED_SELLERS") for s in of["signals"] if s["type"] == "TRAPPED_SELLERS"][-60:]
    tb = [mk(s, "TRAPPED_BUYERS") for s in of["signals"] if s["type"] == "TRAPPED_BUYERS"][-60:]
    method = "value-area rejection at VAH/POC/VAL"
    last = bars[-1]["c"]
    pos = "no value area"
    if vp: pos = "ABOVE_VAH" if last > vp["vah"] else "BELOW_VAL" if last < vp["val"] else "INSIDE_VALUE_AREA"
    if not ts and not tb:
        method = "swing high/low absorption fallback (price %s, so no value-area rejection could trigger)" % pos
        for typ, b, lvl, px, pat in _fof_swings(bars, 2 if len(bars) >= 20 else 1):
            s = {"t": b["t"], "price": r2(b["c"]), "level": lvl, "level_price": r2(px), "pattern": pat, "volume": b["v"], "delta_proxy": sig_delta(b)}
            (ts if typ == "TRAPPED_SELLERS" else tb).append(mk(s, typ))
        if not ts and not tb:
            for typ, b, lvl, px, pat in _fof_swings(bars, 1, 0.8, 0.2):
                s = {"t": b["t"], "price": r2(b["c"]), "level": lvl, "level_price": r2(px), "pattern": "relaxed: " + pat, "volume": b["v"], "delta_proxy": sig_delta(b)}
                (ts if typ == "TRAPPED_SELLERS" else tb).append(mk(s, typ))
            if ts or tb: method += " (relaxed thresholds: short range)"
        ts, tb = ts[-60:], tb[-60:]
        if not ts and not tb: method = "no qualifying VA-rejection or swing-absorption bars in range; see high_volume_bars"
    pos_d = sum(max(b.get("delta", 0), 0) for b in ofb); neg_d = sum(max(-b.get("delta", 0), 0) for b in ofb)
    tot_v = sum(b["v"] for b in bars); up_v = sum(b["v"] for b in bars if b["c"] >= b["o"])
    bp = pos_d / (pos_d + neg_d) * 100 if (pos_d + neg_d) > 0 else None
    hvb = sorted(range(len(ofb)), key=lambda i: -bars[i]["v"])[:3]
    cd = int(of.get("cum_delta_proxy", 0))
    read = "%d trapped-seller / %d trapped-buyer bars (%s); price %s; buying pressure %s (%s); up-volume %s%%; cum delta %s %s" % (
        len(ts), len(tb), method.split(" (")[0], pos, ("%.0f%%" % bp) if bp is not None else "n/a",
        "BUYING" if (bp or 0) >= 55 else "SELLING" if (bp is not None and bp <= 45) else "BALANCED", ("%.0f" % (up_v / tot_v * 100)) if tot_v > 0 else "n/a", "{:+,}".format(cd), "(net buy)" if cd >= 0 else "(net sell)")
    return {"trapped_sellers": ts, "trapped_buyers": tb, "cum_delta": cd, "read": read,
            "up_vol_pct": r2(up_v / tot_v * 100, 1) if tot_v > 0 else None, "buying_pressure": r2(bp, 1),
            "buying_pressure_label": None if bp is None else ("BUYING" if bp >= 55 else "SELLING" if bp <= 45 else "BALANCED"),
            "method": method, "price_vs_value_area": pos,
            "high_volume_bars": [{"t": bars[i]["t"], "t_pt": bars[i].get("t_pt"), "close": r2(bars[i]["c"]), "volume": bars[i]["v"],
                                  "delta_proxy": int(ofb[i].get("delta", 0)), "close_location": r2((bars[i]["c"] - bars[i]["l"]) / (bars[i]["h"] - bars[i]["l"]), 2) if bars[i]["h"] > bars[i]["l"] else None} for i in sorted(hvb)],
            "note": note}

def chart_analytics(bars, vp, note, hist=None, regular_only=False, vwap_kind="anchored"):
    """bars = displayed range; hist = optional longer pre-cutoff daily history used only to warm indicators (replay)."""
    base = hist if (hist and len(hist) > len(bars)) else bars
    closes = [b["c"] for b in base]
    vs, vbasis = vwap_series_calc(bars, regular_only)
    last_v = next((v for v in reversed(vs) if v is not None), None)
    pct = _ret_pct(last_v, bars[-1]["c"]) if last_v else None
    m = macd_series(closes); ml = macd_latest(m)
    mh = None
    if m: mh = [r2(x, 4) for x in m["hist"][-len(bars):]]
    rsi = rsi_wilder(closes)
    return {"vwap": r2(last_v, 4), "anchored_vwap": None if vwap_kind == "session" else r2(last_v, 4), "pct_from_vwap": r2(pct, 3),
            "vwap_type": ("session VWAP (regular session, cumulative from the open)" if vwap_kind == "session" else "range-anchored VWAP (cumulative from the first bar of the selected range)") + "; weight=" + vbasis,
            "vwap_series": [r2(v, 4) for v in vs],
            "rsi14": r2(rsi, 2), "macd": ml, "macd_hist": mh, "adx14": adx_wilder(base),
            "indicator_basis": ("selected-range bars (%d)" % len(bars)) if base is bars else ("pre-cutoff daily history (%d bars) used for warm-up; VWAP/order-flow use the selected range" % len(base)),
            "order_flow_proxy": order_flow_view(bars, vp, note)}

# ---- cached fundamentals (Yahoo quoteSummary v10 -> v8 dividend fallback). Always returns a dict; never raises.
_fund, _fund_lock = {}, threading.Lock()
_ys_cb = {"until": 0.0, "fails": 0}   # circuit breaker for Yahoo quoteSummary (HTTP 429): 15m, 30m, 60m... capped at 1h
_fv_cb = {"until": 0.0, "fails": 0}   # same for Finviz

def _cb_open(cb): return time.time() < cb["until"]
def _cb_fail(cb, base=900):
    cb["fails"] += 1; cb["until"] = time.time() + min(base * (2 ** (cb["fails"] - 1)), 3600)
def _cb_ok(cb): cb["fails"] = 0; cb["until"] = 0.0

def _scale_num(t):
    """'405.15B' -> 4.0515e11, '3.05T', '812.4M', '1,234' -> float; '-' / '' -> None."""
    t = (t or "").strip().replace(",", "").replace("$", "")
    m = re.match(r"^(-?\d+(?:\.\d+)?)\s*([KMBT]?)$", t, re.I)
    if not m: return None
    return float(m.group(1)) * {"": 1, "K": 1e3, "M": 1e6, "B": 1e9, "T": 1e12}[m.group(2).upper()]

def fundamentals_finviz(sym):
    """Finviz snapshot table: Market Cap, P/E (ttm), Forward P/E, EPS. Raises on HTTP error."""
    html = http_get("https://finviz.com/quote.ashx?t=%s" % urllib.parse.quote(sym), timeout=8, accept="text/html")
    if isinstance(html, bytes): html = html.decode("utf-8", "ignore")
    def cell(label):
        m = re.search(r'snapshot-td-label">(?:<a[^>]*>)?%s(?:</a>)?</div></td><td[^>]*><div class="snapshot-td-content">(.*?)</div></td>' % re.escape(label), html, re.S)
        return re.sub(r"<[^>]+>", "", m.group(1)).strip() if m else None
    out = {"market_cap": _scale_num(cell("Market Cap")), "pe_trailing": _scale_num(cell("P/E")), "pe_forward": _scale_num(cell("Forward P/E")), "eps_ttm": _scale_num(cell("EPS (ttm)"))}
    if not any(v is not None for v in out.values()) and "snapshot-td" not in html: raise RuntimeError("finviz page layout/blocked")
    return out

def fundamentals_nasdaq(sym):
    """Nasdaq summary (market cap) + trailing P/E = last price / sum of last 4 reported EPS (Nasdaq earnings-surprise, Zacks basis)."""
    out = {"market_cap": None, "pe_trailing": None, "pe_trailing_note": None}
    s = ((_nasdaq_json("/api/quote/%s/summary?assetclass=stocks" % urllib.parse.quote(sym)) or {}).get("data") or {}).get("summaryData") or {}
    out["market_cap"] = _scale_num((s.get("MarketCap") or {}).get("value"))
    try:
        rows = (((_nasdaq_json("/api/company/%s/earnings-surprise" % urllib.parse.quote(sym)) or {}).get("data") or {}).get("earningsSurpriseTable") or {}).get("rows") or []
        eps = [float(r["eps"]) for r in rows[:4] if r.get("eps") is not None]
        px = get_quote(sym).get("price")
        if len(eps) == 4 and px and sum(eps) > 0:
            out["pe_trailing"] = r2(px / sum(eps), 2); out["pe_trailing_note"] = "price / sum of last 4 reported EPS (Nasdaq/Zacks)"
    except Exception: pass
    return out

def get_fundamentals(ysym):
    ysym = (ysym or "").upper()
    with _fund_lock:
        c = _fund.get(ysym)
        if c and time.time() - c[0] < c[2]: return c[1]
    out = {"market_cap": None, "pe_trailing": None, "pe_forward": None, "dividend_yield_pct": None, "next_earnings_date": None, "source": None, "available": False, "note": None}
    errs = []
    if not ysym.startswith("^") and "=" not in ysym and not ysym.endswith("-USD"):
        try:
            if _cb_open(_ys_cb): raise RuntimeError("quoteSummary skipped: rate-limit backoff active, %ds left" % int(_ys_cb["until"] - time.time()))
            op, crumb = yahoo_session()
            url = "https://query1.finance.yahoo.com/v10/finance/quoteSummary/%s?modules=price,summaryDetail,calendarEvents&crumb=%s" % (urllib.parse.quote(ysym), urllib.parse.quote(crumb))
            res = json.loads(op.open(url, timeout=6).read().decode())["quoteSummary"]["result"][0]
            raw = lambda d, k: ((d or {}).get(k) or {}).get("raw") if isinstance((d or {}).get(k), dict) else None
            out["market_cap"] = raw(res.get("price"), "marketCap") or raw(res.get("summaryDetail"), "marketCap")
            out["pe_trailing"] = r2(raw(res.get("summaryDetail"), "trailingPE"), 2)
            out["pe_forward"] = r2(raw(res.get("summaryDetail"), "forwardPE"), 2)
            dy = raw(res.get("summaryDetail"), "dividendYield"); out["dividend_yield_pct"] = r2(dy * 100, 2) if dy is not None else None
            eds = [e.get("raw") for e in ((res.get("calendarEvents") or {}).get("earnings") or {}).get("earningsDate", []) if isinstance(e, dict) and e.get("raw")]
            if eds:
                today = time.time() - 86400; fut = [e for e in eds if e >= today]
                out["next_earnings_date"] = datetime.fromtimestamp((min(fut) if fut else max(eds)), ET_TZ).strftime("%Y-%m-%d")
            out["source"] = "Yahoo quoteSummary v10"; _cb_ok(_ys_cb)
        except Exception as e:
            if "HTTP Error 429" in str(e): _cb_fail(_ys_cb)
            errs.append("quoteSummary: %s" % str(e)[:80])
        if out["market_cap"] is None or out["pe_trailing"] is None:   # fallbacks: Finviz, then Nasdaq
            srcs = []
            if not _cb_open(_fv_cb):
                try:
                    fv = fundamentals_finviz(ysym); _cb_ok(_fv_cb)
                    for k in ("market_cap", "pe_trailing", "pe_forward"):
                        if out[k] is None and fv.get(k) is not None: out[k] = fv[k]
                    srcs.append("Finviz")
                except Exception as e:
                    if "HTTP Error 429" in str(e): _cb_fail(_fv_cb)
                    errs.append("finviz: %s" % str(e)[:60])
            if out["market_cap"] is None or out["pe_trailing"] is None:
                try:
                    nq = fundamentals_nasdaq(ysym)
                    for k in ("market_cap", "pe_trailing"):
                        if out[k] is None and nq.get(k) is not None: out[k] = nq[k]
                    if nq.get("market_cap") is not None or nq.get("pe_trailing") is not None: srcs.append("Nasdaq")
                except Exception as e: errs.append("nasdaq: %s" % str(e)[:60])
            if srcs: out["source"] = ((out["source"] + " + ") if out["source"] else "") + " + ".join(srcs) + " (fallback)"
        if out["dividend_yield_pct"] is None:
            try:
                res = ychart(ysym, "range=1y&interval=1d&events=div")
                divs = [d.get("amount", 0) for d in ((res.get("events") or {}).get("dividends") or {}).values()]
                px = res.get("meta", {}).get("regularMarketPrice")
                if divs and px: out["dividend_yield_pct"] = r2(sum(divs) / px * 100, 2); out["source"] = out["source"] or "Yahoo v8 chart dividends (trailing 12m / price)"
            except Exception as e: errs.append("v8 div: %s" % str(e)[:60])
    out["available"] = any(out[k] is not None for k in ("market_cap", "pe_trailing", "pe_forward", "dividend_yield_pct", "next_earnings_date"))
    if errs and not (out["market_cap"] and out["pe_trailing"]): out["note"] = "partial/unavailable: " + "; ".join(errs)
    with _fund_lock: _fund[ysym] = (time.time(), out, 6 * 3600 if (out["market_cap"] or out["next_earnings_date"]) else 900)
    return out

# ---- Live macro rate (^TNX), dividend yield q, estimated next earnings, live Black-Scholes options proxy (Dec 11 2026 upgrade)
TNX_FALLBACK_R = 0.043
_tnx, _tnx_lock = {}, threading.Lock()
def get_tnx(ttl=1800):
    """Live CBOE 10-year Treasury yield (^TNX) from Yahoo v8 chart. Yahoo quotes ^TNX in percent (e.g. 4.883 = 4.883%),
    so r = yield/100. Sanity-guarded to 0.1%-20%. Cached 30 min; on failure serves the last good value, else 4.3% fallback."""
    with _tnx_lock:
        c = _tnx.get("v")
        if c and time.time() - c[0] < (ttl if c[1]["source"] != "fallback" else 300): return dict(c[1])
    out = None
    try:
        m = ychart("^TNX", "range=5d&interval=1d").get("meta", {})
        px = m.get("regularMarketPrice")
        if isinstance(px, (int, float)) and px > 0:
            pct = px / 10.0 if px > 20 else px   # defensive: legacy ^TNX*10 convention would read ~48
            if 0.1 <= pct <= 20:
                t = m.get("regularMarketTime")
                out = {"tnx_10y_yield_pct": r2(pct, 3), "risk_free_rate_r": round(pct / 100.0, 6), "source": "Yahoo Finance ^TNX (live, may be delayed)",
                       "quote_time_utc": iso(datetime.fromtimestamp(t, timezone.utc)) if t else None, "fallback": False}
    except Exception as e:
        out = None
    if out is None:
        with _tnx_lock: prev = (_tnx.get("v") or (None, None))[1]
        if prev and not prev.get("fallback"):
            out = dict(prev, source=prev["source"].split(" - ")[0] + " - stale (refresh failed)", stale=True)
        else:
            out = {"tnx_10y_yield_pct": TNX_FALLBACK_R * 100, "risk_free_rate_r": TNX_FALLBACK_R, "source": "fallback", "quote_time_utc": None, "fallback": True}
    out["fetched_at"] = iso(now_utc())
    with _tnx_lock: _tnx["v"] = (time.time(), out)
    return dict(out)

_earn_cache, _earn_lock = {}, threading.Lock()
NASDAQ_HDR_UA = BROWSER_UA
def _nasdaq_json(path, timeout=8):
    req = urllib.request.Request("https://api.nasdaq.com" + path, headers={"User-Agent": NASDAQ_HDR_UA, "Accept": "application/json, text/plain, */*",
                                 "Origin": "https://www.nasdaq.com", "Referer": "https://www.nasdaq.com/"})
    return json.loads(urllib.request.urlopen(req, timeout=timeout).read().decode())

def nasdaq_earnings_estimate(sym):
    """Estimated next earnings date from Nasdaq (Zacks algorithmic estimate when published; otherwise projected from the
    company's own past report dates: same quarter last year + 364 days, rolled forward by ~91 days if already past)."""
    sym = sym.upper().replace(".", "-")
    today = datetime.now(ET_TZ).date()
    try:
        d = (_nasdaq_json("/api/analyst/%s/earnings-date" % urllib.parse.quote(sym)) or {}).get("data") or {}
        txt = " ".join(str(d.get(k) or "") for k in ("announcement", "reportText"))
        m = re.search(r"(?:estimated to report earnings on|Earnings announcement\*? for %s:)\s*([A-Z][a-z]{2} \d{1,2}, \d{4}|\d{2}/\d{2}/\d{4})" % re.escape(sym), txt)
        if m:
            raw = m.group(1)
            dt = datetime.strptime(raw, "%m/%d/%Y" if "/" in raw else "%b %d, %Y").date()
            if dt >= today - timedelta(days=1):
                est = "estimated" in txt.lower()
                return {"date": dt.isoformat(), "basis": "Nasdaq/Zacks %s earnings date" % ("algorithm-estimated" if est else "announced"), "estimated": est}
    except Exception: pass
    try:
        d = (_nasdaq_json("/api/company/%s/earnings-surprise" % urllib.parse.quote(sym)) or {}).get("data") or {}
        reps = []
        for row in ((d.get("earningsSurpriseTable") or {}).get("rows") or []):
            try: reps.append(datetime.strptime(row["dateReported"], "%m/%d/%Y").date())
            except Exception: pass
        reps = sorted(set(reps))
        if reps:
            last = reps[-1]
            prior = [x for x in reps if 300 <= (last - x).days <= 430]
            if prior:
                cand = prior[-1] + timedelta(days=364)
            else:   # < ~1y of history: step forward one quarter from the last report
                gaps = sorted((reps[i] - reps[i - 1]).days for i in range(1, len(reps)))
                cand = last + timedelta(days=gaps[len(gaps) // 2] if gaps else 91)
            while cand < today: cand += timedelta(days=91)
            return {"date": cand.isoformat(), "basis": "projected from past Nasdaq report dates (last reported %s)" % last.isoformat(), "estimated": True}
    except Exception: pass
    return None

def enrich_fundamentals(ysym, fund):
    """Add dividend_yield_q, est_next_earnings_date, days_to_next_earnings. Never raises."""
    f = dict(fund or {})
    try:
        dy = f.get("dividend_yield_pct")
        equity_like = not (ysym.startswith("^") or "=" in ysym or ysym.endswith("-USD"))
        if dy is None and equity_like and f.get("source"): dy = 0.0   # dividend history fetched, no payouts -> non-payer
        f["dividend_yield_pct"] = dy
        f["dividend_yield_q"] = round(dy / 100.0, 6) if isinstance(dy, (int, float)) else (0.0 if equity_like else None)
        nd = f.get("next_earnings_date"); basis = "Yahoo quoteSummary calendarEvents" if nd else None; est = None
        today = datetime.now(ET_TZ).date()
        if nd and nd < (today - timedelta(days=1)).isoformat(): nd = None; basis = None
        if not nd and equity_like and re.match(r"^[A-Z][A-Z.\-]{0,9}$", ysym):
            with _earn_lock: c = _earn_cache.get(ysym)
            if c and time.time() - c[0] < (12 * 3600 if c[1] else 1800): e = c[1]
            else:
                e = nasdaq_earnings_estimate(ysym)
                with _earn_lock: _earn_cache[ysym] = (time.time(), e)
            if e: nd, basis, est = e["date"], e["basis"], e["estimated"]
        f["est_next_earnings_date"] = nd
        f["next_earnings_date"] = f.get("next_earnings_date") or nd
        f["next_earnings_basis"] = basis
        f["next_earnings_is_estimate"] = est if est is not None else (False if nd else None)
        f["days_to_next_earnings"] = (datetime.strptime(nd, "%Y-%m-%d").date() - today).days if nd else None
    except Exception as e:
        f.setdefault("est_next_earnings_date", None); f["earnings_note"] = str(e)[:100]
    return f

def _bs_q(S, K, T, r, q, sig, kind):
    """Black-Scholes-Merton with continuous dividend yield q. Returns (price, delta)."""
    N = lambda x: 0.5 * (1 + math.erf(x / SQRT2))
    if T <= 0 or sig <= 0: 
        intr = max(S - K, 0) if kind == "call" else max(K - S, 0); return intr, (1.0 if S > K else 0.0) if kind == "call" else (-1.0 if S < K else 0.0)
    sT = sig * math.sqrt(T); d1 = (math.log(S / K) + (r - q + 0.5 * sig * sig) * T) / sT; d2 = d1 - sT
    if kind == "call": return S * math.exp(-q * T) * N(d1) - K * math.exp(-r * T) * N(d2), math.exp(-q * T) * N(d1)
    return K * math.exp(-r * T) * N(-d2) - S * math.exp(-q * T) * N(-d1), math.exp(-q * T) * (N(d1) - 1)

def _strike_step(px): return 0.5 if px < 25 else 1.0 if px < 50 else 2.5 if px < 200 else 5.0

def live_options_proxy(ysym, fund=None):
    """Live Black-Scholes options proxy (HV-based sigma) using live ^TNX r and the stock's dividend yield q. Cached 5 min."""
    def compute():
        bars = daily_bars_cached(ysym)
        closes = [b["c"] for b in bars if b.get("c")]
        if len(closes) < 62: return {"available": False, "note": "insufficient daily history for HV-based proxy"}
        S = closes[-1]
        rets = [math.log(closes[i] / closes[i - 1]) for i in range(1, len(closes)) if closes[i - 1] > 0]
        def ann(x):
            mu = sum(x) / len(x); return math.sqrt(sum((v - mu) ** 2 for v in x) / (len(x) - 1)) * math.sqrt(252)
        hv20, hv60 = ann(rets[-20:]), ann(rets[-60:])
        sig = (hv20 + hv60) / 2
        tnx = get_tnx(); r = tnx["risk_free_rate_r"]
        qp = (fund or {}).get("dividend_yield_q"); q = qp if isinstance(qp, (int, float)) else 0.0
        st = _strike_step(S)
        atm = round(round(S / st) * st, 2)
        out = {"available": True, "label": "Live Black-Scholes proxy from realized vol (HV20/HV60 avg); r = live ^TNX, q = dividend yield",
               "spot": r2(S), "spot_basis": "latest daily close %s" % bars[-1]["date"], "proxy_sigma_pct": r2(sig * 100), "hv20_pct": r2(hv20 * 100), "hv60_pct": r2(hv60 * 100),
               "risk_free_rate_r": r, "tnx_10y_yield_pct": tnx["tnx_10y_yield_pct"], "risk_free_source": tnx["source"],
               "dividend_yield_q": q, "dividend_yield_pct": r2(q * 100, 2), "strike_step": st, "contract_multiplier": 100,
               "model": "Black-Scholes-Merton: call = S*e^(-qT)*N(d1) - K*e^(-rT)*N(d2); put = K*e^(-rT)*N(-d2) - S*e^(-qT)*N(-d1); d1 = (ln(S/K) + (r - q + 0.5*sigma^2)*T)/(sigma*sqrt(T))"}
        for dte in (30, 45, 60, 90, 180):
            T = dte / 365.0; suf = "" if dte == 30 else "_%dd" % dte
            def leg(K, kind):
                p, d = _bs_q(S, K, T, r, q, sig, kind); return {"strike": K, "price": r2(p), "delta": r2(d, 3), "premium_pct_of_spot": r2(p / S * 100)}
            em = S * sig * math.sqrt(T)
            ks = [round(atm + i * st, 2) for i in range(-int(3.5 * em / st) - 1, int(3.5 * em / st) + 2) if atm + i * st > 0]
            calls = [k for k in ks if k > atm] or [round(atm + st, 2)]; puts = [k for k in ks if k < atm] or [round(atm - st, 2)]
            k30c = min(calls, key=lambda k: abs(_bs_q(S, k, T, r, q, sig, "call")[1] - 0.30))
            k30p = min(puts, key=lambda k: abs(_bs_q(S, k, T, r, q, sig, "put")[1] + 0.30))
            width = max(st, round(st * 1) if dte < 180 else 2 * st)
            if dte >= 180: width = max(width, round(2 * st, 2))
            cl, cs = leg(atm, "call"), leg(round(atm + width, 2), "call")
            pl, ps = leg(atm, "put"), leg(round(atm - width, 2), "put")
            cd, pd_ = round(cl["price"] - cs["price"], 2), round(pl["price"] - ps["price"], 2)
            out["atm_call" + suf] = cl; out["atm_put" + suf] = pl
            out["delta_30_call" + suf] = leg(k30c, "call"); out["delta_30_put" + suf] = leg(k30p, "put")
            out["call_debit_spread" + suf] = {"long_strike": atm, "short_strike": round(atm + width, 2), "debit": cd, "max_profit": round(width - cd, 2), "breakeven": round(atm + cd, 2)}
            out["put_debit_spread" + suf] = {"long_strike": atm, "short_strike": round(atm - width, 2), "debit": pd_, "max_profit": round(width - pd_, 2), "breakeven": round(atm - pd_, 2)}
            out["implied_expected_move" + (suf or "_30d")] = {"one_sd_dollars": r2(em), "one_sd_pct": r2(em / S * 100), "lower": r2(max(0.0, S - em)), "upper": r2(S + em)}
        out["dte"] = 30; out["dte_alts"] = [45, 60, 90, 180]
        out["note"] = "Rough guide from realized volatility, not a live option quote; real IV (esp. around earnings) can differ materially."
        return out
    try: return cached("optproxy:%s" % ysym, 300, compute)
    except Exception as e: return {"available": False, "note": "%s: %s" % (type(e).__name__, str(e)[:100])}

def live_snapshot_extras(sym, fund):
    """Macro/rate + enriched fundamentals + live options proxy for live quote/chart payloads."""
    tnx = get_tnx(); f = enrich_fundamentals(sym, fund)
    ex = {"tnx_10y_yield_pct": tnx["tnx_10y_yield_pct"], "risk_free_rate_r": tnx["risk_free_rate_r"], "tnx": tnx,
          "dividend_yield_pct": f.get("dividend_yield_pct"), "dividend_yield_q": f.get("dividend_yield_q"),
          "est_next_earnings_date": f.get("est_next_earnings_date"), "days_to_next_earnings": f.get("days_to_next_earnings"),
          "fundamentals": f}
    if not (sym.startswith("^") or "=" in sym or sym.endswith("-USD")):
        ex["options_proxy"] = live_options_proxy(sym, f)
    return ex

def daily_bars_cached(ysym):
    return cached("dbars:" + ysym, 600, lambda: ybars(ychart(ysym, "range=1y&interval=1d")))

def live_rs(ysym, rng, bars, q):
    """Relative strength vs SPY for live charts; SPY bars fetched with the same range/interval and aligned by timestamp (latest SPY bar at-or-before each stock bar)."""
    if ysym in ("SPY",) or not bars: return rs_pack(0.0, 0.0, {"rs_pct": 0.0}, {"rs_pct": 0.0}, "SPY vs itself", 0.0, same=True) if ysym == "SPY" else None
    import bisect
    q_spy = "range=5d&interval=5m&includePrePost=true" if rng == "1d" else q
    spy = cached("chart_spy:%s" % rng, 20 if rng in ("1d", "1w") else 120, lambda: ybars(ychart("SPY", q_spy)))
    if rng == "1d": spy = [b for b in spy if b["date"] == bars[-1]["date"]] or spy
    if not spy: return None
    ts = [b["t"] for b in spy]
    def at(t):
        i = bisect.bisect_right(ts, t) - 1; return spy[max(i, 0)]
    s0, p0 = bars[0]["o"], at(bars[0]["t"])["o"]
    s1, p1 = bars[-1]["c"], at(bars[-1]["t"])["c"]
    d_s, d_p = daily_bars_cached(ysym), daily_bars_cached("SPY")
    return rs_pack(_ret_pct(s0, s1), _ret_pct(p0, p1), rs_daily(d_s, d_p, 20), rs_daily(d_s, d_p, 60),
                   "first bar open -> last close, SPY aligned by timestamp", 0.3 if rng == "1d" else 1.0, spy_last=spy[-1].get("date"))


# ---- Robinhood-style range charts: /api/chart?symbol=&range=1d|1w|1m|3m|1y|5y
CHART_RANGES = {"1d": ("range=1d&interval=5m&includePrePost=true", "5m", 10), "1w": ("range=5d&interval=15m", "15m", 60),
                "1m": ("range=1mo&interval=1h", "1h", 60), "3m": ("range=3mo&interval=1d", "1d", 300),
                "1y": ("range=1y&interval=1d", "1d", 300), "5y": ("range=5y&interval=1wk", "1wk", 300)}
CHART_NOTE = "OHLCV range proxy (non-tick)"

def _chart_bars(res, daily=False):
    bars = ybars(res)
    crypto_daily = daily and ((res.get("meta") or {}).get("instrumentType") == "CRYPTOCURRENCY" or str((res.get("meta") or {}).get("symbol", "")).endswith("-USD"))
    for b in bars:
        dt = datetime.fromtimestamp(b["t"], timezone.utc)
        b["t_pt"] = dt.strftime("%b %d, %Y") if crypto_daily else to_pt(dt).strftime("%b %d, %Y" if daily else "%b %d %I:%M %p %Z")
    return bars

def _vp_any(bars):
    vp = volume_profile(bars)
    basis = "volume"
    if not vp:
        vp = volume_profile([dict(b, v=1) for b in bars]); basis = "time-at-price (instrument reports no volume)"
    if not vp: return None
    return {"poc": vp["poc"], "vah": vp["vah"], "val": vp["val"], "bin_size": vp["bin_size"], "value_area_pct": 70, "basis": basis,
            "bins": vp["histogram"]}

def build_chart(sym, rng, force=False):
    disp, csym, ysym = resolve_symbol(sym)
    ttl = CHART_RANGES[rng][2]
    def compute():
        q, interval, _ = CHART_RANGES[rng]; daily = rng in ("3m", "1y", "5y")
        res = ychart(ysym, q); bars = _chart_bars(res, daily); meta = res.get("meta", {}); prev_close = None; note = None
        if rng == "1d":
            if bars:
                last = bars[-1]["date"]; bars = [b for b in bars if b["date"] == last]
            if not bars:
                res2 = ychart(ysym, "range=5d&interval=5m&includePrePost=true"); allb = _chart_bars(res2)
                if allb:
                    last = allb[-1]["date"]; bars = [b for b in allb if b["date"] == last]
                    prior = [b for b in allb if b["date"] != last and b["session"] == "regular"]
                    prev_close = prior[-1]["c"] if prior else None; meta = res2.get("meta", meta); note = "range=5d sliced to latest session"
            if not bars:
                res3 = ychart(ysym, "range=1d&interval=1m&includePrePost=true"); bars = _chart_bars(res3); interval = "1m"; note = "1m fallback"
                meta = res3.get("meta", meta)
            if prev_close is None: prev_close = meta.get("chartPreviousClose") or meta.get("previousClose")
        elif rng == "1m" and len(bars) < 20:
            res = ychart(ysym, "range=1mo&interval=1d"); bars = _chart_bars(res, True); interval = "1d"; note = "hourly bars sparse; using daily"
        if not bars: raise RuntimeError("no chart data for " + ysym)
        if prev_close is None:
            try: prev_close = get_quote(ysym).get("prev_close")
            except Exception: prev_close = None
        start = prev_close if (rng == "1d" and prev_close) else bars[0]["o"]
        end = bars[-1]["c"]; mstate = market_state(meta); rmp = meta.get("regularMarketPrice"); ah = {}
        if rng == "1d" and mstate in ("CLOSED", "POST", "PRE") and meta.get("instrumentType") in ("EQUITY", "ETF") and isinstance(rmp, (int, float)) and rmp > 0:
            # headline = REGULAR close vs previous close; the last extended-hours bar goes in separate after_hours_* fields
            if mstate == "PRE" and prev_close and abs(prev_close - rmp) < 1e-6:   # chart prev-close is already the last regular close -> use the session before it
                try:
                    pc2 = get_quote(ysym).get("prev_close")
                    if pc2: start = prev_close = pc2
                except Exception: pass
            end = rmp
            lb = bars[-1]
            if lb.get("session") in ("post", "pre") and abs(lb["c"] - rmp) > 1e-9:
                ah = {"after_hours_price": r2(lb["c"], 4), "after_hours_change": r2(lb["c"] - rmp, 4), "after_hours_change_pct": r2((lb["c"] - rmp) / rmp * 100, 3),
                      "after_hours_label": "Pre-market" if lb["session"] == "pre" else "After hours", "after_hours_time": lb.get("t_pt")}
        chg = end - start
        vp = _vp_any(bars)
        equity = meta.get("instrumentType") in ("EQUITY", "ETF")
        out = {"symbol": disp, "yahoo_symbol": ysym, "range": rng, "interval": interval, "currency": meta.get("currency"),
               "regular_market_price": meta.get("regularMarketPrice"), "previous_close": r2(prev_close, 4),
               "period_start_price": r2(start, 4), "period_end_price": r2(end, 4), "period_change": r2(chg, 4),
               "period_change_pct": r2(chg / start * 100, 3) if start else None,
               "high": r2(max(b["h"] for b in bars), 4), "low": r2(min(b["l"] for b in bars), 4),
               "market_state": mstate, "timestamp": iso(now_utc()), "bar_count": len(bars),
               "bars": [{"t": b["t"], "t_pt": b["t_pt"], "o": r2(b["o"], 4), "h": r2(b["h"], 4), "l": r2(b["l"], 4), "c": r2(b["c"], 4), "v": b["v"]} for b in bars],
               "volume_profile": vp,
               "source": "Yahoo Finance v8 chart (may be delayed)", "is_live": True}
        out["regular_close"] = r2(rmp, 4) if ah else None
        out["after_hours_price"] = out["after_hours_change"] = out["after_hours_change_pct"] = None
        out.update(ah)
        try:
            ana = chart_analytics(bars, vp, CHART_NOTE, regular_only=(rng == "1d" and equity), vwap_kind="session" if rng == "1d" else "anchored")
            if rng == "1d":
                for ob, v in zip(out["bars"], ana["vwap_series"]): ob["vwap"] = v
            out.update(ana)
        except Exception as e:
            log_event("error", "chart_analytics %s %s: %s: %s" % (disp, rng, type(e).__name__, str(e)[:120]))
            out["order_flow_proxy"] = {"trapped_sellers": [], "trapped_buyers": [], "cum_delta": 0, "note": CHART_NOTE}
        try: out["rel_strength_vs_spy"] = live_rs(ysym, rng, bars, q)
        except Exception as e: out["rel_strength_vs_spy"] = None; out["rel_strength_error"] = str(e)[:100]
        try: fund = get_fundamentals(ysym)
        except Exception as e: fund = {"available": False, "note": str(e)[:100]}
        try: out.update(live_snapshot_extras(ysym, fund))
        except Exception as e: out["fundamentals"] = fund; out["extras_error"] = str(e)[:100]
        if note: out["note"] = note
        return clean(out)
    return cached("chart:%s:%s" % (disp, rng), ttl, compute, force)

def build_sectors(force=False):
    def compute():
        syms = list(SECTORS) + ["SPY", "QQQ"]
        def one(s):
            try: return get_quote(s, ttl=5)
            except Exception as e: return {"symbol": s, "error": str(e)[:100]}
        with ThreadPoolExecutor(max_workers=8) as ex: qs = dict(zip(syms, ex.map(one, syms)))
        rows = [{"symbol": s, "name": SECTORS[s], "price": qs[s].get("price"), "change_pct": qs[s].get("change_pct"),
                 "market_state": qs[s].get("market_state"), "error": qs[s].get("error")} for s in SECTORS]
        ok = [r for r in rows if r["change_pct"] is not None]
        spy, qqq = qs["SPY"].get("change_pct"), qs["QQQ"].get("change_pct")
        rel = lambda s: r2(next((r["change_pct"] for r in rows if r["symbol"] == s), None) - spy) if spy is not None and next((r["change_pct"] for r in rows if r["symbol"] == s), None) is not None else None
        srt = sorted(ok, key=lambda r: r["change_pct"], reverse=True)
        up = sum(r["change_pct"] > 0 for r in ok)
        return clean({"timestamp": iso(now_utc()), "source": "Yahoo Finance chart API (may be delayed)", "is_live": True, "sectors": rows,
                      "benchmarks": {"SPY": spy, "QQQ": qqq},
                      "breadth": {"up": up, "down": sum(r["change_pct"] < 0 for r in ok), "total": len(ok),
                                  "avg_change_pct": r2(sum(r["change_pct"] for r in ok) / len(ok), 3) if ok else None,
                                  "leaders": [r["symbol"] for r in srt[:3]], "laggards": [r["symbol"] for r in srt[-3:]],
                                  "xlc_vs_spy": rel("XLC"), "xlk_vs_spy": rel("XLK"),
                                  "risk_on_tech_comm": bool(ok) and all((next((r["change_pct"] for r in ok if r["symbol"] == s), -1) or -1) > 0 for s in ("XLC", "XLK"))}})
    return cached("sectors", 30, compute, force)

# ---- next-day plan (video's 6-step workflow)
def f2(x): return "n/a" if x is None else ("{:,.2f}".format(x))
def money_bn(x):
    if x is None: return "n/a"
    a = abs(x); s = "-" if x < 0 else "+"
    return s + ("$%.2fB" % (a / 1e9) if a >= 1e9 else "$%.1fM" % (a / 1e6))

def build_plan(sym, sectors, force=False):
    g = build_gex(sym, force)
    lv = build_levels(sym, {"call_wall": g.get("call_wall"), "put_wall": g.get("put_wall"), "zero_gamma_flip": g.get("zero_gamma_flip"),
                            **{"pos_gex_%d" % (i + 1): t["strike"] for i, t in enumerate(g.get("top_pos_gex_strikes", [])[:3])}}, force)
    S, px = g["spot"], lv["price"] or g["spot"]
    pv, vp, iv, br = lv["pivots"], lv.get("weekly_volume_profile") or {}, g["iv_metrics"], sectors.get("breadth", {})
    flip, cw, pw, P = g.get("zero_gamma_flip"), g.get("call_wall"), g.get("put_wall"), pv.get("pivot")
    vah, val, poc = vp.get("vah"), vp.get("val"), vp.get("poc")
    near_vah = vah if vah and P and P < vah <= P * 1.006 else None   # VAH only part of the trigger when it sits just above the pivot
    near_val = val if val and P and P * 0.994 <= val < P else None
    pos_strikes = sorted([r["strike"] for r in g["by_strike"] if (r["net_gex"] or 0) > 0], key=float)
    neg_strikes = sorted([r["strike"] for r in g["by_strike"] if (r["net_gex"] or 0) < 0], key=float)
    mxp = max([r["net_gex"] or 0 for r in g["by_strike"]] + [0]); mxn = min([r["net_gex"] or 0 for r in g["by_strike"]] + [0])
    ref_up = max(x for x in (P, px) if x is not None)
    up_t = sorted([r["strike"] for r in g["by_strike"] if (r["net_gex"] or 0) > 0.10 * mxp and r["strike"] > ref_up * 1.0005])
    t1 = up_t[0] if up_t else (cw if cw and cw > ref_up else pv.get("r1"))
    t2 = cw if cw and t1 and cw > t1 else pv.get("r1") if pv.get("r1") and t1 and pv["r1"] > t1 else None
    ref_dn = min(x for x in (P, px) if x is not None)
    dn_t = sorted([r["strike"] for r in g["by_strike"] if (r["net_gex"] or 0) < 0.10 * mxn and r["strike"] < ref_dn * 0.9995], reverse=True)
    d1 = dn_t[0] if dn_t else (pw if pw and pw < ref_dn else pv.get("s1"))
    d2 = pw if pw and d1 and pw < d1 else pv.get("s1") if pv.get("s1") and d1 and pv["s1"] < d1 else None
    score, why = 0, []
    pos = g["regime"] == "POSITIVE_GAMMA"
    if pos and (flip is None or S > flip): score += 1; why.append("+1 positive gamma above flip")
    elif not pos: score -= 1; why.append("-1 negative gamma")
    s3 = iv.get("iv_vs_30d_signal")
    if s3 == "BELOW_30D_AVG_BOUNCE_BIAS": score += 1; why.append("+1 front IV below 30d")
    elif s3 == "ABOVE_30D_AVG_EXPANSION": score -= 1; why.append("-1 front IV above 30d")
    if P: score += 1 if px > P else -1; why.append(("+1" if px > P else "-1") + " price vs pivot")
    if vah and px > vah: score += 1; why.append("+1 above weekly VAH")
    elif val and px < val: score -= 1; why.append("-1 below weekly VAL")
    if br.get("total"):
        if br["up"] >= 7 and br.get("risk_on_tech_comm"): score += 1; why.append("+1 broad breadth with XLC/XLK up")
        elif br["up"] <= 4: score -= 1; why.append("-1 weak breadth")
    bias = "BULLISH_LEAN" if score >= 2 else "BEARISH_LEAN" if score <= -2 else "NEUTRAL / TWO-WAY"
    sec = {r["symbol"]: r["change_pct"] for r in sectors.get("sectors", [])}
    of = lv["order_flow_proxy"]; ls = of.get("last_signal")
    steps = [
        {"step": 1, "title": "Gamma Regime & Zero-Gamma Flip",
         "text": "%s is in %s (net GEX %s per 1%% move). Zero-gamma flip %s; spot %s is %s it. %s" % (
             g["symbol"], "POSITIVE gamma" if pos else "NEGATIVE gamma", money_bn(g["net_gex_total"]), f2(flip), f2(S),
             "n/a vs" if flip is None else ("above" if S > flip else "below"),
             "Dealers hedge against moves: expect mean reversion / pinning toward big strikes." if pos else "Dealer hedging amplifies moves: expect wider ranges and trend days; respect stops.")},
        {"step": 2, "title": "Call Wall Magnet & Put Wall Support",
         "text": "Call wall (magnet / resistance) %s; put wall (support) %s. Largest positive-GEX strikes: %s. Largest negative-GEX strikes: %s." % (
             f2(cw), f2(pw), ", ".join(f2(t["strike"]) for t in g["top_pos_gex_strikes"][:4]) or "none", ", ".join(f2(t["strike"]) for t in g["top_neg_gex_strikes"][:4]) or "none")},
        {"step": 3, "title": "Front/0DTE ATM IV vs 30-Day",
         "text": "Front expiry %s (%s DTE) ATM IV %s%% vs 30-DTE ATM IV %s%% (ratio %s) -> %s. 30d realized vol %s%%.%s" % (
             iv.get("front_exp"), f2(iv.get("front_dte")), f2(iv.get("front_atm_iv")), f2(iv.get("iv_30d_term")), iv.get("front_vs_30d_ratio"), s3,
             f2(iv.get("hv_30d")), (" %s %s vs 30-session avg %s." % ((iv.get("vol_index_vs_30d_avg") or {}).get("symbol"), f2((iv.get("vol_index_vs_30d_avg") or {}).get("last")), f2((iv.get("vol_index_vs_30d_avg") or {}).get("avg_30_sessions")))) if (iv.get("vol_index_vs_30d_avg") or {}).get("last") else "")},
        {"step": 4, "title": "Pivot + Weekly VAH / POC / VAL",
         "text": "Pivot %s (R1 %s / S1 %s; prior H %s L %s C %s from %s). Pre-market H/L %s / %s. Weekly VAH %s, POC %s, VAL %s. Last price %s is %s pivot and %s." % (
             f2(P), f2(pv.get("r1")), f2(pv.get("s1")), f2(pv.get("prior_high")), f2(pv.get("prior_low")), f2(pv.get("prior_close")), pv.get("prior_session"),
             f2(pv.get("premarket_high")), f2(pv.get("premarket_low")), f2(vah), f2(poc), f2(val), f2(px), "above" if P and px > P else "below",
             "above the value area" if vah and px > vah else "below the value area" if val and px < val else "inside the value area")},
        {"step": 5, "title": "Sector Breadth",
         "text": "%s/%s SPDR sectors up (avg %s%%). XLC %s%% (%s vs SPY), XLK %s%% (%s vs SPY). Leaders %s; laggards %s." % (
             br.get("up"), br.get("total"), br.get("avg_change_pct"), sec.get("XLC"), br.get("xlc_vs_spy"), sec.get("XLK"), br.get("xlk_vs_spy"),
             ", ".join(br.get("leaders") or []), ", ".join(br.get("laggards") or []))},
        {"step": 6, "title": "Trigger & Target Checklist",
         "text": "LONG: reclaim/hold pivot %s%s and confirm with a trapped-seller signal (1m proxy) -> target %s%s. SHORT/defense: acceptance below pivot %s%s -> downside targets %s%s (negative-gamma pocket / put wall). Invalidate longs on a 5m close back below %s. Last 1m proxy signal: %s." % (
             f2(P), (" + weekly VAH %s" % f2(near_vah)) if near_vah else "", f2(t1), (" then %s" % f2(t2)) if t2 else "",
             f2(P), (" and weekly VAL %s" % f2(near_val)) if near_val else "", f2(d1), (" then %s" % f2(d2)) if d2 else "",
             f2(P), ("%s at %s (%s %s, %s ET)" % (ls["type"], f2(ls["price"]), ls["level"], f2(ls["level_price"]), ls["et"])) if ls else "none")}]
    txt = "NEXT-DAY PLAN: %s  (bias %s, score %+d; generated %s)\n" % (g["symbol"], bias, score, pt_str(now_utc())) + \
          "\n".join("%d) %s: %s" % (s["step"], s["title"], s["text"]) for s in steps) + \
          "\nResearch only - no orders. Trades go through the Trading Desk: propose, Portfolio Manager approves, then the assistant places the order."
    return clean({"symbol": g["symbol"], "spot": S, "last_price": px, "bias": bias, "score": score, "score_reasons": why,
                  "key_levels": {"regime": g["regime"], "net_gex_total": g["net_gex_total"], "zero_gamma_flip": flip, "call_wall": cw, "put_wall": pw,
                                 "pivot": P, "r1": pv.get("r1"), "s1": pv.get("s1"), "premarket_high": pv.get("premarket_high"), "premarket_low": pv.get("premarket_low"),
                                 "premarket_mid": pv.get("premarket_mid"), "weekly_vah": vah, "weekly_poc": poc, "weekly_val": val, "charm_zero": g["charm_profile"].get("charm_zero"),
                                 "front_atm_iv": iv.get("front_atm_iv"), "iv_30d_term": iv.get("iv_30d_term"), "iv_vs_30d_signal": s3},
                  "triggers": {"long": {"trigger": P, "confirm_above": near_vah or P, "confirmation": "trapped-seller signal (1m OHLCV proxy) or 5m acceptance above", "target_1": t1, "target_2": t2},
                               "short": {"trigger": P, "confirm_below": near_val or P, "target_1": d1, "target_2": d2}},
                  "steps": steps, "plan_text": txt, "sources": {"options": g["source"], "levels": lv["source"], "sectors": sectors.get("source")},
                  "data_times": {"options_quote": g["timestamp"], "levels": lv["timestamp"]},
                  "proxy_notes": [DRIFT_NOTE, FLOW_NOTE], "safety": "Research output only. This server never places orders."})

def plan_view(syms, force=False):
    sectors = build_sectors(force); out = []
    def one(s):
        try: return build_plan(s, sectors, force)
        except Exception as e: return {"symbol": resolve_symbol(s)[0], "error": "%s: %s" % (type(e).__name__, str(e)[:200])}
    with ThreadPoolExecutor(max_workers=3) as ex: out = list(ex.map(one, syms))
    return {"generated_at": iso(now_utc()), "generated_at_pt": pt_str(now_utc()), "plans": out, "sectors": sectors,
            "workflow": ["Gamma Regime & Zero-Gamma Flip", "Call Wall Magnet & Put Wall Support", "Front/0DTE ATM IV vs 30-Day", "Pivot + Weekly VAH/POC/VAL", "Sector Breadth", "Trigger & Target Checklist"]}

def gamma_poller():
    first = True
    while True:
        et = datetime.now(ET_TZ); mins = et.hour * 60 + et.minute
        if first or (et.weekday() < 5 and 565 <= mins <= 975):
            for s in ("SPX", "SPY", "QQQ"):
                try: build_gex(s, force=not first)
                except Exception as e: log_event("error", "gamma poller %s: %s" % (s, str(e)[:120]))
            first = False
        time.sleep(300)

FINAL_NOTE = "Nothing has been executed. Legacy command-bar tickets still need an explicit OK in chat. Only Haru can place orders, and only on the team brokerage account."


# ---- Blind Historical Replay (paper-trading training). PRE-CUTOFF DATA ONLY.
# Reads ONLY <REPLAY_DIR>/cases/CASE-nnn.json and <REPLAY_DIR>/scoreboard.json. Nothing in this server
# references, lists or opens the instructor answer-key directory, and every response is date-checked
# so a packet containing any date after its cutoff_date is refused (fail closed).
REPLAY_DIR = os.environ.get("ABNER_REPLAY_DIR") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "paper_training")
REPLAY_CASE_RX = re.compile(r"^CASE-\d{3}$")
REPLAY_RANGES = {"1w": 5, "1m": 21, "3m": 63, "1y": 252}
REPLAY_DATE_RX = re.compile(r"\b(\d{4}-\d{2}-\d{2})\b")
REPLAY_EMPTY_SB = {"active_case": None, "completed_cases": [], "stats": {"total": 0, "wins": 0, "losses": 0, "flat": 0, "win_rate_pct": 0.0, "total_pnl": 0.0, "equity": 100000.0}, "terminal_flaws_logged": []}

def replay_scoreboard():
    return read_json(os.path.join(REPLAY_DIR, "scoreboard.json"), dict(REPLAY_EMPTY_SB))

def _replay_scan_dates(o, cutoff):
    """Raise if any string/date field in o is later than cutoff (anti-spoiler guard)."""
    if isinstance(o, str):
        for d in REPLAY_DATE_RX.findall(o):
            if d > cutoff: raise ValueError("anti-spoiler guard: date %s is after cutoff %s" % (d, cutoff))
    elif isinstance(o, dict):
        for k, v in o.items(): _replay_scan_dates(k, cutoff); _replay_scan_dates(v, cutoff)
    elif isinstance(o, (list, tuple)):
        for v in o: _replay_scan_dates(v, cutoff)

def replay_load_case(case_id):
    if not isinstance(case_id, str) or not REPLAY_CASE_RX.match(case_id): raise KeyError("bad case_id")
    base = os.path.realpath(os.path.join(REPLAY_DIR, "cases"))
    path = os.path.realpath(os.path.join(base, case_id + ".json"))
    if os.path.dirname(path) != base: raise KeyError("bad case path")
    if not os.path.isfile(path): raise KeyError("unknown case")
    with open(path, "r", encoding="utf-8") as fh: pk = json.load(fh)
    cut = pk["cutoff_date"]
    pk["bars_1y"] = [b for b in pk.get("bars_1y", []) if b["date"] <= cut]
    pk["spy_bars_1y"] = [b for b in pk.get("spy_bars_1y", []) if b["date"] <= cut]
    _replay_scan_dates(pk, cut)
    return pk

def replay_active():
    sb = replay_scoreboard(); cid = sb.get("active_case")
    if not cid: return {"replay_mode": True, "active_case": None, "message": "no active case; all cases completed or none configured", "scoreboard_stats": sb.get("stats")}
    pk = replay_load_case(cid)
    out = {k: v for k, v in pk.items() if k not in ("bars_1y", "spy_bars_1y", "bars_pre_1y_close")}
    out.update({"replay_mode": True, "data_scope": "PRE-CUTOFF ONLY (<= %s). Outcome is hidden; no web search; use only this terminal." % pk["cutoff_date"],
                "bars_available": len(pk["bars_1y"]), "spy_bars_available": len(pk["spy_bars_1y"]), "first_bar_date": pk["bars_1y"][0]["date"] if pk["bars_1y"] else None,
                "last_bar_date": pk["bars_1y"][-1]["date"] if pk["bars_1y"] else None,
                "chart_endpoint": "/api/replay/chart?case_id=%s&range=1w|1m|3m|1y" % cid,
                "scoreboard_stats": sb.get("stats")})
    _replay_scan_dates(out, pk["cutoff_date"])
    return out

def _replay_t(date):
    return int(datetime.strptime(date + " 16:00", "%Y-%m-%d %H:%M").replace(tzinfo=ET_TZ).timestamp())

def replay_chart(case_id, rng):
    pk = replay_load_case(case_id); cut = pk["cutoff_date"]; allb = pk["bars_1y"]
    if rng not in REPLAY_RANGES: raise ValueError("range must be one of " + ",".join(REPLAY_RANGES))
    sel = allb[-REPLAY_RANGES[rng]:]
    if not sel: raise RuntimeError("no bars")
    if len(allb) > len(sel): prev_close, prev_date = allb[len(allb) - len(sel) - 1]["c"], allb[len(allb) - len(sel) - 1]["date"]
    else:
        pre = pk.get("bars_pre_1y_close") or {}; prev_close, prev_date = pre.get("close"), pre.get("date")
    prev_note = None
    if prev_close is None: prev_close, prev_note = sel[0]["o"], "no earlier pre-cutoff bar in packet; previous_close falls back to first bar open"
    bars = []
    for b in sel:
        dt = datetime.strptime(b["date"] + " 16:00", "%Y-%m-%d %H:%M").replace(tzinfo=ET_TZ)
        bars.append({"t": int(dt.timestamp()), "date": b["date"], "et": "16:00", "t_pt": to_pt(dt).strftime("%b %d, %Y"), "session": "regular",
                     "o": b["o"], "h": b["h"], "l": b["l"], "c": b["c"], "v": b["v"]})
    hist = [{"t": _replay_t(b["date"]), "date": b["date"], "o": b["o"], "h": b["h"], "l": b["l"], "c": b["c"], "v": b["v"]} for b in allb]
    start, end = bars[0]["o"], bars[-1]["c"]; chg = end - start
    vp = _vp_any(bars)
    ana = chart_analytics(bars, vp, CHART_NOTE + " - replay, daily bars", hist=hist)
    # relative strength: ONLY pre-cutoff SPY bars packaged in the case (strictly <= cutoff_date); never live SPY
    rs = None
    spy = [b for b in pk.get("spy_bars_1y", []) if b["date"] <= cut]
    if spy:
        sd = {b["date"]: b for b in spy}; last_spy = spy[-1]["date"]
        spy_base = sd.get(prev_date, {}).get("c") if prev_date else None
        if spy_base is not None and prev_close: s_ret, p_ret, basis = _ret_pct(prev_close, end), _ret_pct(spy_base, sd[bars[-1]["date"]]["c"] if bars[-1]["date"] in sd else spy[-1]["c"]), "previous close of range -> last close (pre-cutoff SPY bars only)"
        else: s_ret, p_ret, basis = _ret_pct(start, end), _ret_pct(sd[bars[0]["date"]]["o"] if bars[0]["date"] in sd else spy[0]["o"], spy[-1]["c"]), "first bar open -> last close (pre-cutoff SPY bars only)"
        rs = rs_pack(s_ret, p_ret, rs_daily(allb, spy, 20), rs_daily(allb, spy, 60), basis, 1.0, spy_last=last_spy)
    out = {"symbol": pk["symbol"], "yahoo_symbol": pk["symbol"], "case_id": case_id, "range": rng, "interval": "1d", "currency": "USD",
           "regular_market_price": pk["cutoff_price"], "previous_close": r2(prev_close, 4),
           "period_start_price": r2(start, 4), "period_end_price": r2(end, 4), "period_change": r2(chg, 4),
           "period_change_pct": r2(chg / start * 100, 3) if start else None,
           "high": r2(max(b["h"] for b in bars), 4), "low": r2(min(b["l"] for b in bars), 4),
           "market_state": "REPLAY", "timestamp": iso(now_utc()), "bar_count": len(bars),
           "bars": [{"t": b["t"], "t_pt": b["t_pt"], "o": r2(b["o"], 4), "h": r2(b["h"], 4), "l": r2(b["l"], 4), "c": r2(b["c"], 4), "v": b["v"]} for b in bars],
           "volume_profile": vp,
           "source": "Blind historical replay (real Yahoo Finance daily OHLCV, pre-cutoff only)", "is_live": False,
           "cutoff_date": cut, "replay_mode": True, "first_bar_date": bars[0]["date"], "last_bar_date": bars[-1]["date"],
           "catalyst_note": pk.get("catalyst_note"), "rel_strength_vs_spy": rs}
    out.update(ana)
    if prev_note: out["previous_close_note"] = prev_note
    _replay_scan_dates(out, cut)
    return clean(out)


# ---------------------------------------------------------------- TRADING DESK (read-only snapshot bridge; NO execution here)
# The server never talks to Robinhood and holds no credentials. Haru (the assistant, who has the Robinhood MCP
# connector) POSTs read-only account snapshots to /api/desk/state and is the only one who places orders, after the
# Portfolio Manager approves a ticket. Workflow: proposed -> pm_approved | pm_reject -> placed -> filled | cancelled | expired.
# Account numbers are never stored. A caller may send account_last4; it is dropped before the snapshot is written.
F.update(desk_state=os.path.join(DIR, "desk_state.json"), desk_tickets=os.path.join(DIR, "desk_tickets.json"),
         desk_rules_local=os.path.join(DIR, "desk_rules.md"))
DESK_RULES_SRC = os.environ.get("DESK_RULES_FILE") or os.path.join(DIR, "docs", "desk_rules.md")
DESK_STALE_MIN = 30
DESK_ACTORS = ("Abner", "Research Analyst", "Risk Analyst", "Portfolio Manager", "Haru")
DESK_PROPOSERS = ("Abner", "Research Analyst", "Risk Analyst", "Portfolio Manager", "Haru")
DESK_STATUSES = ("proposed", "pm_approved", "pm_reject", "placed", "filled", "cancelled", "expired")
DESK_TERMINAL = ("pm_reject", "filled", "cancelled", "expired")
DESK_FLOW = {"proposed": ("pm_approved", "pm_reject", "cancelled", "expired"),
             "pm_approved": ("placed", "pm_reject", "cancelled", "expired"),
             "placed": ("filled", "cancelled", "expired")}
DESK_WHO = {"pm_approved": ("Portfolio Manager", "Abner"), "pm_reject": ("Portfolio Manager", "Abner"),
            "placed": ("Haru",), "filled": ("Haru",), "expired": ("Haru", "Portfolio Manager", "Abner"),
            "cancelled": DESK_ACTORS}
DESK_ORDER_TYPES = ("market", "limit", "stop", "stop_limit")
DESK_TIFS = ("gfd", "gtc")
DATE_RX = re.compile(r"^\d{4}-\d{2}-\d{2}$")

def _num(v, name, pos=True, allow_none=True):
    if v in (None, ""):
        if allow_none: return None
        raise ValueError(name + " is required")
    try: x = float(v)
    except (TypeError, ValueError): raise ValueError(name + " must be a number")
    if x != x or x in (float("inf"), float("-inf")): raise ValueError(name + " must be finite")
    if pos and x <= 0: raise ValueError(name + " must be > 0")
    return x

def _txt(v, n=1000): return str(v if v is not None else "").strip()[:n]

def _actor(v):
    s = _txt(v, 40)
    for a in DESK_ACTORS:
        if s.lower() == a.lower(): return a
    raise ValueError("by/created_by must be one of: " + ", ".join(DESK_ACTORS))

def _exp(v, name):
    s = _txt(v, 10)
    if not DATE_RX.match(s): raise ValueError(name + " must be YYYY-MM-DD")
    d = datetime.strptime(s, "%Y-%m-%d").date()
    if d < datetime.now(PT).date(): raise ValueError(name + " is in the past")
    return s

def _leg(src, sfx, name):
    ot = _txt(src.get("option_type" + sfx), 4).lower()
    if ot in ("c", "call", "calls"): ot = "call"
    elif ot in ("p", "put", "puts"): ot = "put"
    else: raise ValueError(name + " option_type must be call or put")
    return {"expiry": _exp(src.get("expiry" + sfx) or src.get("expiration_date" + sfx), name + " expiry"),
            "strike": _num(src.get("strike" + sfx), name + " strike", allow_none=False), "option_type": ot}

def _optlabel(l):
    d = datetime.strptime(l["expiry"], "%Y-%m-%d")
    k = ("%g" % l["strike"])
    return "%s%d'%s %s%s" % (d.strftime("%b"), d.day, d.strftime("%y"), k, "C" if l["option_type"] == "call" else "P")

def desk_order_text(t):
    px = ""
    if t["order_type"] in ("limit", "stop_limit") and t.get("limit_price") is not None: px += " limit %g" % t["limit_price"]
    if t["order_type"] in ("stop", "stop_limit") and t.get("stop_price") is not None: px += " stop %g" % t["stop_price"]
    if t["order_type"] == "market": px = " market"
    if t["asset_type"] == "stock": inst = t["symbol"]
    elif t["asset_type"] == "option": inst = "%s %s" % (t["symbol"], _optlabel(t["legs"][0]))
    else:
        l1, l2 = t["legs"]
        inst = "%s %s/%s spread (%s)" % (t["symbol"], _optlabel(l1), _optlabel(l2), "debit" if t["side"] == "buy" else "credit")
    eff = (" to " + t["position_effect"]) if t.get("position_effect") and t["asset_type"] != "stock" else ""
    return "%s%s %g %s%s %s" % (t["side"].upper(), eff, t["qty"], inst, px, t["tif"].upper())

def desk_validate(b):
    if not isinstance(b, dict): raise ValueError("JSON object required")
    by = _actor(b.get("created_by") or b.get("by"))
    if by not in DESK_PROPOSERS: raise ValueError(by + " cannot propose tickets")
    sym = _txt(b.get("symbol"), 12).upper().lstrip("$")
    if not sym or not SYM_RX.match(sym): raise ValueError("symbol required (e.g. NVDA)")
    at = _txt(b.get("asset_type") or "stock", 10).lower()
    if at not in ("stock", "option", "spread"): raise ValueError("asset_type must be stock, option or spread")
    side = _txt(b.get("side"), 6).lower()
    if side not in ("buy", "sell"): raise ValueError("side must be buy or sell")
    qty = _num(b.get("qty"), "qty", allow_none=False)
    if at != "stock" and qty != int(qty): raise ValueError("option/spread qty must be a whole number of contracts")
    if qty > 100000: raise ValueError("qty too large")
    ot = _txt(b.get("order_type") or b.get("type") or "limit", 12).lower()
    if ot not in DESK_ORDER_TYPES: raise ValueError("order_type must be one of " + ", ".join(DESK_ORDER_TYPES))
    lp, sp = _num(b.get("limit_price"), "limit_price"), _num(b.get("stop_price"), "stop_price")
    if ot in ("limit", "stop_limit") and lp is None: raise ValueError("limit_price required for " + ot)
    if ot in ("stop", "stop_limit") and sp is None: raise ValueError("stop_price required for " + ot)
    if ot in ("market", "stop"): lp = None
    if ot in ("market", "limit"): sp = None
    if at == "spread" and ot != "limit": raise ValueError("spreads must be limit orders (net debit/credit)")
    tif = _txt(b.get("tif") or b.get("time_in_force") or "gfd", 4).lower()
    if tif not in DESK_TIFS: raise ValueError("tif must be gfd or gtc")
    legs = []
    if at in ("option", "spread"):
        if isinstance(b.get("legs"), list) and b["legs"]:
            src = [l if isinstance(l, dict) else {} for l in b["legs"]]
            legs = [_leg(src[0], "", "leg 1")] + ([_leg(src[1], "", "leg 2")] if at == "spread" and len(src) > 1 else [])
        else:
            legs = [_leg(b, "", "leg 1")] + ([_leg(b, "2", "leg 2")] if at == "spread" else [])
        if at == "spread" and len(legs) != 2: raise ValueError("spread needs a second leg (expiry2, strike2, option_type2)")
        if at == "spread" and legs[0] == legs[1]: raise ValueError("spread legs must differ")
        legs[0]["side"] = side
        if at == "spread": legs[1]["side"] = "sell" if side == "buy" else "buy"
    pe = _txt(b.get("position_effect") or ("open" if side == "buy" else ""), 5).lower() or None
    if pe not in (None, "open", "close"): raise ValueError("position_effect must be open or close")
    mult = 1 if at == "stock" else 100
    ref = lp if lp is not None else sp if sp is not None else _num(b.get("ref_price"), "ref_price")
    est = round(ref * qty * mult, 2) if ref is not None else None
    mr = _num(b.get("max_risk"), "max_risk", pos=False)
    if mr is not None and mr < 0: raise ValueError("max_risk must be >= 0")
    if mr is None and side == "buy" and at in ("option", "spread") and est is not None: mr = est   # debit paid = max loss
    stop_level = _num(b.get("stop_level"), "stop_level")
    if mr is None and at == "stock" and stop_level is not None and ref is not None:
        mr = round(abs(ref - stop_level) * qty, 2)
    t = {"symbol": sym, "asset_type": at, "side": side, "qty": qty if at == "stock" else int(qty), "order_type": ot,
         "limit_price": lp, "stop_price": sp, "tif": tif, "position_effect": pe if at != "stock" else None, "legs": legs,
         "expiry": legs[0]["expiry"] if legs else None, "strike": legs[0]["strike"] if legs else None,
         "option_type": legs[0]["option_type"] if legs else None,
         "thesis": _txt(b.get("thesis"), 2000), "stop_plan": _txt(b.get("stop_plan") or b.get("stop"), 600),
         "target_plan": _txt(b.get("target_plan") or b.get("target"), 600), "stop_level": stop_level,
         "max_risk": mr, "est_cost": est, "ref_price": ref, "created_by": by, "test": bool(b.get("test", False))}
    if not t["thesis"]: raise ValueError("thesis required (why this trade, which dated event)")
    t["order_text"] = desk_order_text(t)
    return t

def desk_tk_load():
    d = read_json(F["desk_tickets"], {"seq": 0, "tickets": []})
    if isinstance(d, list): d = {"seq": len(d), "tickets": d}
    return d

def desk_state_view():
    s = read_json(F["desk_state"], None)
    if not s: return {"account": ACCOUNT_LABEL, "state": "NO_SNAPSHOT", "stale": True, "age_min": None,
                      "note": "No desk_state.json yet. Ask Haru for a read-only snapshot of the team brokerage account (python3 desk.py state shows this)."}
    try: age = int((now_utc() - parse_dt(s.get("updated_at"))).total_seconds() / 60)
    except Exception: age = None
    s["age_min"] = age; s["stale"] = age is None or age > DESK_STALE_MIN
    if s.get("updated_at"):
        try: s["updated_at_pt"] = pt_str(parse_dt(s["updated_at"]))
        except Exception: pass
    return s

def _rules_label(pth):
    """Repo-relative path for display. Never return an absolute path."""
    try:
        rel = os.path.relpath(pth, DIR)
        if not rel.startswith(".."): return rel
    except Exception:
        pass
    return os.path.basename(pth)

def desk_store_state(b):
    if not isinstance(b, dict): raise ValueError("JSON object required")
    for k in ("account_last4", "account_number", "rhs_account_number", "account_id"):
        b.pop(k, None)
    for k in ("cash", "buying_power", "portfolio_value"):
        if b.get(k) is not None: b[k] = _num(b[k], k, pos=False)
    for k in ("equity_positions", "option_positions", "open_orders"):
        if not isinstance(b.get(k, []), list): raise ValueError(k + " must be a list")
        b.setdefault(k, [])
    b["account"] = ACCOUNT_LABEL; b["received_at"] = iso(now_utc())
    if not b.get("updated_at"): b["updated_at"] = b["received_at"]
    try: parse_dt(b["updated_at"])
    except Exception: raise ValueError("updated_at must be ISO-8601 UTC, e.g. 2026-12-14T07:40:00Z")
    write_json(F["desk_state"], b)
    # keep the legacy left-panel card (/api/account) in sync
    write_json(F["acct"], {"source": "Robinhood read-only snapshot (Haru, via /api/desk/state)", "total_value": b.get("portfolio_value"),
                           "cash": b.get("cash"), "buying_power": b.get("buying_power"),
                           "positions": [p.get("symbol") for p in b["equity_positions"]] + [p.get("chain_symbol") for p in b["option_positions"]],
                           "open_orders": b["open_orders"], "note": "Read-only snapshot refreshed by Haru.", "account": ACCOUNT_LABEL,
                           "snapshot_at": b["updated_at"], "state": "LIVE_SNAPSHOT"})
    log_event("account", "Desk snapshot stored for the team brokerage account (read-only)")
    return b

_rules_cache = {"t": 0, "v": None}
def desk_rules():
    if time.time() - _rules_cache["t"] < 60 and _rules_cache["v"]: return _rules_cache["v"]
    src, txt = None, None
    for pth in (DESK_RULES_SRC, F["desk_rules_local"]):
        try: txt = open(pth, encoding="utf-8").read(); src = pth; break
        except Exception: continue
    if txt is None:
        v = {"available": False, "note": "No desk rules file found. Add docs/desk_rules.md (or desk_rules.md) next to the server."}
    else:
        secs, cur = [], None
        for line in txt.splitlines():
            if line.startswith("## "):
                h = line[3:].strip()
                keep = any(k in h.upper() for k in ("RUNNING RULES", "FINAL PROFIT-TAKING", "DEBIT SPREAD RULES"))
                cur = {"title": h, "lines": []} if keep else None
                if cur: secs.append(cur)
            elif cur is not None and line.strip():
                cur["lines"].append(line.rstrip())
        v = {"available": True, "source": _rules_label(src), "sections": secs,
             "mtime_pt": pt_str(datetime.fromtimestamp(os.path.getmtime(src), timezone.utc))}
    _rules_cache.update(t=time.time(), v=v)
    return v

def desk_tickets_view(status=None):
    d = desk_tk_load(); t = d["tickets"]
    if status: t = [x for x in t if x["status"] == status]
    counts = {s: sum(x["status"] == s for x in d["tickets"]) for s in DESK_STATUSES}
    return {"account": ACCOUNT_LABEL, "count": len(t), "counts": counts, "tickets": t, "statuses": list(DESK_STATUSES),
            "flow": "proposed -> pm_approved | pm_reject -> placed -> filled | cancelled | expired",
            "note": "The terminal never places orders. After the Portfolio Manager approves (pm_approved), Haru places the order on the team brokerage account and marks it placed/filled."}

def desk_new_ticket(b):
    t = desk_validate(b); now = now_utc()
    with FILE_LOCK:
        d = desk_tk_load(); d["seq"] = int(d.get("seq", 0)) + 1
        t = {"id": "T-%d" % d["seq"], "created_at": iso(now), "created_at_pt": pt_str(now), **t, "status": "proposed",
             "history": [{"status": "proposed", "by": t["created_by"], "at": iso(now), "at_pt": pt_str(now), "note": _txt(b.get("note"), 400) or "ticket created"}],
             "comments": []}
        d["tickets"].append(t); write_json(F["desk_tickets"], d)
    log_event("ticket", "Desk %s proposed by %s: %s" % (t["id"], t["created_by"], t["order_text"]), ticket=t["id"])
    return t

def desk_set_status(tid, b):
    st = _txt(b.get("status"), 20).lower()
    if st not in DESK_STATUSES: raise ValueError("unknown status '%s'; valid: %s" % (st, ", ".join(DESK_STATUSES)))
    by = _actor(b.get("by"))
    if by not in DESK_WHO.get(st, ()): raise PermissionError("%s cannot set %s (allowed: %s)" % (by, st, ", ".join(DESK_WHO.get(st, ()))))
    now = now_utc()
    with FILE_LOCK:
        d = desk_tk_load(); t = next((x for x in d["tickets"] if x["id"].upper() == tid.upper()), None)
        if not t: raise KeyError(tid)
        if st not in DESK_FLOW.get(t["status"], ()):
            raise LookupError("cannot move %s from %s to %s (allowed: %s)" % (t["id"], t["status"], st, ", ".join(DESK_FLOW.get(t["status"], ())) or "none, final"))
        h = {"status": st, "by": by, "at": iso(now), "at_pt": pt_str(now), "note": _txt(b.get("note"), 600)}
        for k in ("broker_order_id", "fill_price", "fill_qty"):
            if b.get(k) not in (None, ""): h[k] = _txt(b[k], 80) if k == "broker_order_id" else _num(b[k], k)
        t["status"] = st; t["history"].append(h); t["updated_at"] = iso(now)
        if "broker_order_id" in h: t["broker_order_id"] = h["broker_order_id"]
        if "fill_price" in h: t["fill_price"] = h["fill_price"]
        write_json(F["desk_tickets"], d)
    log_event("ticket", "Desk %s -> %s by %s%s" % (t["id"], st, by, (": " + h["note"]) if h["note"] else ""), ticket=t["id"])
    return t

def desk_comment(tid, b):
    by = _actor(b.get("by")); note = _txt(b.get("note"), 1000)
    if not note: raise ValueError("note required")
    now = now_utc()
    with FILE_LOCK:
        d = desk_tk_load(); t = next((x for x in d["tickets"] if x["id"].upper() == tid.upper()), None)
        if not t: raise KeyError(tid)
        t.setdefault("comments", []).append({"by": by, "at": iso(now), "at_pt": pt_str(now), "note": note})
        write_json(F["desk_tickets"], d)
    return t

def desk_delete_test(tid):
    with FILE_LOCK:
        d = desk_tk_load(); t = next((x for x in d["tickets"] if x["id"].upper() == tid.upper()), None)
        if not t: raise KeyError(tid)
        if not t.get("test"): raise PermissionError("only tickets created with test=true can be deleted; cancel real tickets instead")
        d["tickets"] = [x for x in d["tickets"] if x is not t]; write_json(F["desk_tickets"], d)
    return {"ok": True, "deleted": t["id"]}

# ---------------------------------------------------------------- HTTP
class H(BaseHTTPRequestHandler):
    server_version = "AbnerTerminal/3.0"
    def log_message(self, fmt, *a): sys.stderr.write("%s %s\n" % (datetime.now(PT).strftime("%H:%M:%S"), fmt % a))

    def _send(self, code, obj, ctype="application/json; charset=utf-8", raw=None):
        body = raw if raw is not None else json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype); self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store"); self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers(); self.wfile.write(body)

    def _guard_write(self):
        host = (self.headers.get("Host") or "").split(":")[0].lower()
        if host not in ("127.0.0.1", "localhost", "[::1]") and not ALLOW_ANY_HOST:
            self._send(403, {"error": "bad Host header"}); return False
        origin = self.headers.get("Origin")
        if origin:
            o = urllib.parse.urlparse(origin)
            if (o.hostname or "") not in ("127.0.0.1", "localhost", "::1") and not ALLOW_ANY_HOST:
                self._send(403, {"error": "cross-origin writes are blocked"}); return False
        return True

    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        if n > 2_000_000: raise ValueError("body too large")
        if not n: return {}
        return json.loads(self.rfile.read(n).decode("utf-8") or "{}")

    def do_OPTIONS(self):
        self.send_response(204); self.send_header("Allow", "GET, POST, OPTIONS"); self.end_headers()

    def do_GET(self):
        u = urllib.parse.urlparse(self.path); q = urllib.parse.parse_qs(u.query); p = u.path.rstrip("/") or "/"
        try:
            if p in ("/", "/index.html", "/abner_terminal.html"):
                try: raw = open(F["html"], "rb").read()
                except FileNotFoundError: return self._send(404, {"error": "abner_terminal.html missing"})
                return self._send(200, None, "text/html; charset=utf-8", raw)
            if p == "/favicon.ico":
                self.send_response(204); self.send_header("Cache-Control", "public, max-age=86400"); self.end_headers(); return
            if p == "/README.md":
                return self._send(200, None, "text/markdown; charset=utf-8", open(os.path.join(DIR, "README.md"), "rb").read())
            if p == "/api/health": return self._send(200, health())
            if p in ("/api/news/stocks", "/api/news/crypto"):
                feed = STOCKS if p.endswith("stocks") else CRYPTO
                d = feed.get(force=q.get("force") == ["1"])
                lim = int((q.get("limit") or [0])[0] or 0)
                if lim: d["items"] = d["items"][:lim]
                return self._send(200, d)
            if p == "/api/news/x":
                doc = read_json(F["x"], {"posts": [], "updated_at": None})
                sq = SQUAWK.get(force=bool(q.get("refresh")))
                sq_items = []
                for it in sq.get("items", []):
                    ts_iso = it.get("published_utc") or iso(now_utc())
                    dt_obj = parse_dt(ts_iso)
                    sq_items.append({
                        "id": "sq_" + hashlib.sha1((it.get("url") or it.get("link") or it.get("title", "")).encode()).hexdigest()[:12],
                        "handle": it.get("source", "Squawk"),
                        "name": it.get("source", "Squawk"),
                        "text": it.get("title", ""),
                        "url": it.get("url") or it.get("link") or "",
                        "created_at_utc": ts_iso,
                        "created_at_pt": dt_obj.astimezone(PT).strftime("%b %d %H:%M %Z"),
                        "age_min": max(0, int((now_utc() - dt_obj).total_seconds() / 60)),
                        "tags": it.get("tags", []),
                        "sentiment": sentiment(it.get("title", "")),
                        "metrics": {},
                        "live_wire": True,
                    })
                x_posts = list(doc.get("posts", []))
                for x in x_posts:
                    x["age_min"] = max(0, int((now_utc() - parse_dt(x["created_at_utc"])).total_seconds() / 60))
                merged = sorted(sq_items + x_posts, key=lambda r: r.get("created_at_utc", ""), reverse=True)
                lim = int((q.get("limit") or [0])[0] or 0)
                sq_age = int((time.time() - SQUAWK.last_ok) / 60) if SQUAWK.last_ok else None
                x_age = int((now_utc() - parse_dt(doc["updated_at"])).total_seconds() / 60) if doc.get("updated_at") else None
                eff_age = sq_age if sq_age is not None else x_age
                doc = dict(doc, feed="x", cache_age_min=eff_age, x_snapshot_age_min=x_age, squawk_live_count=len(sq_items),
                           stale=eff_age is None or eff_age > 30, posts=merged[:lim] if lim else merged[:60])
                doc["note"] = "Live auto-updating squawk wire (FinancialJuice, ForexLive, SeekingAlpha, Investing.com) merged with X snapshots. Zero bot credits."
                return self._send(200, doc)
            if p == "/api/quote":
                sym = (q.get("symbol") or [""])[0].strip().lstrip("$")
                if not SYM_RX.match(sym): return self._send(400, {"error": "symbol required, e.g. /api/quote?symbol=NVDA"})
                try: quote = get_quote(sym)
                except Exception as e: return self._send(404, {"error": str(e)[:200], "symbol": sym.upper()})
                try: news = ticker_news(sym)
                except Exception as e: news = {"items": [], "error": str(e)[:120]}
                try: fund = get_fundamentals(sym)
                except Exception as e: fund = {"available": False, "note": str(e)[:100]}
                try: extra = live_snapshot_extras(quote.get("symbol") or sym.upper(), fund)
                except Exception as e: extra = {"fundamentals": fund, "extras_error": str(e)[:100]}
                return self._send(200, dict(quote, news=news.get("items", []), news_sources=news.get("sources"), **extra))
            if p == "/api/quotes":
                syms = [s.strip().lstrip("$") for s in (q.get("symbols") or [""])[0].split(",") if s.strip()][:25]
                def one(s):
                    if not SYM_RX.match(s): return {"symbol": s, "error": "bad symbol"}
                    try: return get_quote(s, ttl=5)
                    except Exception as e: return {"symbol": s.upper(), "error": str(e)[:100]}
                with ThreadPoolExecutor(max_workers=8) as ex: res = list(ex.map(one, syms))
                return self._send(200, {"quotes": res})
            if p == "/api/catalysts": return self._send(200, cat_view())
            if p == "/api/tickets":
                t = tk_load(); st = (q.get("status") or [None])[0]
                if st: t = [x for x in t if x["status"] == st]
                return self._send(200, {"account": ACCOUNT_LABEL, "count": len(t), "tickets": t, "note": FINAL_NOTE})
            if p == "/api/account":
                a = read_json(F["acct"], None)
                if not a: return self._send(200, {"account": ACCOUNT_LABEL, "state": "NO_SNAPSHOT", "note": "mcp_account.json missing; ask Haru for a read-only snapshot."})
                age = int((now_utc() - parse_dt(a["snapshot_at"])).total_seconds() / 60) if a.get("snapshot_at") else None
                a["snapshot_age_min"] = age; a["snapshot_at_pt"] = pt_str(parse_dt(a["snapshot_at"])) if a.get("snapshot_at") else None
                if age is None or age > 60 or a.get("state") != "LIVE_SNAPSHOT": a["stale_warning"] = "Cached snapshot; may not reflect current balances. Ask Haru to refresh."
                return self._send(200, a)
            if p == "/api/log":
                lg = read_json(F["log"], []); kind = (q.get("kind") or [None])[0]
                if kind: lg = [e for e in lg if e.get("kind") == kind]
                return self._send(200, {"log": lg[-int((q.get("limit") or [60])[0]):]})
            if p == "/api/chart":
                raw = (q.get("symbol") or [""])[0].strip().lstrip("$"); rng = ((q.get("range") or ["1d"])[0] or "1d").strip().lower()
                if not SYM_RX.match(raw): return self._send(400, {"error": "symbol required, e.g. /api/chart?symbol=NVDA&range=1d"})
                if rng not in CHART_RANGES: return self._send(400, {"error": "range must be one of " + ",".join(CHART_RANGES), "got": rng})
                try: return self._send(200, build_chart(raw, rng, q.get("force") == ["1"]))
                except Exception as e:
                    log_event("error", f"GET /api/chart {raw} {rng}: {type(e).__name__}: {str(e)[:150]}")
                    return self._send(502, {"error": f"{type(e).__name__}: {e}"[:300], "symbol": raw.upper(), "range": rng, "is_live": False})
            if p in ("/api/gex", "/api/gex/plan", "/api/levels", "/api/sectors"):
                force = q.get("force") == ["1"]
                raw = (q.get("symbols") or q.get("symbol") or ["SPY"])[0]
                syms = [x.strip().lstrip("$") for x in raw.split(",") if x.strip()][:6] or ["SPY"]
                if any(not SYM_RX.match(x) for x in syms): return self._send(400, {"error": "bad symbol", "example": "/api/gex?symbol=SPX"})
                try:
                    if p == "/api/sectors": return self._send(200, build_sectors(force))
                    if p == "/api/gex/plan": return self._send(200, plan_view(syms, force))
                    if p == "/api/gex": return self._send(200, build_gex(syms[0], force))
                    return self._send(200, build_levels(syms[0], None, force))
                except Exception as e:
                    log_event("error", f"GET {p} {raw}: {type(e).__name__}: {str(e)[:150]}")
                    return self._send(502, {"error": f"{type(e).__name__}: {e}"[:300], "symbol": raw, "is_live": False})
            if p == "/api/desk/state": return self._send(200, desk_state_view())
            if p == "/api/desk/tickets": return self._send(200, desk_tickets_view((q.get("status") or [None])[0]))
            if p == "/api/desk/rules": return self._send(200, desk_rules())
            if p == "/api/replay/active":
                try: return self._send(200, replay_active())
                except Exception as e:
                    log_event("error", f"GET /api/replay/active: {type(e).__name__}: {str(e)[:150]}")
                    return self._send(500, {"error": f"{type(e).__name__}: {e}"[:300], "replay_mode": True})
            if p == "/api/replay/chart":
                cid = (q.get("case_id") or [""])[0].strip().upper(); rng = ((q.get("range") or ["3m"])[0] or "3m").strip().lower()
                if not cid:
                    try: cid = replay_scoreboard().get("active_case") or ""
                    except Exception: cid = ""
                if not REPLAY_CASE_RX.match(cid): return self._send(400, {"error": "case_id required, e.g. /api/replay/chart?case_id=CASE-001&range=3m"})
                if rng not in REPLAY_RANGES: return self._send(400, {"error": "range must be one of " + ",".join(REPLAY_RANGES), "got": rng})
                try: return self._send(200, replay_chart(cid, rng))
                except KeyError: return self._send(404, {"error": "unknown case_id", "case_id": cid})
                except Exception as e:
                    log_event("error", f"GET /api/replay/chart {cid} {rng}: {type(e).__name__}: {str(e)[:150]}")
                    return self._send(500, {"error": f"{type(e).__name__}: {e}"[:300], "replay_mode": True})
            if p == "/api/replay/scoreboard":
                sb = replay_scoreboard(); sb = dict(sb); sb["replay_mode"] = True
                sb["terminal_flaws_count"] = len(sb.get("terminal_flaws_logged") or [])
                return self._send(200, sb)
            return self._send(404, {"error": "not found", "endpoints": ENDPOINTS})
        except BrokenPipeError: pass
        except Exception as e:
            log_event("error", f"GET {p}: {type(e).__name__}: {e}")
            return self._send(500, {"error": f"{type(e).__name__}: {e}"[:200]})

    def do_POST(self):
        u = urllib.parse.urlparse(self.path); p = u.path.rstrip("/")
        if not self._guard_write(): return
        try: body = self._body()
        except Exception as e: return self._send(400, {"error": f"bad JSON body: {e}"})
        try:
            if p == "/api/news/x/refresh":
                try: doc = x_refresh(body, body.get("source") if isinstance(body, dict) else None)
                except ValueError as e: return self._send(400, {"error": str(e), "hint": "POST the X API search result ({data:[...], includes:{users:[...]}}) or {posts:[normalized]}"})
                return self._send(200, {"ok": True, "count": doc["count"], "updated_at": doc["updated_at"]})
            if p == "/api/account/refresh":  # bots store a read-only snapshot (Haru only; team brokerage account only)
                if not isinstance(body, dict) or "total_value" not in body: return self._send(400, {"error": "need total_value, cash, buying_power, positions[], open_orders[]"})
                for k in ("account_last4", "account_number", "rhs_account_number", "account_id"): body.pop(k, None)
                body.update(account=ACCOUNT_LABEL, snapshot_at=iso(now_utc()), state="LIVE_SNAPSHOT")
                write_json(F["acct"], body); log_event("account", "Brokerage snapshot stored (read-only)")
                return self._send(200, {"ok": True, "snapshot_at": body["snapshot_at"]})
            if p == "/api/catalysts/flag":
                cid = body.get("id")
                def fn(c):
                    c["flagged_to_trade"] = bool(body["flagged_to_trade"]) if "flagged_to_trade" in body else not c.get("flagged_to_trade")
                    if "bias" in body: c["bias"] = str(body["bias"])[:20].upper()
                    if "note" in body: c["note"] = str(body["note"])[:400]
                c = cat_update(cid, fn)
                if not c: return self._send(404, {"error": "unknown catalyst id"})
                log_event("catalyst", f"{'FLAGGED' if c['flagged_to_trade'] else 'unflagged'}: {c['title'][:70]}" + (f" bias={c['bias']}" if c.get("bias") else ""))
                return self._send(200, c)
            if p == "/api/catalysts":
                title, date = str(body.get("title", "")).strip(), str(body.get("date", "")).strip()
                try: datetime.strptime(date, "%Y-%m-%d")
                except ValueError: return self._send(400, {"error": "date must be YYYY-MM-DD"})
                if not title: return self._send(400, {"error": "title required"})
                c = {"id": "custom-" + secrets.token_hex(4), "date": date, "time": str(body.get("time", "")), "tz": str(body.get("tz", "ET")),
                     "type": str(body.get("type", "CUSTOM")).upper()[:12], "title": title[:160],
                     "tickers": [str(x).upper() for x in body.get("tickers", [])][:8], "importance": str(body.get("importance", "MEDIUM")).upper(),
                     "date_status": str(body.get("date_status", "USER_ADDED")).upper(), "source": str(body.get("source", "user/bot added"))[:120],
                     "source_url": safe_url(body.get("source_url", "")), "detail": str(body.get("detail", ""))[:400],
                     "flagged_to_trade": bool(body.get("flagged_to_trade", False)), "bias": str(body.get("bias", "")).upper()[:20],
                     "note": str(body.get("note", ""))[:400], "custom": True}
                with FILE_LOCK:
                    doc = cat_load(); doc["catalysts"].append(c); doc["updated_at"] = iso(now_utc()); write_json(F["cats"], doc)
                log_event("catalyst", f"Added custom catalyst: {c['title'][:70]}")
                return self._send(201, c)
            if p == "/api/tickets":
                raw = str(body.get("raw_command", "")).strip()[:300]
                try: side, parsed = parse_ticket(raw)
                except ValueError as e: return self._send(400, {"error": str(e)})
                now = now_utc()
                t = {"id": "T" + now.strftime("%m%d%H%M%S") + secrets.token_hex(2), "created_at": iso(now), "created_at_pt": pt_str(now),
                     "raw_command": raw, "side": side, "status": "PENDING_USER_OK", "account": ACCOUNT_LABEL, **parsed,
                     "events": [{"at": iso(now), "event": "created"}], "note": FINAL_NOTE}
                with FILE_LOCK:
                    lst = tk_load(); lst.append(t); write_json(F["tickets"], lst)
                log_event("ticket", f"Ticket {t['id']} created: {raw}", ticket=t["id"])
                return self._send(201, t)
            m = re.match(r"^/api/tickets/([\w-]+)/(approve|decline)$", p)
            if m:
                tid, act = m.groups()
                with FILE_LOCK:
                    lst = tk_load(); t = tk_find(tid, lst)
                    if not t: return self._send(404, {"error": "unknown ticket"})
                    now = now_utc()
                    if act == "decline":
                        if t["status"] == "DECLINED": return self._send(200, t)
                        t["status"] = "DECLINED"; t["declined_at"] = iso(now); t["events"].append({"at": iso(now), "event": "declined"})
                        write_json(F["tickets"], lst); log_event("ticket", f"Ticket {tid} DECLINED", ticket=tid)
                        return self._send(200, t)
                    if t["status"] != "PENDING_USER_OK":
                        return self._send(409, {"error": f"ticket is {t['status']}, can only approve PENDING_USER_OK", "ticket": t})
                    t["status"] = "SENT_TO_HARU_AWAITING_FINAL_OK"; t["approved_at"] = iso(now); t["approved_at_pt"] = pt_str(now)
                    t["events"].append({"at": iso(now), "event": "user_ok_in_terminal"})
                    write_json(F["tickets"], lst)
                d = deliver_webhook(t)  # network call outside lock
                with FILE_LOCK:
                    lst = tk_load(); t = tk_find(tid, lst); t.update(d)
                    t["events"].append({"at": iso(now_utc()), "event": "webhook_" + ("delivered" if d["webhook_delivered"] else "not_delivered")})
                    write_json(F["tickets"], lst)
                log_event("ticket", f"Ticket {tid} OK -> Haru (awaiting final OK in chat); webhook delivered={d['webhook_delivered']}", ticket=tid)
                return self._send(200, t)
            if p.startswith("/api/desk/"):
                try:
                    if p == "/api/desk/state":
                        if self.client_address[0] not in ("127.0.0.1", "::1", "::ffff:127.0.0.1"):
                            return self._send(403, {"error": "desk snapshots may only be posted from 127.0.0.1"})
                        b = desk_store_state(body); return self._send(200, {"ok": True, "updated_at": b["updated_at"], "received_at": b["received_at"]})
                    if p == "/api/desk/tickets": return self._send(201, desk_new_ticket(body))
                    m = re.match(r"^/api/desk/tickets/([A-Za-z0-9-]{1,20})/(status|comment|delete)$", p)
                    if m:
                        tid, act = m.groups()
                        if act == "status": return self._send(200, desk_set_status(tid, body))
                        if act == "comment": return self._send(200, desk_comment(tid, body))
                        return self._send(200, desk_delete_test(tid))
                except ValueError as e: return self._send(400, {"error": str(e)})
                except PermissionError as e: return self._send(403, {"error": str(e)})
                except LookupError as e:
                    if isinstance(e, KeyError): return self._send(404, {"error": "unknown ticket " + str(e)})
                    return self._send(409, {"error": str(e)})
                return self._send(404, {"error": "not found", "endpoints": ENDPOINTS})
            if p == "/api/log":
                msg = str(body.get("msg", ""))[:400]
                if not msg: return self._send(400, {"error": "msg required"})
                kind = str(body.get("kind", "local"))[:12]
                extra = {"bot": str(body["bot"])[:40]} if body.get("bot") else {}
                return self._send(201, log_event(kind, msg, **extra))
            return self._send(404, {"error": "not found", "endpoints": ENDPOINTS})
        except Exception as e:
            log_event("error", f"POST {p}: {type(e).__name__}: {e}")
            return self._send(500, {"error": f"{type(e).__name__}: {e}"[:200]})

ENDPOINTS = ["GET /api/health", "GET /api/news/stocks", "GET /api/news/crypto", "GET /api/news/x", "POST /api/news/x/refresh",
    "GET /api/quote?symbol=", "GET /api/quotes?symbols=A,B", "GET /api/catalysts", "POST /api/catalysts", "POST /api/catalysts/flag",
    "GET /api/tickets", "POST /api/tickets", "POST /api/tickets/<id>/approve", "POST /api/tickets/<id>/decline",
    "GET /api/account", "POST /api/account/refresh", "GET /api/log", "POST /api/log",
    "GET /api/gex?symbol=SPY|SPX|QQQ", "GET /api/levels?symbol=", "GET /api/sectors", "GET /api/gex/plan?symbols=SPX,SPY,QQQ",
    "GET /api/chart?symbol=NVDA&range=1d|1w|1m|3m|1y|5y",
    "GET /api/desk/state", "POST /api/desk/state (127.0.0.1 only; Haru)", "GET /api/desk/tickets[?status=]", "POST /api/desk/tickets",
    "POST /api/desk/tickets/<id>/status", "POST /api/desk/tickets/<id>/comment", "POST /api/desk/tickets/<id>/delete (test tickets only)", "GET /api/desk/rules",
    "GET /api/replay/active", "GET /api/replay/chart?case_id=CASE-001&range=1w|1m|3m|1y", "GET /api/replay/scoreboard"]

X_SNAPSHOT_STALE_MIN = 24 * 60   # manual X snapshots (x_feed.json) are only "stale" after a day; the live squawk wire has its own 30-min clock
def health():
    def fr(f): return {"last_fetch_age_s": int(time.time() - f.fetched) if f.fetched else None,
                       "last_ok_age_s": int(time.time() - f.last_ok) if f.last_ok else None, "items": len(f.items),
                       "sources": f.status or None}
    x = read_json(F["x"], {}); xa_x = int((now_utc() - parse_dt(x["updated_at"])).total_seconds() / 60) if x.get("updated_at") else None
    xa_sq = int((time.time() - SQUAWK.last_ok) / 60) if SQUAWK.last_ok else None; xa = xa_sq if xa_sq is not None else xa_x
    a = read_json(F["acct"], {}); aa = int((now_utc() - parse_dt(a["snapshot_at"])).total_seconds() / 60) if a.get("snapshot_at") else None
    cfg = webhook_cfg(); tk = tk_load()
    return {"status": "ok", "service": "abner-terminal", "pid": os.getpid(), "uptime_s": int(time.time() - START),
            "now_utc": iso(now_utc()), "now_pt": to_pt(now_utc()).strftime("%Y-%m-%d %H:%M:%S %Z"),
            "feeds": {"stocks": fr(STOCKS), "crypto": fr(CRYPTO), "x": {"posts": len(x.get("posts", [])), "updated_age_min": xa, "stale": xa is None or xa > 30,
                                                                                    "x_snapshot_age_min": xa_x, "x_stale": xa_x is None or xa_x > X_SNAPSHOT_STALE_MIN,
                                                                                    "squawk_age_min": xa_sq, "squawk_stale": xa_sq is None or xa_sq > 30}},
            "x_snapshot_age_min": xa_x, "x_stale": xa_x is None or xa_x > X_SNAPSHOT_STALE_MIN,
            "account": {"state": a.get("state", "NONE"), "snapshot_age_min": aa},
            "webhook": {"configured": bool(cfg), "url_host": urllib.parse.urlparse(cfg["url"]).netloc if cfg else None, "has_secret": bool(cfg and cfg.get("secret"))},
            "tickets": {"total": len(tk), "pending_user_ok": sum(t["status"] == "PENDING_USER_OK" for t in tk),
                        "awaiting_final_ok": sum(t["status"] == "SENT_TO_HARU_AWAITING_FINAL_OK" for t in tk)},
            "gamma": {s: {"cache_age_s": int(time.time() - _gcache["gex:" + s][0]) if ("gex:" + s) in _gcache else None,
                          "flow_snapshots": len(_flow.get(s, []))} for s in ("SPX", "SPY", "QQQ")},
            "desk": (lambda ds, dt: {"snapshot_age_min": ds.get("age_min"), "snapshot_stale": ds.get("stale"),
                                      "tickets": dt["counts"]})(desk_state_view(), desk_tickets_view()),
            "safety": "No brokerage execution is implemented in this server."}

ALLOW_ANY_HOST = False
def main():
    global ALLOW_ANY_HOST
    ap = argparse.ArgumentParser(); ap.add_argument("--host", default=HOST); ap.add_argument("--port", type=int, default=PORT)
    ap.add_argument("--allow-any-host", action="store_true", help="disable Host/Origin write checks (not recommended)")
    a = ap.parse_args(); ALLOW_ANY_HOST = a.allow_any_host
    srv = ThreadingHTTPServer((a.host, a.port), H); srv.daemon_threads = True
    print(f"Abner Terminal on http://{a.host}:{a.port}  pid={os.getpid()}", flush=True)
    threading.Thread(target=gamma_poller, daemon=True).start()  # warms SPX/SPY/QQQ GEX, then polls every 5 min in RTH
    for f in (STOCKS, CRYPTO):  # warm caches in background
        threading.Thread(target=lambda f=f: f.get(), daemon=True).start()
    try: srv.serve_forever()
    except KeyboardInterrupt: pass

if __name__ == "__main__": main()
