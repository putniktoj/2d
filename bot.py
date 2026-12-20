#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
MGD Silver Bullet Screener — Telegram-бот (Binance public API, бесплатно, GitHub Actions)

Стратегия (по видео):
  1) свип LOW дня (для шорта — HIGH дня)
  2) MSS / BOS вверх (вниз) — на монете и на втором активе (BTC/ETH)
  3) Breaker block
  4) вход по FVG (ретест первой границы), SL за последний short-term low, TP = RR (по умолчанию 1:2)
"""
import os
import sys
import io
import json
import time
import math
import bisect
import threading
import traceback
import subprocess
import multiprocessing
from array import array
import datetime as dt
from collections import deque
from concurrent.futures import ThreadPoolExecutor, ProcessPoolExecutor, as_completed

import requests

try:
    from zoneinfo import ZoneInfo
    NY_TZ = ZoneInfo("America/New_York")
    LOCAL_TZ = ZoneInfo("Asia/Dushanbe")
except Exception:  # pragma: no cover
    NY_TZ = dt.timezone(dt.timedelta(hours=-5))
    LOCAL_TZ = dt.timezone(dt.timedelta(hours=5))

# ───────────────────────────── конфиг ─────────────────────────────
TOKEN = os.environ.get("TELEGRAM_TOKEN") or os.environ.get("TELEGRAM_BOT_TOKEN", "")
OWNER = str(os.environ.get("CHAT_ID") or os.environ.get("TELEGRAM_CHAT_ID", "")).strip()
STATE_FILE = os.environ.get("STATE_FILE", "state.json")
RUN_SECONDS = int(float(os.environ.get("RUN_MINUTES", "0")) * 60) or int(os.environ.get("RUN_SECONDS", "275"))

HOSTS = [
    "https://data-api.binance.vision",
    "https://api.binance.com",
    "https://api1.binance.com",
    "https://api2.binance.com",
    "https://api3.binance.com",
    "https://api4.binance.com",
]
TF_MIN = {"1m": 1, "3m": 3, "5m": 5, "15m": 15}
FEE_PCT = 0.05            # комиссия на сторону, % (учитывается в статистике и бэктесте)

SWEEP_BARS = 50           # свип не старше N баров
MIN_PRIOR = 20            # минимум баров истории окна, чтобы уровень считался уровнем
MIN_LEVEL_AGE = 5         # сметаемый low должен быть сформирован минимум за N баров до свипа
MSS_BARS = 20             # MSS должен случиться не позже N баров после свипа
FVG_AGE = 12              # ретест FVG не позже N баров после его формирования
PIVOT_LOOK = 40           # как далеко назад искать структурный high

# фильтр качества: (макс. % пустых свечей, мин. медианный размер свечи в тиках,
#                   мин. размер стопа в тиках, макс. медианная доля теней, мин. объём 24ч в $)
QUALITY = {
    "off": None,
    "soft": (10.0, 3, 8, 0.85, 1_000_000),
    "mid": (5.0, 5, 12, 0.80, 3_000_000),
    "strict": (2.0, 8, 20, 0.75, 10_000_000),
}

DEFAULTS = {
    "enabled": True,
    "direction": "both",      # long / short / both
    "tfs": ["1m", "5m"],
    "rr": 2.0,
    "top_n": 60,
    "level_mode": "day",      # day (low дня UTC) / 24h (скользящие 24ч)
    "use_ref": True,          # подтверждение вторым активом
    "ref_symbol": "BTCUSDT",
    "windows_on": False,      # фильтр Silver Bullet окон (по времени Нью-Йорка)
    "win_london": True,       # 03:00–04:00 NY
    "win_ny_am": True,        # 10:00–11:00 NY
    "win_ny_pm": True,        # 14:00–15:00 NY
    "be_r": 0,                # перенос в безубыток на X R (0 = выкл)
    "entry_mode": "top",      # top = край FVG, mid = 50% FVG
    "sl_mode": "short",       # short = последний short-term low, sweep = low свипа
    "swing": 3,
    "quality": "mid",         # фильтр качества монет: off / soft / mid / strict
    "min_fvg_pct": 0.02,
    "min_risk_pct": 0.10,
    "max_risk_pct": 3.0,
    "max_hold_hours": 12,
    "bt_days": 7,
    "bt_coins": 20,
}

OPTIONS = {
    "direction": ["both", "long", "short"],
    "quality": ["off", "soft", "mid", "strict"],
    "rr": [1.0, 1.5, 2.0, 3.0],
    "top_n": [30, 60, 100, 150],
    "level_mode": ["day", "24h"],
    "ref_symbol": ["BTCUSDT", "ETHUSDT"],
    "be_r": [0, 1.0, 1.5],
    "entry_mode": ["top", "mid"],
    "sl_mode": ["short", "sweep"],
    "swing": [2, 3, 5],
    "bt_days": [3, 7, 14, 30, 90, 180, 365, 1000],
    "bt_coins": [20, 40, 60, 100, 150],
}
TOGGLES = ["enabled", "use_ref", "windows_on", "win_london", "win_ny_am", "win_ny_pm"]

STABLES = {"USDC", "FDUSD", "TUSD", "USDP", "DAI", "BUSD", "USDD", "EUR", "EURI", "AEUR", "GBP",
           "TRY", "BRL", "USD1", "XUSD", "PYUSD", "UST", "USDE", "RLUSD", "BFUSD", "USDS"}

LOCK = threading.RLock()
STATE = {}
CACHE = {}
SCANNED = {}
UNI = {"ts": 0, "list": []}
_host_idx = 0
_used_weight = 0
REQ_COUNT = [0]
_tls = threading.local()
BT_THREADS = []
BT_RUNNING = threading.Event()


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


# ───────────────────────────── утилиты ─────────────────────────────
def now_ms():
    return int(time.time() * 1000)


def fmt_price(p):
    if p is None:
        return "-"
    p = float(p)
    if p == 0:
        return "0"
    d = max(2, 5 - int(math.floor(math.log10(abs(p)))))
    return f"{p:.{min(d, 10)}f}"


def fmt_pct(x, sign=True):
    return f"{x:+.2f}%" if sign else f"{x:.2f}%"


def fmt_dur(ms):
    s = int(ms / 1000)
    if s < 60:
        return f"{s}с"
    m = s // 60
    if m < 60:
        return f"{m}м"
    h, m = divmod(m, 60)
    if h < 48:
        return f"{h}ч {m}м"
    return f"{h // 24}д {h % 24}ч"


def ftime(ms):
    return dt.datetime.fromtimestamp(ms / 1000, LOCAL_TZ).strftime("%d.%m %H:%M")


def ftime_short(ms):
    return dt.datetime.fromtimestamp(ms / 1000, LOCAL_TZ).strftime("%H:%M")


def esc(s):
    return str(s).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def in_windows(open_ms, P):
    if not P["windows_on"]:
        return True
    hh = dt.datetime.fromtimestamp(open_ms / 1000, NY_TZ).hour
    return bool((P["win_london"] and hh == 3) or (P["win_ny_am"] and hh == 10) or (P["win_ny_pm"] and hh == 14))


# ───────────────────────────── Binance ─────────────────────────────
def _session():
    s = getattr(_tls, "s", None)
    if s is None:
        s = requests.Session()
        s.headers["User-Agent"] = "Mozilla/5.0 (silver-bullet-bot)"
        _tls.s = s
    return s


class RateLimiter:
    """Ограничитель частоты запросов (запросов в секунду) для тяжёлых операций вроде бэктеста."""

    def __init__(self, rate):
        self.iv = 1.0 / rate
        self.next = time.time()
        self.lock = threading.Lock()

    def wait(self):
        with self.lock:
            now = time.time()
            t = max(now, self.next)
            self.next = t + self.iv
        if t > now:
            time.sleep(t - now)


BT_LIMITER = RateLimiter(40)


def bget(path, params=None):
    """GET к публичному API Binance с ротацией хостов и ретраями."""
    global _host_idx, _used_weight
    last = None
    for attempt in range(len(HOSTS) * 2):
        host = HOSTS[_host_idx % len(HOSTS)]
        lim = getattr(_tls, "limiter", None)
        if lim:
            lim.wait()
        try:
            r = _session().get(host + path, params=params, timeout=15)
            w = r.headers.get("x-mbx-used-weight-1m")
            if w and w.isdigit():
                _used_weight = int(w)
            if r.status_code == 200:
                REQ_COUNT[0] += 1
                if _used_weight > 5200:
                    time.sleep(5)
                return r.json()
            if r.status_code in (418, 429):
                time.sleep(min(30, 4 * (attempt + 1)))
                last = f"HTTP {r.status_code}"
                continue
            if r.status_code == 400:
                raise ValueError(f"HTTP 400 {path} {params}: {r.text[:120]}")
            _host_idx += 1
            last = f"HTTP {r.status_code}"
        except ValueError:
            raise
        except requests.RequestException as e:
            last = str(e)
            _host_idx += 1
            time.sleep(0.4)
    raise RuntimeError(f"Binance недоступен: {last}")


def get_klines(symbol, tf, start_ms=None, limit=1000):
    p = {"symbol": symbol, "interval": tf, "limit": limit}
    if start_ms is not None:
        p["startTime"] = int(start_ms)
    data = bget("/api/v3/klines", p)
    return [(int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4])) for k in data]


def fetch_range(symbol, tf, start_ms):
    out = []
    st = int(start_ms)
    while True:
        rows = get_klines(symbol, tf, st)
        if not rows:
            break
        out += rows
        if len(rows) < 1000:
            break
        st = rows[-1][0] + 1
    return out


def new_series(start):
    return {"t": [], "o": [], "h": [], "l": [], "c": [], "start": start}


def add_rows(S, rows, tfms, now):
    for r in rows:
        if r[0] + tfms > now:
            continue                     # свеча ещё не закрыта
        if S["t"] and r[0] <= S["t"][-1]:
            continue
        S["t"].append(r[0])
        S["o"].append(r[1])
        S["h"].append(r[2])
        S["l"].append(r[3])
        S["c"].append(r[4])


def need_start_ms(tf, mode, now):
    tfms = TF_MIN[tf] * 60000
    if mode == "day":
        st = (now // 86400000) * 86400000 - 3 * 3600000
    else:
        st = now - 27 * 3600000
    return min(st, now - 200 * tfms)


def load_series(sym, tf, mode, now):
    tfms = TF_MIN[tf] * 60000
    need = need_start_ms(tf, mode, now)
    S = CACHE.get((sym, tf))
    if S is None or need < S["start"] - tfms or not S["t"]:
        S = new_series(need)
        add_rows(S, fetch_range(sym, tf, need), tfms, now)
    else:
        nxt = S["t"][-1] + tfms
        if nxt + tfms <= now:
            add_rows(S, fetch_range(sym, tf, nxt), tfms, now)
    CACHE[(sym, tf)] = S
    return S


def min_volume(P):
    lv = QUALITY.get(P.get("quality", "off"))
    return lv[4] if lv else 0


def get_universe(top_n, min_vol=0):
    if not UNI.get("rows") or time.time() - UNI["ts"] > 1800:
        data = bget("/api/v3/ticker/24hr")
        rows = []
        for d in data:
            sym = d.get("symbol", "")
            if not sym.endswith("USDT"):
                continue
            base = sym[:-4]
            if base in STABLES or base.endswith(("DOWN", "BULL", "BEAR")):
                continue
            try:
                qv = float(d["quoteVolume"])
            except Exception:
                continue
            if qv > 0:
                rows.append((qv, sym))
        rows.sort(reverse=True)
        UNI["rows"] = rows[:500]
        UNI["ts"] = time.time()
    return [sym for qv, sym in UNI["rows"] if qv >= min_vol][:top_n]


TICKS = {}
_ticks_ts = [0.0]


def load_ticks():
    """Шаг цены (tickSize) каждой пары из exchangeInfo — нужен для фильтра качества."""
    if TICKS and time.time() - _ticks_ts[0] < 21600:
        return
    try:
        data = bget("/api/v3/exchangeInfo")
        for sy in data["symbols"]:
            for f in sy.get("filters", []):
                if f.get("filterType") == "PRICE_FILTER":
                    TICKS[sy["symbol"]] = float(f["tickSize"])
        _ticks_ts[0] = time.time()
    except Exception as e:
        log("ticks err", e)


def get_prices(symbols):
    if not symbols:
        return {}
    try:
        data = bget("/api/v3/ticker/price", {"symbols": json.dumps(sorted(set(symbols)), separators=(",", ":"))})
        return {d["symbol"]: float(d["price"]) for d in data}
    except Exception as e:
        log("prices err", e)
        return {}


# ───────────────────────────── стратегия ─────────────────────────────
def build_view(S, tf, direction, mode):
    """Вид серии для направления. Для SHORT цены инвертируются, и дальше везде работает логика LONG."""
    n = len(S["t"])
    if direction == "long":
        h, l, o, c = S["h"], S["l"], S["o"], S["c"]
        sgn = 1
    else:
        h = [-x for x in S["l"]]
        l = [-x for x in S["h"]]
        o = [-x for x in S["o"]]
        c = [-x for x in S["c"]]
        sgn = -1
    INF = float("inf")
    pmin = [INF] * n
    pidx = [-1] * n
    pcnt = [0] * n
    t = S["t"]
    if mode == "day":
        cur = None
        m, mi, cnt = INF, -1, 0
        for k in range(n):
            d = t[k] // 86400000
            if d != cur:
                cur, m, mi, cnt = d, INF, -1, 0
            pmin[k], pidx[k], pcnt[k] = m, mi, cnt
            if l[k] < m:
                m, mi = l[k], k
            cnt += 1
    else:
        L = 1440 // TF_MIN[tf]
        dq = deque()
        for k in range(n):
            while dq and dq[0] < k - L:
                dq.popleft()
            if dq:
                pmin[k], pidx[k] = l[dq[0]], dq[0]
            pcnt[k] = min(k, L)
            while dq and l[dq[-1]] >= l[k]:
                dq.pop()
            dq.append(k)
    return {"t": t, "o": o, "h": h, "l": l, "c": c, "pmin": pmin, "pidx": pidx, "pcnt": pcnt,
            "sgn": sgn, "n": n}


def _piv_hi(V, p, sw):
    h = V["h"]
    x = h[p]
    for j in range(p - sw, p):
        if h[j] >= x:
            return False
    for j in range(p + 1, p + sw + 1):
        if h[j] > x:
            return False
    return True


def _piv_lo(V, p, sw):
    l = V["l"]
    x = l[p]
    for j in range(p - sw, p):
        if l[j] <= x:
            return False
    for j in range(p + 1, p + sw + 1):
        if l[j] < x:
            return False
    return True


def find_pivot(V, kind, hi_idx, lo_idx, sw):
    """Последний пивот (kind='h'|'l') с индексом в [lo_idx, hi_idx]."""
    fn = _piv_hi if kind == "h" else _piv_lo
    hi_idx = min(hi_idx, V["n"] - 1 - sw)
    lo_idx = max(lo_idx, sw)
    for p in range(hi_idx, lo_idx - 1, -1):
        if fn(V, p, sw):
            return p
    return -1


def ref_bos(R, j0, j1, sw):
    """Был ли BOS вверх на втором активе в диапазоне баров [j0, j1]."""
    h, c = R["h"], R["c"]
    for j in range(max(j0, sw + 2), min(j1, R["n"] - 1) + 1):
        p = find_pivot(R, "h", j - 1 - sw, j - PIVOT_LOOK, sw)
        if p >= 0 and c[j] > h[p] and c[j - 1] <= h[p]:
            return True
    return False


def infer_tick(V, a, t):
    vals = sorted(set(V["o"][a:t + 1] + V["h"][a:t + 1] + V["l"][a:t + 1] + V["c"][a:t + 1]))
    diffs = [y - x for x, y in zip(vals, vals[1:]) if y - x > 0]
    return min(diffs) if diffs else None


def quality_ok(V, t, tick, E, sl, P):
    """Отсев «плохих» монет: пустые свечи, слишком грубый график, стоп на уровне шума, рваные тени."""
    lv = QUALITY.get(P.get("quality", "off"))
    if not lv:
        return True
    flat_max, med_min, stop_min, wick_max, _ = lv
    a = max(0, t - 199)
    n = t - a + 1
    if n < 60:
        return True
    h, l, o, c = V["h"], V["l"], V["o"], V["c"]
    if not tick:
        tick = infer_tick(V, a, t)
    if not tick:
        return False
    flat = sum(1 for k in range(a, t + 1) if h[k] <= l[k])
    if flat / n * 100 > flat_max:
        return False
    rngs = sorted(h[k] - l[k] for k in range(a, t + 1) if h[k] > l[k])
    if not rngs or rngs[len(rngs) // 2] / tick < med_min:
        return False
    if (E - sl) / tick < stop_min:
        return False
    ws = sorted((h[k] - l[k] - abs(c[k] - o[k])) / (h[k] - l[k]) for k in range(a, t + 1) if h[k] > l[k])
    return ws[len(ws) // 2] <= wick_max


def detect(V, R, t, P, tick=None):
    """Ищет сетап Silver Bullet на закрытом баре t. Возвращает dict сигнала или None."""
    if t < 30:
        return None
    sw = P["swing"]
    h, l, o, c = V["h"], V["l"], V["o"], V["c"]
    pm, pc, pi = V["pmin"], V["pcnt"], V["pidx"]
    sgn = V["sgn"]

    # 1) свип: последний бар, обновивший low (дня)
    s = -1
    for k in range(t, max(t - SWEEP_BARS, 1) - 1, -1):
        if pc[k] >= MIN_PRIOR and l[k] < pm[k]:
            s = k
            break
    if s < 0:
        return None
    a, g, k = s, 0, s - 1
    while k >= 1 and g <= 2:           # начало серии новых лоу (свип уровня)
        if pc[k] >= MIN_PRIOR and l[k] < pm[k]:
            a, g = k, 0
        else:
            g += 1
        k -= 1
    level, level_idx = pm[a], pi[a]
    if level_idx < 0 or a - level_idx < MIN_LEVEL_AGE:
        return None

    # 2) MSS: закрытие выше последнего структурного high перед свипом
    p = find_pivot(V, "h", s - sw, s - PIVOT_LOOK, sw)
    if p < 0:
        return None
    m = -1
    for k in range(s + 1, min(t, s + MSS_BARS) + 1):
        if c[k] > h[p]:
            m = k
            break
    if m < 0:
        return None

    # 2b) второй актив: BOS в том же направлении
    ref_ok = None
    if P["use_ref"]:
        if R is None or R["n"] < 30:
            return None
        j0 = bisect.bisect_left(R["t"], V["t"][a])
        j1 = bisect.bisect_right(R["t"], V["t"][t]) - 1
        ref_ok = ref_bos(R, j0, j1, sw)
        if not ref_ok:
            return None

    # 3) breaker: последняя "бычья" свеча у структурного high (бывший медвежий OB), пробитая вверх
    bb = p
    for k in range(p, max(p - 3, 0) - 1, -1):
        if c[k] > o[k]:
            bb = k
            break
    bb_hi, bb_lo = h[bb], l[bb]
    b = -1
    for k in range(s + 1, m + 1):
        if c[k] > bb_hi:
            b = k
            break
    if b < 0:
        return None

    # 4) FVG: бычий гэп (c1..c3) после/во время пробоя, первый ретест
    found = None
    top_c2 = min(t - 2, m + 3)
    for c2 in range(top_c2, max(s + 1, b - 1) - 1, -1):
        c1, c3 = c2 - 1, c2 + 1
        if c1 < s or c[c2] <= o[c2]:
            continue
        gl, gu = h[c1], l[c3]
        if gu <= gl or (gu - gl) / abs(gu) * 100 < P["min_fvg_pct"]:
            continue
        if t - c3 > FVG_AGE:
            continue
        E = gu if P["entry_mode"] == "top" else (gl + gu) / 2
        touched = any(l[j] <= E for j in range(c3 + 1, t))
        broken = any(c[j] < gl for j in range(c3 + 1, t))
        if touched or broken:
            continue
        if l[t] <= E and c[t] > gl:
            found = (c1, c2, c3, gl, gu, E)
            break
    if not found:
        return None
    c1, c2, c3, gl, gu, E = found

    # 5) SL / TP
    sw2 = max(1, sw - 1)
    if P["sl_mode"] == "short":
        q = find_pivot(V, "l", min(c1, t - sw2), s, sw2)
        sl = min(l[q:t]) if q >= 0 else l[s]
    else:
        sl = l[s]
    if sl >= E:
        return None
    risk_pct = (E - sl) / abs(E) * 100
    if risk_pct < P["min_risk_pct"] or risk_pct > P["max_risk_pct"]:
        return None
    tp = E + P["rr"] * (E - sl)
    if l[t] <= sl or h[t] >= tp:
        return None
    if not quality_ok(V, t, tick, E, sl, P):
        return None

    def zone(x, y):
        a_, b_ = sgn * x, sgn * y
        return (min(a_, b_), max(a_, b_))

    return {
        "dir": "long" if sgn == 1 else "short",
        "s": s, "a": a, "p": p, "bb": bb, "b": b, "m": m, "c1": c1, "c2": c2, "c3": c3, "t": t,
        "level": sgn * level, "level_idx": level_idx, "sweep_px": sgn * l[s], "struct_px": sgn * h[p],
        "bb_zone": zone(bb_lo, bb_hi), "fvg_zone": zone(gl, gu),
        "entry": sgn * E, "sl": sgn * sl, "tp": sgn * tp, "rr": P["rr"], "risk_pct": risk_pct,
        "ref_ok": ref_ok,
    }


# ───────────────────────────── сделки ─────────────────────────────
def step_trade(tr, hi, lo):
    """Один шаг сопровождения сделки на свече. SL проверяется раньше TP (консервативно)."""
    d = 1 if tr["dir"] == "long" else -1
    if (d == 1 and lo <= tr["sl"]) or (d == -1 and hi >= tr["sl"]):
        return ("BE" if tr.get("be_done") else "SL"), tr["sl"]
    if (d == 1 and hi >= tr["tp"]) or (d == -1 and lo <= tr["tp"]):
        return "TP", tr["tp"]
    if tr.get("be_r", 0) > 0 and not tr.get("be_done"):
        trig = tr["entry"] + d * tr["be_r"] * abs(tr["entry"] - tr["sl0"])
        if (d == 1 and hi >= trig) or (d == -1 and lo <= trig):
            tr["be_done"] = True
            tr["sl"] = tr["entry"]
    return None


def finalize(tr, result, exit_px, ts):
    d = 1 if tr["dir"] == "long" else -1
    gross = d * (exit_px - tr["entry"]) / tr["entry"] * 100
    net = gross - 2 * FEE_PCT
    tr.update(result=result, exit=exit_px, close_ts=ts, pnl=net, r=net / tr["risk_pct"])
    return tr


def category(tr):
    r = tr["result"]
    if r == "TP":
        return "win"
    if r == "SL":
        return "loss"
    if r == "BE":
        return "be"
    return "win" if tr["pnl"] > 0 else "loss"


def calc_stats(trs):
    n = len(trs)
    cats = [category(t) for t in trs]
    wins, losses, bes = cats.count("win"), cats.count("loss"), cats.count("be")
    gp = sum(t["pnl"] for t in trs if t["pnl"] > 0)
    gl = -sum(t["pnl"] for t in trs if t["pnl"] < 0)
    res = {
        "n": n, "wins": wins, "losses": losses, "be": bes,
        "tp": sum(1 for t in trs if t["result"] == "TP"),
        "sl": sum(1 for t in trs if t["result"] == "SL"),
        "to": sum(1 for t in trs if t["result"] == "TO"),
        "wr": (wins / (wins + losses) * 100) if wins + losses else 0.0,
        "pnl": sum(t["pnl"] for t in trs), "r": sum(t["r"] for t in trs),
        "pf": (gp / gl) if gl > 0 else (float("inf") if gp > 0 else 0.0),
        "best": max((t["r"] for t in trs), default=0.0), "worst": min((t["r"] for t in trs), default=0.0),
    }
    for d in ("long", "short"):
        sub = [t for t in trs if t["dir"] == d]
        w = sum(1 for t in sub if category(t) == "win")
        lo = sum(1 for t in sub if category(t) == "loss")
        res[d] = (len(sub), (w / (w + lo) * 100) if w + lo else 0.0, sum(t["r"] for t in sub))
    return res


# ───────────────────────────── график ─────────────────────────────
def make_chart(sym, tf, S, sig, title_suffix=""):
    from matplotlib.figure import Figure
    from matplotlib.backends.backend_agg import FigureCanvasAgg
    from matplotlib.patches import Rectangle

    t = sig["t"]
    i0 = max(0, min(sig["level_idx"], sig["p"]) - 6)
    i0 = max(i0, sig["s"] - 45, t - 110)
    pad = 14
    X = lambda i: i - i0
    fig = Figure(figsize=(9, 6.2), dpi=110, facecolor="white")
    FigureCanvasAgg(fig)
    ax = fig.add_subplot(111)
    ax.set_facecolor("white")
    lows, highs = [], []
    for i in range(i0, t + 1):
        o_, h_, l_, c_ = S["o"][i], S["h"][i], S["l"][i], S["c"][i]
        lows.append(l_)
        highs.append(h_)
        col = "#2f9e6e" if c_ >= o_ else "#111111"
        ax.plot([X(i), X(i)], [l_, h_], color=col, lw=1, zorder=3)
        body = max(abs(c_ - o_), (max(highs) - min(lows)) * 0.0015)
        ax.add_patch(Rectangle((X(i) - 0.32, min(o_, c_)), 0.64, body, fc=col, ec=col, zorder=4))
    E, SL, TP = sig["entry"], sig["sl"], sig["tp"]
    long_ = sig["dir"] == "long"
    ymin = min(min(lows), SL, TP)
    ymax = max(max(highs), SL, TP)
    mg = (ymax - ymin) * 0.06
    ax.set_ylim(ymin - mg, ymax + mg)
    ax.set_xlim(-1, X(t) + pad + 1)
    rng = ymax - ymin

    # уровень свипа
    ax.hlines(sig["level"], X(sig["level_idx"]), X(sig["s"]) + 0.5, colors="#555555", linestyles=":", lw=1.3, zorder=2)
    ax.text(X(sig["level_idx"]), sig["level"], ("LOW дня" if long_ else "HIGH дня"), fontsize=8, color="#555555",
            va="top" if long_ else "bottom", ha="left")
    ax.scatter([X(sig["s"])], [sig["sweep_px"]], marker="v" if long_ else "^", s=46, color="#d9822b", zorder=6)
    ax.text(X(sig["s"]), sig["sweep_px"], " SWEEP", fontsize=8, color="#d9822b", va="top" if long_ else "bottom")
    # breaker
    z0, z1 = sig["bb_zone"]
    ax.add_patch(Rectangle((X(sig["bb"]) - 0.5, z0), X(sig["m"]) - X(sig["bb"]) + 1, z1 - z0, fill=False, ec="#5b6bd6",
                           ls="--", lw=1.2, zorder=2))
    ax.text(X(sig["bb"]), z1 if long_ else z0, "BB", fontsize=8, color="#5b6bd6", va="bottom" if long_ else "top")
    # MSS
    ax.hlines(sig["struct_px"], X(sig["p"]), X(sig["m"]) + 0.5, colors="#1c7c54", linestyles="-", lw=1.1, zorder=2)
    ax.text(X(sig["m"]), sig["struct_px"], " MSS", fontsize=8, color="#1c7c54", va="bottom" if long_ else "top")
    # FVG
    f0, f1 = sig["fvg_zone"]
    ax.add_patch(Rectangle((X(sig["c1"]) - 0.4, f0), X(t) - X(sig["c1"]) + 0.8, f1 - f0, fc="#2f9e6e", alpha=0.28,
                           ec="none", zorder=1))
    ax.text(X(sig["c1"]), f1 if long_ else f0, "FVG", fontsize=8, color="#1c7c54", va="bottom" if long_ else "top")
    # позиция
    ax.add_patch(Rectangle((X(t) + 0.5, min(E, TP)), pad, abs(TP - E), fc="#cfeadf", alpha=0.85, ec="none", zorder=1))
    ax.add_patch(Rectangle((X(t) + 0.5, min(E, SL)), pad, abs(E - SL), fc="#f4d3d3", alpha=0.85, ec="none", zorder=1))
    ax.hlines(E, X(t) - 0.5, X(t) + pad + 0.5, colors="#333333", lw=1.1, zorder=5)
    ax.text(X(t) + pad + 0.6, E, f" ENTRY {fmt_price(E)}", fontsize=8, va="center", color="#333333")
    ax.text(X(t) + pad + 0.6, TP, f" TP {fmt_price(TP)}", fontsize=8, va="center", color="#1c7c54")
    ax.text(X(t) + pad + 0.6, SL, f" SL {fmt_price(SL)}", fontsize=8, va="center", color="#b03030")
    ax.text(X(t) + 0.8, (E + TP) / 2, f"MGD {'▲' if long_ else '▼'} {sig['rr']:g}R", fontsize=10, color="#1c7c54",
            weight="bold", va="center")
    # оси
    ticks = list(range(i0, t + 1, max(1, (t - i0) // 6)))
    ax.set_xticks([X(i) for i in ticks])
    ax.set_xticklabels([ftime_short(S["t"][i]) for i in ticks], fontsize=8)
    ax.tick_params(axis="y", labelsize=8)
    ax.yaxis.tick_right()
    for sp in ("top", "left"):
        ax.spines[sp].set_visible(False)
    ax.set_title(f"{sym} · {tf} · {'LONG' if long_ else 'SHORT'} · MGD Silver Bullet {title_suffix}  (время UTC+5)",
                 fontsize=10, loc="left")
    fig.subplots_adjust(left=0.03, right=0.9, top=0.93, bottom=0.07)
    buf = io.BytesIO()
    fig.savefig(buf, format="png")
    return buf.getvalue()


def make_equity_chart(trades, title):
    from matplotlib.figure import Figure
    from matplotlib.backends.backend_agg import FigureCanvasAgg
    trades = sorted(trades, key=lambda x: x["close_ts"])
    eq, cur = [0.0], 0.0
    for t in trades:
        cur += t["r"]
        eq.append(cur)
    fig = Figure(figsize=(8, 4), dpi=110, facecolor="white")
    FigureCanvasAgg(fig)
    ax = fig.add_subplot(111)
    ax.plot(range(len(eq)), eq, color="#2f9e6e", lw=1.6)
    ax.axhline(0, color="#999999", lw=0.8)
    ax.fill_between(range(len(eq)), eq, 0, where=[e >= 0 for e in eq], color="#2f9e6e", alpha=0.15)
    ax.fill_between(range(len(eq)), eq, 0, where=[e < 0 for e in eq], color="#b03030", alpha=0.15)
    ax.set_title(title, fontsize=10, loc="left")
    ax.set_xlabel("сделки", fontsize=8)
    ax.set_ylabel("R", fontsize=8)
    ax.tick_params(labelsize=8)
    for sp in ("top", "right"):
        ax.spines[sp].set_visible(False)
    buf = io.BytesIO()
    fig.tight_layout()
    fig.savefig(buf, format="png")
    return buf.getvalue()


# ───────────────────────────── Telegram ─────────────────────────────
def tg(method, **params):
    try:
        r = requests.post(f"https://api.telegram.org/bot{TOKEN}/{method}", json=params, timeout=30)
        return r.json()
    except Exception as e:
        log("tg err", method, e)
        return {"ok": False, "description": str(e)}


def tg_photo(chat, png, caption, reply_markup=None):
    data = {"chat_id": chat, "caption": caption[:1024], "parse_mode": "HTML"}
    if reply_markup:
        data["reply_markup"] = json.dumps(reply_markup)
    try:
        r = requests.post(f"https://api.telegram.org/bot{TOKEN}/sendPhoto", data=data,
                          files={"photo": ("chart.png", png, "image/png")}, timeout=60)
        return r.json()
    except Exception as e:
        log("photo err", e)
        return {"ok": False}


def send(text, kb=None, chat=None):
    chat = chat or OWNER
    if not chat:
        return {}
    p = {"chat_id": chat, "text": text[:4000], "parse_mode": "HTML", "disable_web_page_preview": True}
    if kb:
        p["reply_markup"] = kb
    return tg("sendMessage", **p)


def edit(cb, text, kb=None):
    msg = cb.get("message") or {}
    p = {"chat_id": msg["chat"]["id"], "message_id": msg["message_id"], "text": text[:4000],
         "parse_mode": "HTML", "disable_web_page_preview": True}
    if kb:
        p["reply_markup"] = kb
    r = tg("editMessageText", **p)
    if not r.get("ok") and "not modified" not in str(r.get("description", "")):
        send(text, kb, msg["chat"]["id"])


def KB(rows):
    return {"inline_keyboard": [[{"text": t, "callback_data": d} for t, d in row] for row in rows]}


# ───────────────────────────── состояние ─────────────────────────────
def load_state():
    try:
        with open(STATE_FILE, encoding="utf-8") as f:
            st = json.load(f)
    except Exception:
        st = {}
    s = st.setdefault("settings", {})
    for k, v in DEFAULTS.items():
        s.setdefault(k, v)
    st.setdefault("offset", 0)
    st.setdefault("open", [])
    st.setdefault("closed", [])
    st.setdefault("seen", {})
    st.setdefault("resets", {})
    for k in ("24h", "7d", "all"):
        st["resets"].setdefault(k, 0)
    st.setdefault("next_id", 1)
    return st


def save_state():
    with LOCK:
        st = dict(STATE)
        st["closed"] = STATE["closed"][-5000:]
        cutoff = now_ms() - 3 * 86400000
        st["seen"] = {k: v for k, v in STATE["seen"].items() if v > cutoff}
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(st, f, ensure_ascii=False, separators=(",", ":"))
        os.replace(tmp, STATE_FILE)


def settings():
    with LOCK:
        return dict(STATE["settings"])


# ───────────────────────────── сканер ─────────────────────────────
def ref_for(sym, P):
    r = P["ref_symbol"]
    if sym == r:
        return "ETHUSDT" if r == "BTCUSDT" else "BTCUSDT"
    return r


def catchup_bars(tf):
    return max(1, 10 // TF_MIN[tf])


def scan_symbol(sym, tf, P, now, refviews):
    S = load_series(sym, tf, P["level_mode"], now)
    n = len(S["t"])
    if n < 60:
        return []
    if SCANNED.get((sym, tf)) == S["t"][-1]:
        return []
    SCANNED[(sym, tf)] = S["t"][-1]
    out = []
    dirs = ["long", "short"] if P["direction"] == "both" else [P["direction"]]
    for d in dirs:
        V = build_view(S, tf, d, P["level_mode"])
        R = refviews.get((ref_for(sym, P), tf, d)) if P["use_ref"] else None
        for t in range(max(60, n - catchup_bars(tf)), n):
            sig = detect(V, R, t, P, TICKS.get(sym))
            if sig and in_windows(S["t"][t], P):
                sig.update(sym=sym, tf=tf, t_open=S["t"][t], t_close=S["t"][t] + TF_MIN[tf] * 60000,
                           key=f"{sym}|{tf}|{d}|{S['t'][sig['s']]}|{S['t'][sig['c2']]}")
                out.append((sig, S))
    return out


def build_refviews(P, now):
    views = {}
    if not P["use_ref"]:
        return views
    dirs = ["long", "short"] if P["direction"] == "both" else [P["direction"]]
    for rs in ("BTCUSDT", "ETHUSDT"):
        for tf in P["tfs"]:
            try:
                S = load_series(rs, tf, P["level_mode"], now)
            except Exception as e:
                log("ref err", rs, tf, e)
                continue
            for d in dirs:
                views[(rs, tf, d)] = build_view(S, tf, d, P["level_mode"])
    return views


def signal_caption(sig):
    long_ = sig["dir"] == "long"
    e, sl, tp = sig["entry"], sig["sl"], sig["tp"]
    ref = ref_for(sig["sym"], settings())
    lines = [
        f"{'🟢' if long_ else '🔴'} <b>{'LONG' if long_ else 'SHORT'} · {sig['sym']}</b> · {sig['tf']}",
        "<i>MGD Silver Bullet</i>",
        "",
        f"📍 Вход: <code>{fmt_price(e)}</code>",
        f"🛑 SL: <code>{fmt_price(sl)}</code> ({fmt_pct(-sig['risk_pct'])})",
        f"🎯 TP: <code>{fmt_price(tp)}</code> ({fmt_pct(sig['risk_pct'] * sig['rr'])}) · RR 1:{sig['rr']:g}",
        "",
        "<b>Почему вход:</b>",
        f"1️⃣ Свип {'LOW' if long_ else 'HIGH'} дня <code>{fmt_price(sig['level'])}</code>",
        f"2️⃣ MSS {'вверх' if long_ else 'вниз'}" + (f" + {ref[:-4]} подтвердил BOS" if sig.get("ref_ok") else ""),
        f"3️⃣ Breaker <code>{fmt_price(sig['bb_zone'][0])}–{fmt_price(sig['bb_zone'][1])}</code>",
        f"4️⃣ Ретест FVG <code>{fmt_price(sig['fvg_zone'][0])}–{fmt_price(sig['fvg_zone'][1])}</code>",
    ]
    return "\n".join(lines)


def emit_signal(sig, S):
    with LOCK:
        if sig["key"] in STATE["seen"]:
            return
        STATE["seen"][sig["key"]] = now_ms()
        if any(t["sym"] == sig["sym"] and t["dir"] == sig["dir"] for t in STATE["open"]):
            return
        P = STATE["settings"]
        tr = {
            "id": STATE["next_id"], "sym": sig["sym"], "dir": sig["dir"], "tf": sig["tf"],
            "entry": sig["entry"], "sl": sig["sl"], "sl0": sig["sl"], "tp": sig["tp"], "rr": sig["rr"],
            "risk_pct": sig["risk_pct"], "open_ts": sig["t_close"], "last_ms": sig["t_close"],
            "be_r": P["be_r"], "be_done": False,
        }
        STATE["next_id"] += 1
        STATE["open"].append(tr)
    log("SIGNAL", sig["sym"], sig["tf"], sig["dir"], fmt_price(sig["entry"]))
    try:
        png = make_chart(sig["sym"], sig["tf"], S, sig)
        r = tg_photo(OWNER, png, signal_caption(sig))
        if not r.get("ok"):
            send(signal_caption(sig))
    except Exception:
        traceback.print_exc()
        send(signal_caption(sig))


def track_trade(tr, now):
    """Сопровождение открытой сделки по 1m свечам. Возвращает True, если сделка закрыта."""
    rows = fetch_range(tr["sym"], "1m", tr["last_ms"])
    done = None
    last_close = None
    for r in rows:
        if r[0] + 60000 > now:
            break
        res = step_trade(tr, r[2], r[3])
        tr["last_ms"] = r[0] + 60000
        last_close = r[4]
        if res:
            finalize(tr, res[0], res[1], r[0] + 60000)
            done = True
            break
    if not done:
        maxh = settings()["max_hold_hours"] * 3600000
        if now - tr["open_ts"] > maxh and last_close:
            finalize(tr, "TO", last_close, now)
            done = True
    return bool(done)


def close_message(tr):
    icon = {"TP": "✅ TAKE PROFIT", "SL": "❌ STOP LOSS", "BE": "⚖️ БЕЗУБЫТОК", "TO": "⏱ ТАЙМ-АУТ"}[tr["result"]]
    return (f"{icon}\n{'🟢 LONG' if tr['dir'] == 'long' else '🔴 SHORT'} <b>{tr['sym']}</b> · {tr['tf']}\n"
            f"Вход <code>{fmt_price(tr['entry'])}</code> → выход <code>{fmt_price(tr['exit'])}</code>\n"
            f"Результат: <b>{fmt_pct(tr['pnl'])}</b> ({tr['r']:+.2f}R, с комиссией) · держали {fmt_dur(tr['close_ts'] - tr['open_ts'])}")


def update_open_trades(now):
    with LOCK:
        trades = list(STATE["open"])
    if not trades:
        return
    with ThreadPoolExecutor(6) as ex:
        results = list(ex.map(lambda t: _safe_track(t, now), trades))
    for tr, closed in zip(trades, results):
        if closed:
            with LOCK:
                if tr in STATE["open"]:
                    STATE["open"].remove(tr)
                    STATE["closed"].append(tr)
            send(close_message(tr))


def _safe_track(tr, now):
    try:
        return track_trade(tr, now)
    except Exception as e:
        log("track err", tr["sym"], e)
        return False


def cycle():
    now = now_ms()
    P = settings()
    update_open_trades(now)
    if not P["enabled"]:
        return
    load_ticks()
    syms = get_universe(P["top_n"], min_volume(P))
    refviews = build_refviews(P, now)
    jobs = [(s, tf) for s in syms for tf in P["tfs"]]

    def work(job):
        try:
            return scan_symbol(job[0], job[1], P, now, refviews)
        except Exception as e:
            log("scan err", job, e)
            return []

    found = []
    with ThreadPoolExecutor(8) as ex:
        for res in ex.map(work, jobs):
            found += res
    found.sort(key=lambda x: x[0]["t_close"])
    for sig, S in found:
        emit_signal(sig, S)
    log(f"цикл: {len(syms)} монет × {len(P['tfs'])} TF, сигналов {len(found)}, открыто {len(STATE['open'])}")


# ───────────────────────────── бэктест ─────────────────────────────
BT_DATA = {}      # (symbol, tf) -> компактные массивы истории; повторные бэктесты не качают заново
BT_CTX = {}       # контекст для процессов-вычислителей (наследуется через fork)


def _bt_append(D, rows, tfms, now):
    for r in rows:
        if r[0] + tfms > now:
            continue
        if len(D["t"]) and r[0] <= D["t"][-1]:
            continue
        D["t"].append(r[0])
        D["o"].append(r[1])
        D["h"].append(r[2])
        D["l"].append(r[3])
        D["c"].append(r[4])


def bt_load(sym, tf, since_ms, now):
    """История для бэктеста с кэшем в памяти и ограничением частоты запросов."""
    tfms = TF_MIN[tf] * 60000
    need = since_ms - 30 * 3600000
    D = BT_DATA.get((sym, tf))
    _tls.limiter = BT_LIMITER
    try:
        if D is None or need < D["start"] - tfms or not len(D["t"]):
            D = {"start": need, "t": array("q"), "o": array("d"), "h": array("d"), "l": array("d"), "c": array("d")}
            _bt_append(D, fetch_range(sym, tf, need), tfms, now)
        else:
            nxt = D["t"][-1] + tfms
            if nxt + tfms <= now:
                _bt_append(D, fetch_range(sym, tf, nxt), tfms, now)
    finally:
        _tls.limiter = None
    BT_DATA[(sym, tf)] = D
    return D


def D_to_S(D):
    return {"t": D["t"].tolist(), "o": D["o"].tolist(), "h": D["h"].tolist(), "l": D["l"].tolist(),
            "c": D["c"].tolist(), "start": D["start"]}


def backtest_series(sym, tf, S, P, since_ms, refcache):
    """Чистое вычисление: сделки бэктеста по готовой серии свечей (можно запускать в отдельном процессе)."""
    tfms = TF_MIN[tf] * 60000
    n = len(S["t"])
    if n < 100:
        return []
    t0 = max(60, bisect.bisect_left(S["t"], since_ms))
    out = []
    dirs = ["long", "short"] if P["direction"] == "both" else [P["direction"]]
    for d in dirs:
        V = build_view(S, tf, d, P["level_mode"])
        R = refcache.get((ref_for(sym, P), tf, d)) if P["use_ref"] else None
        pm, pc, lo = V["pmin"], V["pcnt"], V["l"]
        lnl, last = [-10 ** 9] * n, -10 ** 9
        for k in range(n):                 # последний бар, обновивший low дня: быстрый отсев без свипа
            if pc[k] >= MIN_PRIOR and lo[k] < pm[k]:
                last = k
            lnl[k] = last
        busy_until = -1
        for t in range(t0, n - 1):
            if t <= busy_until or lnl[t] < t - SWEEP_BARS:
                continue
            sig = detect(V, R, t, P, TICKS.get(sym))
            if not sig or not in_windows(S["t"][t], P):
                continue
            tr = {"sym": sym, "dir": d, "tf": tf, "entry": sig["entry"], "sl": sig["sl"], "sl0": sig["sl"],
                  "tp": sig["tp"], "rr": sig["rr"], "risk_pct": sig["risk_pct"], "be_r": P["be_r"],
                  "be_done": False, "open_ts": S["t"][t] + tfms}
            maxbars = int(P["max_hold_hours"] * 3600000 / tfms)
            closed = False
            for k in range(t + 1, min(n, t + 1 + maxbars)):
                res = step_trade(tr, S["h"][k], S["l"][k])
                if res:
                    finalize(tr, res[0], res[1], S["t"][k] + tfms)
                    busy_until = k
                    closed = True
                    break
            else:
                if t + maxbars < n:
                    finalize(tr, "TO", S["c"][t + maxbars], S["t"][t + maxbars] + tfms)
                    busy_until = t + maxbars
                    closed = True
            if closed:
                out.append(tr)
    return out


def backtest_symbol(sym, tf, P, since_ms, now, refcache):
    return backtest_series(sym, tf, D_to_S(bt_load(sym, tf, since_ms, now)), P, since_ms, refcache)


def _bt_compute(sym, tf, D):
    try:
        return backtest_series(sym, tf, D_to_S(D), BT_CTX["P"], BT_CTX["since"], BT_CTX["ref"])
    except Exception as e:
        log("bt compute err", sym, tf, e)
        return []


def run_backtest(P, days, coins, deadline=None):
    now = now_ms()
    since = now - days * 86400000
    load_ticks()
    syms = get_universe(coins, min_volume(P))
    refcache = {}
    if P["use_ref"]:
        dirs = ["long", "short"] if P["direction"] == "both" else [P["direction"]]
        for rs in ("BTCUSDT", "ETHUSDT"):
            for tf in P["tfs"]:
                S = D_to_S(bt_load(rs, tf, since, now))
                for d in dirs:
                    refcache[(rs, tf, d)] = build_view(S, tf, d, P["level_mode"])
    jobs = [(s, tf) for s in syms for tf in P["tfs"]]
    BT_CTX.clear()
    BT_CTX.update(P=P, since=since, ref=refcache)
    pool = None
    try:                                   # вычисления в нескольких процессах (по числу ядер)
        pool = ProcessPoolExecutor(max_workers=max(1, min(os.cpu_count() or 1, 8)),
                                   mp_context=multiprocessing.get_context("fork"))
    except Exception as e:
        log("нет пула процессов, считаю в потоках:", e)
    skipped = []

    def fetch(job):
        if deadline and time.time() > deadline:
            return job, None
        try:
            return job, bt_load(job[0], job[1], since, now)
        except Exception as e:
            log("bt fetch err", job, e)
            return job, None

    trades, futs = [], []
    with ThreadPoolExecutor(24) as ex:
        for fu in as_completed([ex.submit(fetch, j) for j in jobs]):
            job, D = fu.result()
            if D is None:
                skipped.append(job)
                continue
            if pool:
                futs.append(pool.submit(_bt_compute, job[0], job[1], D))
            else:
                trades += _bt_compute(job[0], job[1], D)
    for f in futs:
        try:
            trades += f.result()
        except Exception as e:
            log("bt worker err", e)
    if pool:
        pool.shutdown()
    return trades, syms, len(skipped), len(jobs)


def backtest_report(trades, P, days, coins, skipped=0, total=0, info=""):
    head = (f"🧪 <b>Бэктест MGD Silver Bullet</b>\n{days} дн. · топ-{coins} монет · TF {', '.join(P['tfs'])} · "
            f"RR 1:{P['rr']:g} · фильтр качества: {lbl('quality', P['quality'])} · комиссия {FEE_PCT * 2:.2f}% круг\n")
    if not trades:
        return head + "\nСделок не найдено (попробуйте увеличить период/число монет или ослабить фильтры)."
    st = calc_stats(trades)
    pf = "∞" if st["pf"] == float("inf") else f"{st['pf']:.2f}"
    eq, peak, mdd, cur = [], 0.0, 0.0, 0.0
    for t in sorted(trades, key=lambda x: x["close_ts"]):
        cur += t["r"]
        peak = max(peak, cur)
        mdd = max(mdd, peak - cur)
    lines = [head,
             f"Сделок: <b>{st['n']}</b> · ✅ {st['wins']} · ❌ {st['losses']} · ⚖️ {st['be']}",
             f"Winrate: <b>{st['wr']:.1f}%</b> · Profit factor: <b>{pf}</b>",
             f"Итого: <b>{st['r']:+.1f}R</b> ({st['pnl']:+.1f}%) · ср. {st['r'] / st['n']:+.2f}R/сделка",
             f"Макс. просадка: {mdd:.1f}R · лучшая {st['best']:+.1f}R · худшая {st['worst']:+.1f}R",
             f"LONG: {st['long'][0]} (WR {st['long'][1]:.0f}%, {st['long'][2]:+.1f}R) · "
             f"SHORT: {st['short'][0]} (WR {st['short'][1]:.0f}%, {st['short'][2]:+.1f}R)"]
    for tf in P["tfs"]:
        sub = [t for t in trades if t["tf"] == tf]
        if sub:
            s2 = calc_stats(sub)
            lines.append(f"• {tf}: {s2['n']} сд., WR {s2['wr']:.0f}%, {s2['r']:+.1f}R")
    by = {}
    for t in trades:
        by[t["sym"]] = by.get(t["sym"], 0.0) + t["r"]
    rank = sorted(by.items(), key=lambda x: x[1], reverse=True)
    if len(rank) >= 2:
        lines.append("🏆 " + ", ".join(f"{k[:-4]} {v:+.1f}R" for k, v in rank[:3]))
        lines.append("📉 " + ", ".join(f"{k[:-4]} {v:+.1f}R" for k, v in rank[-3:]))
    if skipped:
        lines.append(f"⚠️ Не хватило времени: обработано {total - skipped} из {total} (монета×TF). Уменьшите период или число монет.")
    if info:
        lines.append(info)
    lines.append("\n<i>Исторический результат не гарантирует будущий. SL проверяется раньше TP внутри свечи (консервативно).</i>")
    return "\n".join(lines)


RUN_DEADLINE = time.time() + 3000


def bt_estimate(P, days, coins):
    """Грубая оценка: число запросов к Binance и время в минутах."""
    req, bars = 0, 0.0
    for tf in P["tfs"]:
        req += math.ceil(days * 1440 / TF_MIN[tf] / 1000) + 1
        bars += days * 1440 / TF_MIN[tf]
    req *= coins
    work = bars * coins * (2 if P["direction"] == "both" else 1)
    cores = max(1, min(os.cpu_count() or 1, 8))
    secs = max(req / 40, work / (400000 * cores)) + 15   # сеть ~40 запросов/с, расчёт ~400 тыс. баров/с на ядро
    return req, max(1, round(secs / 60))


def backtest_thread(chat, P, days, coins):
    BT_RUNNING.set()
    try:
        req, mins = bt_estimate(P, days, coins)
        send(f"⏳ Бэктест запущен ({days} дн., топ-{coins}). Около {req} запросов, примерно {mins} мин…", chat=chat)
        deadline = min(time.time() + 3000, RUN_DEADLINE)
        t_start, req0 = time.time(), REQ_COUNT[0]
        trades, _, skipped, total = run_backtest(P, days, coins, deadline)
        el = time.time() - t_start
        nreq = REQ_COUNT[0] - req0
        info = (f"⏱ Занял {el / 60:.1f} мин · запросов к Binance: {nreq}"
                + (f" ({nreq / el:.1f}/с)" if el > 0 else "") + f" · ядер: {os.cpu_count()}")
        send(backtest_report(trades, P, days, coins, skipped, total, info), KB([[("⬅️ Меню", "main")]]), chat)
        if len(trades) >= 3:
            png = make_equity_chart(trades, f"Бэктест: кривая капитала в R ({days} дн.)")
            data = {"chat_id": chat, "caption": "Кривая капитала (R)"}
            requests.post(f"https://api.telegram.org/bot{TOKEN}/sendPhoto", data=data,
                          files={"photo": ("eq.png", png, "image/png")}, timeout=60)
    except Exception as e:
        traceback.print_exc()
        send(f"⚠️ Ошибка бэктеста: {esc(e)}", chat=chat)
    finally:
        BT_RUNNING.clear()


# ───────────────────────────── меню ─────────────────────────────
LABELS = {
    "quality": {"off": "выкл", "soft": "мягкий", "mid": "средний", "strict": "строгий"},
    "direction": {"both": "LONG + SHORT", "long": "Только LONG", "short": "Только SHORT"},
    "level_mode": {"day": "Low дня (UTC)", "24h": "Скользящие 24ч"},
    "entry_mode": {"top": "Край FVG", "mid": "50% FVG"},
    "sl_mode": {"short": "Последний short-term low", "sweep": "Low свипа"},
}


def on_off(v):
    return "✅" if v else "▫️"


def lbl(key, v):
    if key in LABELS:
        return LABELS[key].get(v, str(v))
    if key == "bt_days":
        return "макс (до 1000)" if v == 1000 else f"{v} дн."
    if key == "bt_coins":
        return f"{v} монет"
    if key == "rr":
        return f"1:{v:g}"
    if key == "be_r":
        return "выкл" if not v else f"при +{v:g}R"
    return str(v)


def page_main():
    P = settings()
    with LOCK:
        n_open = len(STATE["open"])
    txt = (f"🎯 <b>MGD Silver Bullet Screener</b>\n"
           f"Статус: {'🟢 включён' if P['enabled'] else '🔴 выключен'}\n"
           f"TF: {', '.join(P['tfs'])} · {lbl('direction', P['direction'])} · RR {lbl('rr', P['rr'])}\n"
           f"Монет: топ-{P['top_n']} Binance (USDT) · открытых сделок: {n_open}")
    kb = KB([[("📊 Статистика", "st:24h"), ("📂 Открытые сделки", "op")],
             [("⚙️ Настройки", "se:1"), ("🧪 Бэктест", "bt")],
             [("ℹ️ О стратегии", "info")]])
    return txt, kb


def page_info():
    txt = ("ℹ️ <b>Стратегия MGD Silver Bullet</b>\n\n"
           "1️⃣ Свип LOW дня (для шорта — HIGH дня)\n"
           "2️⃣ MSS/BOS: закрытие выше последнего структурного high; второй актив (BTC/ETH) тоже ломает структуру\n"
           "3️⃣ Breaker block: бывший медвежий OB у структурного high, пробитый вверх\n"
           "4️⃣ Вход: первый ретест FVG (по умолчанию — край гэпа)\n"
           "🛑 SL: последний short-term low · 🎯 TP: по RR (1:2 по умолчанию)\n\n"
           "Сигнал приходит на закрытии свечи, когда цена вернулась в FVG. Время показано по UTC+5.")
    return txt, KB([[("⬅️ Меню", "main")]])


def period_since(period, now):
    span = {"24h": 86400000, "7d": 7 * 86400000, "all": 0}[period]
    with LOCK:
        r = STATE["resets"].get(period, 0)
    return max(now - span if span else 0, r), r


def page_stats(period):
    now = now_ms()
    since, rst = period_since(period, now)
    with LOCK:
        trs = [t for t in STATE["closed"] if t["close_ts"] >= since]
        n_open = len(STATE["open"])
    st = calc_stats(trs)
    name = {"24h": "24 часа", "7d": "7 дней", "all": "всё время"}[period]
    if st["n"]:
        pf = "∞" if st["pf"] == float("inf") else f"{st['pf']:.2f}"
        body = (f"Закрыто сделок: <b>{st['n']}</b> · открыто сейчас: {n_open}\n"
                f"✅ TP: {st['tp']} · ❌ SL: {st['sl']} · ⚖️ БУ: {st['be']} · ⏱ тайм-аут: {st['to']}\n"
                f"Winrate: <b>{st['wr']:.1f}%</b> · PF: {pf}\n"
                f"Итого: <b>{st['r']:+.2f}R</b> ({st['pnl']:+.2f}%)\n"
                f"Лучшая {st['best']:+.2f}R · худшая {st['worst']:+.2f}R\n"
                f"🟢 LONG: {st['long'][0]} (WR {st['long'][1]:.0f}%, {st['long'][2]:+.1f}R)\n"
                f"🔴 SHORT: {st['short'][0]} (WR {st['short'][1]:.0f}%, {st['short'][2]:+.1f}R)")
    else:
        body = f"Закрытых сделок пока нет · открыто сейчас: {n_open}"
    foot = f"\n\n<i>Счётчик сброшен: {ftime(rst)}</i>" if rst else ""
    txt = f"📊 <b>Статистика · {name}</b>\n\n{body}{foot}"
    tabs = [(("• " if p == period else "") + n, f"st:{p}") for p, n in (("24h", "24ч"), ("7d", "7д"), ("all", "Всё"))]
    kb = KB([tabs, [(f"🗑 Сбросить «{name}»", f"rs:{period}")], [("📂 Открытые", "op"), ("⬅️ Меню", "main")]])
    return txt, kb


def page_reset(period):
    name = {"24h": "24 часа", "7d": "7 дней", "all": "всё время"}[period]
    txt = (f"🗑 Сбросить статистику за «{name}»?\n\nДругие периоды не изменятся. "
           f"Сами сделки сохраняются — просто счётчик этого периода начнётся с нуля.")
    return txt, KB([[("✅ Да, сбросить", f"rsy:{period}"), ("Отмена", f"st:{period}")]])


def page_open():
    with LOCK:
        trs = list(STATE["open"])
    now = now_ms()
    if not trs:
        return "📂 <b>Открытые сделки</b>\n\nСейчас нет открытых сделок.", KB([[("🔄 Обновить", "op"), ("⬅️ Меню", "main")]])
    prices = get_prices([t["sym"] for t in trs])
    lines = ["📂 <b>Открытые сделки</b>"]
    total = 0.0
    for t in trs[:15]:
        d = 1 if t["dir"] == "long" else -1
        cur = prices.get(t["sym"])
        if cur:
            pnl = d * (cur - t["entry"]) / t["entry"] * 100
            total += pnl
            now_s = f"{fmt_price(cur)} · <b>{fmt_pct(pnl)}</b> ({pnl / t['risk_pct']:+.2f}R)"
        else:
            now_s = "нет цены"
        lines.append(f"\n{'🟢' if d == 1 else '🔴'} <b>{t['sym']}</b> · {t['tf']} · {fmt_dur(now - t['open_ts'])}\n"
                     f"Вход {fmt_price(t['entry'])} → {now_s}\n"
                     f"SL {fmt_price(t['sl'])}{' (БУ)' if t.get('be_done') else ''} · TP {fmt_price(t['tp'])}")
    if len(trs) > 15:
        lines.append(f"\n… и ещё {len(trs) - 15}")
    lines.append(f"\nСумма по открытым: <b>{fmt_pct(total)}</b>")
    return "\n".join(lines), KB([[("🔄 Обновить", "op"), ("⬅️ Меню", "main")]])


def cyc_btn(P, key, title, page):
    return (f"{title}: {lbl(key, P[key])}", f"c:{key}:{page}")


def tog_btn(P, key, title, page):
    return (f"{on_off(P[key])} {title}", f"t:{key}:{page}")


def page_settings(n):
    P = settings()
    if n == 1:
        txt = ("⚙️ <b>Настройки · основные</b>\nНажимайте на кнопку — значение переключается по кругу.\n"
               "Фильтр качества отсеивает монеты с пустыми свечами, грубым шагом цены, стопом на уровне шума "
               "и малым объёмом (мягкий → строгий).")
        tfs = [(f"{on_off(tf in P['tfs'])} {tf}", f"tf:{tf}") for tf in TF_MIN]
        rows = [[tog_btn(P, "enabled", "Скринер включён", 1)],
                [cyc_btn(P, "direction", "Направление", 1)],
                [cyc_btn(P, "rr", "Риск/прибыль", 1), cyc_btn(P, "top_n", "Топ монет", 1)],
                [cyc_btn(P, "quality", "Фильтр качества монет", 1)],
                tfs,
                [("Стратегия ▶", "se:2")], [("⬅️ Меню", "main")]]
    elif n == 2:
        txt = ("⚙️ <b>Настройки · стратегия</b>\n"
               "• Уровень — какой LOW считается ликвидностью\n"
               "• 2-й актив — BOS должен быть и на BTC/ETH\n"
               "• Swing — длина пивота для структуры (больше = строже)")
        rows = [[cyc_btn(P, "level_mode", "Уровень", 2)],
                [tog_btn(P, "use_ref", "Подтверждение 2-м активом", 2)],
                [cyc_btn(P, "ref_symbol", "2-й актив", 2)],
                [cyc_btn(P, "entry_mode", "Вход", 2)],
                [cyc_btn(P, "sl_mode", "SL", 2)],
                [cyc_btn(P, "swing", "Swing", 2), cyc_btn(P, "be_r", "Безубыток", 2)],
                [("◀ Основные", "se:1"), ("Время ▶", "se:3")], [("⬅️ Меню", "main")]]
    else:
        txt = ("⚙️ <b>Настройки · время</b>\nФильтр Silver Bullet окон (время Нью-Йорка). "
               "Если выключен — скринер работает 24/7.")
        rows = [[tog_btn(P, "windows_on", "Фильтр по окнам", 3)],
                [tog_btn(P, "win_london", "Лондон 03:00–04:00 NY", 3)],
                [tog_btn(P, "win_ny_am", "NY AM 10:00–11:00", 3)],
                [tog_btn(P, "win_ny_pm", "NY PM 14:00–15:00", 3)],
                [("◀ Стратегия", "se:2")], [("⬅️ Меню", "main")]]
    return txt, KB(rows)


def page_backtest():
    P = settings()
    txt = (f"🧪 <b>Бэктест</b>\nПрогон стратегии на реальных свечах Binance с текущими настройками "
           f"(TF: {', '.join(P['tfs'])}, RR {lbl('rr', P['rr'])}, {lbl('direction', P['direction'])}, "
           f"фильтр качества: {lbl('quality', P['quality'])}).\n"
           f"Сделки считаются без пересечений по одной монете, с комиссией {FEE_PCT * 2:.2f}% за круг.\n"
           f"Оценка: ~{bt_estimate(P, P['bt_days'], P['bt_coins'])[0]} запросов, "
           f"~{bt_estimate(P, P['bt_days'], P['bt_coins'])[1]} мин (1m — самая тяжёлая часть). "
           f"Скачанная история хранится в памяти, повторные запуски идут быстрее.")
    kb = KB([[(f"📅 Период: {lbl('bt_days', P['bt_days'])}", "pk:bt_days")],
             [(f"🪙 Монет: {P['bt_coins']}", "pk:bt_coins")],
             [("▶️ Запустить бэктест", "bgo")], [("⬅️ Меню", "main")]])
    return txt, kb


PICK_TITLES = {"bt_days": "📅 Период бэктеста", "bt_coins": "🪙 Сколько монет брать (топ по объёму)"}


def page_pick(key):
    P = settings()
    opts = OPTIONS[key]
    btns = [(("✅ " if P[key] == v else "") + (lbl(key, v) if key == "bt_days" else str(v)), f"pv:{key}:{v}")
            for v in opts]
    rows = [btns[i:i + 3] for i in range(0, len(btns), 3)]
    rows.append([("⬅️ Назад к бэктесту", "bt")])
    return f"<b>{PICK_TITLES[key]}</b>\nВыберите значение:", KB(rows)


def render_page(name):
    if name == "main":
        return page_main()
    if name == "info":
        return page_info()
    if name == "op":
        return page_open()
    if name == "bt":
        return page_backtest()
    if name.startswith("st:"):
        return page_stats(name[3:])
    if name.startswith("se:"):
        return page_settings(int(name[3:]))
    return page_main()


def handle_callback(cb):
    data = cb.get("data", "")
    tg("answerCallbackQuery", callback_query_id=cb["id"])
    parts = data.split(":")
    cmd = parts[0]
    if cmd in ("main", "info", "op", "bt"):
        return edit(cb, *render_page(cmd))
    if cmd == "st":
        return edit(cb, *page_stats(parts[1]))
    if cmd == "se":
        return edit(cb, *page_settings(int(parts[1])))
    if cmd == "pk" and parts[1] in OPTIONS:
        return edit(cb, *page_pick(parts[1]))
    if cmd == "pv" and parts[1] in OPTIONS:
        for v in OPTIONS[parts[1]]:
            if str(v) == parts[2]:
                with LOCK:
                    STATE["settings"][parts[1]] = v
                save_state()
                break
        return edit(cb, *page_backtest())
    if cmd == "rs":
        return edit(cb, *page_reset(parts[1]))
    if cmd == "rsy":
        with LOCK:
            STATE["resets"][parts[1]] = now_ms()
        save_state()
        return edit(cb, *page_stats(parts[1]))
    if cmd in ("c", "t"):
        key, page = parts[1], parts[2]
        with LOCK:
            S_ = STATE["settings"]
            if cmd == "t" and key in TOGGLES:
                S_[key] = not S_[key]
            elif cmd == "c" and key in OPTIONS:
                opts = OPTIONS[key]
                cur = S_.get(key)
                i = opts.index(cur) if cur in opts else -1
                S_[key] = opts[(i + 1) % len(opts)]
        save_state()
        return edit(cb, *(page_backtest() if page == "b" else page_settings(int(page))))
    if cmd == "tf":
        with LOCK:
            tfs = list(STATE["settings"]["tfs"])
            if parts[1] in tfs:
                if len(tfs) > 1:
                    tfs.remove(parts[1])
            else:
                tfs.append(parts[1])
            STATE["settings"]["tfs"] = [x for x in TF_MIN if x in tfs]
        save_state()
        return edit(cb, *page_settings(1))
    if cmd == "bgo":
        if BT_RUNNING.is_set():
            return send("⏳ Бэктест уже выполняется, подождите результата.", chat=cb["message"]["chat"]["id"])
        P = settings()
        th = threading.Thread(target=backtest_thread,
                              args=(cb["message"]["chat"]["id"], P, P["bt_days"], P["bt_coins"]), daemon=False)
        BT_THREADS.append(th)
        th.start()
        return


def handle_update(u):
    cb = u.get("callback_query")
    msg = u.get("message")
    chat = str((cb["message"]["chat"]["id"] if cb and cb.get("message") else (msg or {}).get("chat", {}).get("id", "")))
    if not chat:
        return
    if not OWNER:
        if msg and (msg.get("text") or "").startswith("/start"):
            send(f"Ваш chat_id: <code>{chat}</code>\nДобавьте его в GitHub Secrets как TELEGRAM_CHAT_ID и перезапустите workflow.",
                 chat=chat)
        return
    if chat != OWNER:
        return
    if cb:
        handle_callback(cb)
    elif msg:
        text = (msg.get("text") or "").strip().lower()
        if text.startswith("/stats"):
            send(*page_stats("24h"))
        elif text.startswith("/open"):
            send(*page_open())
        elif text.startswith("/settings"):
            send(*page_settings(1))
        else:
            send(*page_main())


def tg_loop(stop):
    while not stop.is_set():
        try:
            with LOCK:
                off = STATE["offset"]
            r = requests.post(f"https://api.telegram.org/bot{TOKEN}/getUpdates",
                              json={"offset": off, "timeout": 8, "allowed_updates": ["message", "callback_query"]},
                              timeout=25).json()
            if not r.get("ok"):
                log("getUpdates ошибка:", r.get("error_code"), r.get("description"))
                if r.get("error_code") == 409:
                    log("!!! Этот токен уже читает другой бот/workflow. Нужен отдельный токен от @BotFather.")
                time.sleep(5)
                continue
            for u in r.get("result", []):
                with LOCK:
                    STATE["offset"] = u["update_id"] + 1
                try:
                    handle_update(u)
                except Exception:
                    traceback.print_exc()
        except Exception as e:
            log("poll err", e)
            time.sleep(3)


# ───────────────────────────── main ─────────────────────────────
def commit_state():
    """Коммит state.json в репозиторий (только на GitHub Actions), чтобы статистика не терялась."""
    if not os.environ.get("GITHUB_ACTIONS"):
        return
    try:
        run = lambda *a: subprocess.run(a, capture_output=True, text=True)
        run("git", "add", STATE_FILE)
        if run("git", "diff", "--cached", "--quiet").returncode == 0:
            return
        run("git", "commit", "-m", "state")
        for _ in range(3):
            run("git", "pull", "--rebase", "-q")
            if run("git", "push", "-q").returncode == 0:
                return
            time.sleep(3)
    except Exception as e:
        log("commit err", e)


def main():
    global STATE
    if not TOKEN:
        print("Нет TELEGRAM_BOT_TOKEN")
        sys.exit(1)
    STATE = load_state()
    tg("deleteWebhook", drop_pending_updates=False)
    if OWNER and not STATE.get("welcomed"):
        send("✅ Бот запущен. Нажмите кнопку ниже.", page_main()[1])
        STATE["welcomed"] = True
    stop = threading.Event()
    th = threading.Thread(target=tg_loop, args=(stop,), daemon=True)
    th.start()
    global RUN_DEADLINE
    t0 = time.time()
    RUN_DEADLINE = t0 + RUN_SECONDS + 240
    last_commit = t0
    while True:
        try:
            cycle()
        except Exception:
            traceback.print_exc()
        save_state()
        if time.time() - last_commit > 600:
            commit_state()
            last_commit = time.time()
        nxt = (int(time.time()) // 60 + 1) * 60 + 3
        if nxt > t0 + RUN_SECONDS:
            break
        time.sleep(max(0, nxt - time.time()))
    stop.set()
    th.join(timeout=30)
    for b in BT_THREADS:
        b.join(timeout=420)
    save_state()
    commit_state()
    log("конец прогона")


if __name__ == "__main__":
    main()
