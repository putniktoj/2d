import os
import sys
import json
import time
import html
import threading
import subprocess
import datetime as dt
from concurrent.futures import ThreadPoolExecutor

import requests

from strategy import (DEFAULTS, TF_MS, SESSION_NAMES, detect, build_reason,
                      resolve_trade, fp)
from chart import make_chart

TOKEN = os.getenv("TELEGRAM_TOKEN", "").strip()
CHAT = os.getenv("TELEGRAM_CHAT_ID", "").strip()
RUN_SECONDS = int(os.getenv("RUN_SECONDS", "20100"))
GIT_PUSH = os.getenv("GIT_PUSH") == "1"
STATE_FILE = "state.json"

STOP = threading.Event()
LOCK = threading.RLock()
SCAN_LOCK = threading.Lock()
STATE = {}


def log(*a):
    print(dt.datetime.utcnow().strftime("%H:%M:%S"), *a, flush=True)


def now_ms():
    return int(time.time() * 1000)


def ts(ms):
    return dt.datetime.utcfromtimestamp(ms / 1000).strftime("%d.%m %H:%M")


# =============================================================== state
def load_state():
    global STATE
    st = {}
    if os.path.exists(STATE_FILE):
        try:
            st = json.load(open(STATE_FILE, encoding="utf-8"))
        except Exception as e:
            log("state load error", e)
    st.setdefault("cfg", {})
    for k, v in DEFAULTS.items():
        st["cfg"].setdefault(k, v)
    st.setdefault("trades", [])
    st.setdefault("next_id", 1)
    st.setdefault("last_scan", {})
    st.setdefault("offset", 0)
    st.setdefault("awaiting", None)
    st.setdefault("welcomed", False)
    STATE = st


def save_state():
    with LOCK:
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(STATE, f, ensure_ascii=False, indent=1)
        os.replace(tmp, STATE_FILE)


def git_push():
    if not GIT_PUSH:
        return
    try:
        save_state()
        run = lambda *a: subprocess.run(a, check=False, capture_output=True, text=True)
        run("git", "config", "user.name", "doji-bot")
        run("git", "config", "user.email", "doji-bot@users.noreply.github.com")
        run("git", "add", STATE_FILE)
        if run("git", "diff", "--cached", "--quiet").returncode != 0:
            run("git", "commit", "-m", "state [skip ci]")
            run("git", "pull", "--rebase", "--autostash", "-q")
            r = run("git", "push", "-q")
            log("git push", r.returncode, r.stderr[:200])
    except Exception as e:
        log("git error", e)


# =============================================================== binance
class Binance:
    # data-api.binance.vision работает с серверов GitHub (США), api.binance.com там даёт 451
    HOSTS = ["https://data-api.binance.vision", "https://api.binance.com",
             "https://api1.binance.com", "https://api2.binance.com", "https://api3.binance.com"]

    def __init__(self):
        self.s = requests.Session()
        self.i = 0

    def get(self, path, params=None):
        last = None
        n = len(self.HOSTS)
        for a in range(n * 2):
            host = self.HOSTS[(self.i + a) % n]
            try:
                r = self.s.get(host + path, params=params, timeout=15)
                if r.status_code == 200:
                    self.i = (self.i + a) % n
                    return r.json()
                if r.status_code in (418, 429):
                    time.sleep(min(int(r.headers.get("Retry-After", 5)), 30))
                last = f"{host} {r.status_code}"
            except Exception as e:
                last = f"{host} {e}"
        raise RuntimeError(last)

    def klines(self, sym, tf, limit=260, start=None):
        p = {"symbol": sym, "interval": tf, "limit": limit}
        if start:
            p["startTime"] = int(start)
        return [[int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]),
                 float(k[5]), int(k[6])] for k in self.get("/api/v3/klines", p)]

    def prices(self, syms):
        if not syms:
            return {}
        d = self.get("/api/v3/ticker/price", {"symbols": json.dumps(list(syms), separators=(",", ":"))})
        return {x["symbol"]: float(x["price"]) for x in d}


BN = Binance()
STABLE = {"USDC", "FDUSD", "TUSD", "USDP", "DAI", "BUSD", "EUR", "EURI", "AEUR", "USDE",
          "XUSD", "USD1", "UST", "USTC", "PYUSD", "GBP", "TRY", "BRL"}
_sym_cache = {"t": 0, "key": None, "v": []}


def get_symbols(cfg):
    key = (cfg["top_n"], cfg["min_qvol"])
    if time.time() - _sym_cache["t"] < 1800 and _sym_cache["key"] == key and _sym_cache["v"]:
        return _sym_cache["v"]
    data = BN.get("/api/v3/ticker/24hr")
    rows = []
    for d in data:
        s = d["symbol"]
        if not s.endswith("USDT"):
            continue
        if s[:-4] in STABLE:
            continue
        q = float(d["quoteVolume"])
        if q >= cfg["min_qvol"] * 1e6:
            rows.append((q, s))
    rows.sort(reverse=True)
    v = [s for _, s in rows[:int(cfg["top_n"])]]
    _sym_cache.update(t=time.time(), key=key, v=v)
    return v


# =============================================================== telegram
def tg(method, data=None, files=None, timeout=35):
    for _ in range(3):
        try:
            r = requests.post(f"https://api.telegram.org/bot{TOKEN}/{method}",
                              data=data, files=files, timeout=timeout)
            j = r.json()
            if j.get("ok"):
                return j["result"]
            if j.get("error_code") == 429:
                time.sleep(j.get("parameters", {}).get("retry_after", 3))
                continue
            if "not modified" not in str(j.get("description", "")):
                log("tg error", method, j.get("description"))
            return None
        except Exception as e:
            log("tg exc", method, e)
            time.sleep(2)
    return None


def kb(rows):
    return json.dumps({"inline_keyboard": [[{"text": t, "callback_data": d} for t, d in r] for r in rows]})


def send(text, rows=None, silent=False):
    d = {"chat_id": CHAT, "text": text, "parse_mode": "HTML", "disable_web_page_preview": True,
         "disable_notification": silent}
    if rows:
        d["reply_markup"] = kb(rows)
    return tg("sendMessage", d)


def edit(mid, text, rows=None):
    d = {"chat_id": CHAT, "message_id": mid, "text": text, "parse_mode": "HTML"}
    if rows:
        d["reply_markup"] = kb(rows)
    return tg("editMessageText", d)


def send_photo(png, caption, rows=None):
    d = {"chat_id": CHAT, "caption": caption, "parse_mode": "HTML"}
    if rows:
        d["reply_markup"] = kb(rows)
    return tg("sendPhoto", d, files={"photo": ("chart.png", png)}, timeout=60)


# =============================================================== settings UI
def pct(v):
    return f"{v * 100:.0f}%"


SPEC = {
    "tfs": dict(g="main", t="⏱ Таймфреймы", kind="multi",
                opts=[("5m", "5m"), ("15m", "15m"), ("30m", "30m"), ("1h", "1h"),
                      ("2h", "2h"), ("4h", "4h"), ("1d", "1D")],
                desc="На каких таймфреймах искать сигналы."),
    "direction": dict(g="main", t="↕️ Направление", kind="single",
                      opts=[("both", "Лонг + Шорт"), ("long", "Только лонг"), ("short", "Только шорт")],
                      desc="Лонг — снятие минимума (ликвидность под ним). Шорт — снятие максимума."),
    "sessions": dict(g="main", t="🕒 Сессии (UTC)", kind="multi",
                     opts=[("asia", "Азия 00–08"), ("london", "Лондон 08–16"),
                           ("ny", "Нью-Йорк 13–21"), ("other", "Вне сессий")],
                     desc="Сигнал принимается, если свеча открылась в выбранной сессии (UTC). Сессии пересекаются."),
    "min_wick": dict(g="candle", t="Длина тени снятия", kind="num", opts=[0.55, 0.6, 0.7, 0.8],
                     fmt=lambda v: "≥ " + pct(v), rng=(0.51, 0.95),
                     desc="Минимальная доля диапазона свечи, занятая тенью, которая снимает ликвидность. Чем больше — тем «чище» доджи."),
    "max_body": dict(g="candle", t="Макс. тело свечи", kind="num", opts=[0.15, 0.25, 0.3, 0.4],
                     fmt=lambda v: "≤ " + pct(v), rng=(0.02, 0.6),
                     desc="Максимальная доля тела в диапазоне свечи. Меньше — строже доджи."),
    "max_opp": dict(g="candle", t="Макс. противоположная тень", kind="num", opts=[0.15, 0.25, 0.3, 0.45],
                    fmt=lambda v: "≤ " + pct(v), rng=(0.0, 0.5),
                    desc="Тень с другой стороны должна быть короткой — иначе это не снятие, а просто неопределённость."),
    "min_pierce": dict(g="candle", t="Глубина прокола уровня", kind="num", opts=[0.0, 0.02, 0.05, 0.1, 0.2],
                       fmt=lambda v: f"≥ {v}% цены", rng=(0.0, 3.0),
                       desc="На сколько % цены тень должна уйти за уровень ликвидности."),
    "min_range_atr": dict(g="candle", t="Мин. размер свечи (ATR)", kind="num", opts=[0, 0.5, 0.8, 1.0, 1.5],
                          fmt=lambda v: "выкл" if not v else f"≥ {v}×ATR", rng=(0.0, 5.0),
                          desc="Диапазон свечи в ATR(14). Отсекает мелкие несущественные свечи."),
    "vol_mult": dict(g="candle", t="Объём свечи", kind="num", opts=[0, 1.0, 1.2, 1.5, 2.0],
                     fmt=lambda v: "выкл" if not v else f"≥ {v}× среднего", rng=(0.0, 10.0),
                     desc="Объём сигнальной свечи относительно среднего за 20 свечей. Большой объём = борьба за ликвидность."),
    "pivot_n": dict(g="level", t="Сила уровня (pivot)", kind="num", opts=[2, 3, 4, 5],
                    fmt=lambda v: f"{int(v)} св. с каждой стороны", rng=(1, 10),
                    desc="Сколько свечей слева и справа должны быть выше минимума (ниже максимума), чтобы он считался swing-уровнем."),
    "lookback": dict(g="level", t="Глубина поиска уровня", kind="num", opts=[30, 60, 100, 150],
                     fmt=lambda v: f"{int(v)} свечей", rng=(20, 200),
                     desc="Как далеко назад искать незатронутые уровни ликвидности."),
    "min_age": dict(g="level", t="Мин. возраст уровня", kind="num", opts=[3, 5, 8, 12],
                    fmt=lambda v: f"{int(v)} свечей", rng=(2, 50),
                    desc="Уровень должен сформироваться минимум столько свечей назад."),
    "ema": dict(g="level", t="Фильтр EMA200", kind="single", opts=[("off", "Выкл"), ("ema200", "По EMA200")],
                desc="Лонг только если закрытие выше EMA200, шорт — ниже. По умолчанию выключен (стратегия контр-трендовая)."),
    "rr": dict(g="trade", t="Risk/Reward", kind="num", opts=[1, 1.5, 2, 3],
               fmt=lambda v: f"1:{v}", rng=(0.5, 10),
               desc="Тейк-профит в долях риска (если режим TP = RR)."),
    "tp_mode": dict(g="trade", t="Режим тейка", kind="single",
                    opts=[("rr", "По RR"), ("liq", "До ближайшей ликвидности")],
                    desc="«До ликвидности» — тейк у ближайшего незатронутого экстремума с другой стороны (если там RR ≥ 1, иначе по RR)."),
    "sl_buffer": dict(g="trade", t="Отступ стопа", kind="num", opts=[0, 0.1, 0.25, 0.5],
                      fmt=lambda v: pct(v) + " диапазона", rng=(0.0, 1.0),
                      desc="Стоп ставится за экстремум тени + отступ (доля диапазона свечи)."),
    "max_risk_pct": dict(g="trade", t="Макс. риск до стопа", kind="num", opts=[0, 1, 2, 3, 5],
                         fmt=lambda v: "выкл" if not v else f"≤ {v}%", rng=(0.0, 20.0),
                         desc="Не брать сделки, где стоп дальше этого % от входа."),
    "timeout_bars": dict(g="trade", t="Таймаут сделки", kind="num", opts=[0, 24, 48, 100, 200],
                         fmt=lambda v: "выкл" if not v else f"{int(v)} свечей", rng=(0, 1000),
                         desc="Если ни стоп, ни тейк не сработали за N свечей — сделка закрывается по рынку."),
    "one_per_symbol": dict(g="trade", t="Одна сделка на монету", kind="bool",
                           desc="Не открывать новую сделку по монете и ТФ, пока предыдущая открыта."),
    "top_n": dict(g="market", t="Кол-во монет", kind="num", opts=[50, 100, 150, 250],
                  fmt=lambda v: f"топ {int(v)} по объёму", rng=(10, 500),
                  desc="Сканируются USDT-пары Binance Spot с наибольшим 24ч-объёмом."),
    "min_qvol": dict(g="market", t="Мин. объём 24ч", kind="num", opts=[1, 5, 10, 30, 100],
                     fmt=lambda v: f"{v} млн USDT", rng=(0.1, 5000),
                     desc="Отсекает неликвидные монеты."),
    "send_chart": dict(g="notify", t="📈 График в сигнале", kind="bool", desc="Присылать картинку с графиком."),
    "notify_close": dict(g="notify", t="🔔 Сообщать о закрытии сделки", kind="bool",
                         desc="Уведомление, когда сделка закрылась по тейку/стопу/таймауту."),
}
GROUPS = [("main", "🎛 Основное"), ("candle", "🕯 Свеча-доджи"), ("level", "💧 Уровень ликвидности"),
          ("trade", "💰 Сделка"), ("market", "🌐 Рынок"), ("notify", "🔔 Уведомления")]


def disp(key):
    sp, v = SPEC[key], STATE["cfg"][key]
    if sp["kind"] == "bool":
        return "ВКЛ" if v else "ВЫКЛ"
    if sp["kind"] == "multi":
        names = dict(sp["opts"])
        return ", ".join(names.get(x, x) for x in v) or "—"
    if sp["kind"] == "single":
        return dict(sp["opts"]).get(v, str(v))
    return sp["fmt"](v)


def main_rows():
    paused = STATE["cfg"]["paused"]
    return [[("📊 Статистика", "st"), ("📂 Открытые", "op")],
            [("📜 История", "hi"), ("🔎 Скан сейчас", "scan")],
            [("⚙️ Настройки", "gs")],
            [("▶️ Включить сигналы" if paused else "⏸ Пауза сигналов", "pause")]]


def main_text():
    c = STATE["cfg"]
    return ("<b>🕯 Doji Liquidity Sweep Scanner</b>\n"
            f"Статус: {'⏸ на паузе' if c['paused'] else '🟢 работает'}\n"
            f"ТФ: {disp('tfs')}\nНаправление: {disp('direction')}\n"
            f"Монет: {disp('top_n')}\nRR: {disp('rr')} · режим TP: {disp('tp_mode')}")


def group_menu(g):
    title = dict(GROUPS)[g]
    rows = []
    for k, sp in SPEC.items():
        if sp["g"] != g:
            continue
        rows.append([(f"{sp['t']}: {disp(k)}", ("b:" if sp["kind"] == "bool" else "k:") + k)])
    rows.append([("◀️ Настройки", "gs")])
    return f"<b>{title}</b>\nВыберите параметр:", rows


def key_menu(key):
    sp, cur = SPEC[key], STATE["cfg"][key]
    text = f"<b>{sp['t']}</b>\n{sp['desc']}\n\nСейчас: <b>{html.escape(disp(key))}</b>"
    rows, row = [], []
    if sp["kind"] == "multi":
        for v, name in sp["opts"]:
            row.append((("✅ " if v in cur else "▫️ ") + name, f"t:{key}:{v}"))
            if len(row) == 2:
                rows.append(row)
                row = []
    elif sp["kind"] == "single":
        for v, name in sp["opts"]:
            rows.append([(("✅ " if v == cur else "") + name, f"s:{key}:{v}")])
    else:
        for v in sp["opts"]:
            row.append((("✅ " if abs(float(cur) - v) < 1e-9 else "") + sp["fmt"](v), f"s:{key}:{v}"))
            if len(row) == 2:
                rows.append(row)
                row = []
    if row:
        rows.append(row)
    if sp["kind"] == "num":
        rows.append([("✏️ Своё значение", f"c:{key}")])
    rows.append([("◀️ Назад", "g:" + sp["g"])])
    return text, rows


# =============================================================== stats
def stat_block(trs):
    w = sum(1 for t in trs if t["result"] == "win")
    l = sum(1 for t in trs if t["result"] == "loss")
    r = sum(t["r"] for t in trs)
    wr = f"{w / (w + l) * 100:.1f}%" if (w + l) else "—"
    return len(trs), wr, r


def stats_text():
    with LOCK:
        trs = list(STATE["trades"])
    op = [t for t in trs if t["status"] == "open"]
    cl = [t for t in trs if t["status"] == "closed"]
    w = [t for t in cl if t["result"] == "win"]
    l = [t for t in cl if t["result"] == "loss"]
    to = [t for t in cl if t["result"] == "timeout"]
    tot_r = sum(t["r"] for t in cl)
    gp = sum(t["r"] for t in cl if t["r"] > 0)
    gl = -sum(t["r"] for t in cl if t["r"] < 0)
    pf = f"{gp / gl:.2f}" if gl > 0 else ("∞" if gp > 0 else "—")
    wr = f"{len(w) / (len(w) + len(l)) * 100:.1f}%" if (w or l) else "—"
    avg = f"{tot_r / len(cl):+.2f}R" if cl else "—"
    out = [f"<b>📊 Статистика</b>",
           f"Сигналов: <b>{len(trs)}</b> · открыто: <b>{len(op)}</b> · закрыто: <b>{len(cl)}</b>",
           f"✅ Тейков: <b>{len(w)}</b> · ❌ Стопов: <b>{len(l)}</b> · ⏱ Таймаут: <b>{len(to)}</b>",
           f"Winrate: <b>{wr}</b>",
           f"Итого: <b>{tot_r:+.2f}R</b> · средняя: {avg} · profit factor: {pf}"]
    if cl:
        out.append("\n<b>По таймфреймам:</b>")
        for tf in TF_MS:
            g = [t for t in cl if t["tf"] == tf]
            if g:
                n, wr_, r_ = stat_block(g)
                out.append(f"{tf}: {n} сд · WR {wr_} · {r_:+.1f}R")
        out.append("\n<b>По направлению:</b>")
        for d, nm in (("long", "🟢 Long"), ("short", "🔴 Short")):
            g = [t for t in cl if t["dir"] == d]
            if g:
                n, wr_, r_ = stat_block(g)
                out.append(f"{nm}: {n} сд · WR {wr_} · {r_:+.1f}R")
    return "\n".join(out)


def open_text():
    with LOCK:
        op = [t for t in STATE["trades"] if t["status"] == "open"]
    if not op:
        return "📂 Открытых сделок нет."
    try:
        px = BN.prices({t["symbol"] for t in op})
    except Exception:
        px = {}
    out = [f"<b>📂 Открытые сделки ({len(op)})</b>"]
    for t in op[-20:]:
        risk = abs(t["entry"] - t["sl"])
        cur = px.get(t["symbol"])
        if cur:
            r = ((cur - t["entry"]) if t["dir"] == "long" else (t["entry"] - cur)) / risk
            now_s = f" · сейчас {fp(cur)} ({r:+.2f}R)"
        else:
            now_s = ""
        out.append(f"{'🟢' if t['dir'] == 'long' else '🔴'} <b>{t['symbol']}</b> {t['tf']} · {ts(t['t_close'])}\n"
                   f"  вход {fp(t['entry'])} · SL {fp(t['sl'])} · TP {fp(t['tp'])}{now_s}")
    return "\n".join(out)


def history_text():
    with LOCK:
        cl = [t for t in STATE["trades"] if t["status"] == "closed"][-12:]
    if not cl:
        return "📜 Закрытых сделок пока нет."
    icon = {"win": "✅", "loss": "❌", "timeout": "⏱"}
    out = ["<b>📜 Последние закрытые сделки</b>"]
    for t in reversed(cl):
        out.append(f"{icon[t['result']]} {t['symbol']} {t['tf']} {t['dir'].upper()} · "
                   f"<b>{t['r']:+.2f}R</b> · {ts(t['closed_ts'])}")
    return "\n".join(out)


# =============================================================== signals
def make_trade(sym, tf, sig):
    with LOCK:
        t = {"id": STATE["next_id"], "symbol": sym, "tf": tf, "dir": sig["dir"],
             "entry": sig["entry"], "sl": sig["sl"], "tp": sig["tp"], "rr": sig["rr"],
             "t_open": sig["t_open"], "t_close": sig["t_close"], "status": "open",
             "result": None, "exit": None, "r": 0.0, "closed_ts": None, "created": now_ms()}
        STATE["next_id"] += 1
        STATE["trades"].append(t)
        if len(STATE["trades"]) > 3000:
            STATE["trades"] = STATE["trades"][-3000:]
    return t


def push_signal(sym, tf, candles, sig, cfg):
    long = sig["dir"] == "long"
    head = (f"{'🟢 LONG' if long else '🔴 SHORT'} <b>{sym}</b> · {tf}\n"
            f"Вход: <code>{fp(sig['entry'])}</code>\n"
            f"SL: <code>{fp(sig['sl'])}</code> (−{sig['risk_pct']:.2f}%)\n"
            f"TP: <code>{fp(sig['tp'])}</code> (RR 1:{sig['rr']:.1f})\n"
            f"Сессия: {sig['session']} · свеча {ts(sig['t_open'])} UTC\n")
    reason = build_reason(sig, sym, tf)
    rows = [[("📊 Статистика", "st"), ("📂 Открытые", "op")]]
    if cfg["send_chart"]:
        try:
            png = make_chart(candles, sig, sym, tf)
            full = head + "\n" + reason
            if len(full) <= 1000:
                send_photo(png, full, rows)
            else:
                send_photo(png, head, rows)
                send(reason)
            return
        except Exception as e:
            log("chart error", e)
    send(head + "\n" + reason, rows)


def scan_tf(tf, expected_open, manual=False):
    cfg = dict(STATE["cfg"])
    try:
        syms = get_symbols(cfg)
    except Exception as e:
        log("symbols error", e)
        return 0

    def work(sym):
        try:
            k = BN.klines(sym, tf, 260)
            n = now_ms()
            k = [x for x in k if x[6] < n]
            if not k or k[-1][0] != expected_open:
                return None
            sig = detect(k, cfg)
            return (sym, k, sig) if sig else None
        except Exception:
            return None

    with ThreadPoolExecutor(6) as ex:
        results = [r for r in ex.map(work, syms) if r]
    found = 0
    for sym, k, sig in results:
        with LOCK:
            dup = any(t["symbol"] == sym and t["tf"] == tf and t["t_open"] == sig["t_open"]
                      for t in STATE["trades"][-500:])
            busy = cfg["one_per_symbol"] and any(
                t["symbol"] == sym and t["tf"] == tf and t["status"] == "open" for t in STATE["trades"])
        if dup or busy:
            continue
        make_trade(sym, tf, sig)
        push_signal(sym, tf, k, sig, cfg)
        found += 1
    log(f"scan {tf} candle {ts(expected_open)}: {len(syms)} coins, signals {found}")
    return found


def scanner_loop():
    while not STOP.is_set():
        try:
            if not STATE["cfg"]["paused"]:
                for tf in list(STATE["cfg"]["tfs"]):
                    ms = TF_MS[tf]
                    exp = ((now_ms() - 4000) // ms - 1) * ms      # open_time последней закрытой свечи
                    if STATE["last_scan"].get(tf) != exp:
                        STATE["last_scan"][tf] = exp
                        with SCAN_LOCK:
                            scan_tf(tf, exp)
                        save_state()
        except Exception as e:
            log("scanner error", e)
        STOP.wait(15)


def manual_scan():
    total = 0
    with SCAN_LOCK:
        for tf in list(STATE["cfg"]["tfs"]):
            ms = TF_MS[tf]
            exp = ((now_ms() - 4000) // ms - 1) * ms
            total += scan_tf(tf, exp, manual=True)
    save_state()
    send(f"🔎 Скан завершён. Новых сигналов: <b>{total}</b>"
         + ("" if total else "\n(по последним закрытым свечам сделок по стратегии нет)"))


def tracker_loop():
    while not STOP.is_set():
        try:
            with LOCK:
                op = [t for t in STATE["trades"] if t["status"] == "open"]
            for t in op:
                if STOP.is_set():
                    break
                try:
                    k = BN.klines(t["symbol"], t["tf"], 1000, start=t["t_close"] + 1)
                except Exception:
                    continue
                n = now_ms()
                k = [x for x in k if x[6] < n]
                res = resolve_trade(t, k, int(STATE["cfg"]["timeout_bars"]))
                if res:
                    with LOCK:
                        t.update(status="closed", result=res["result"], exit=res["exit"],
                                 r=res["r"], closed_ts=res["t"])
                    save_state()
                    if STATE["cfg"]["notify_close"]:
                        ic = {"win": "✅ ТЕЙК", "loss": "❌ СТОП", "timeout": "⏱ ТАЙМАУТ"}[res["result"]]
                        send(f"{ic} <b>{t['symbol']}</b> {t['tf']} {t['dir'].upper()}\n"
                             f"Вход {fp(t['entry'])} → выход {fp(res['exit'])}\n"
                             f"Результат: <b>{res['r']:+.2f}R</b> · свечей: {res['bars']}", silent=True)
                time.sleep(0.2)
        except Exception as e:
            log("tracker error", e)
        STOP.wait(60)


# =============================================================== telegram handlers
def show(mid, text, rows):
    if mid:
        edit(mid, text, rows)
    else:
        send(text, rows)


def handle_callback(cq):
    data, mid = cq["data"], cq["message"]["message_id"]
    tg("answerCallbackQuery", {"callback_query_id": cq["id"]})
    cfg = STATE["cfg"]
    back = [[("◀️ Меню", "m")]]
    if data == "m":
        show(mid, main_text(), main_rows())
    elif data == "gs":
        show(mid, "<b>⚙️ Настройки</b>", [[(n, "g:" + g)] for g, n in GROUPS] + [[("◀️ Меню", "m")]])
    elif data.startswith("g:"):
        t, r = group_menu(data[2:])
        show(mid, t, r)
    elif data.startswith("k:"):
        t, r = key_menu(data[2:])
        show(mid, t, r)
    elif data.startswith("s:"):
        _, key, val = data.split(":", 2)
        sp = SPEC[key]
        cfg[key] = float(val) if sp["kind"] == "num" else val
        if sp["kind"] == "num" and float(cfg[key]).is_integer() and key not in ("rr", "min_qvol"):
            cfg[key] = int(cfg[key])
        save_state()
        t, r = key_menu(key)
        show(mid, t, r)
    elif data.startswith("t:"):
        _, key, val = data.split(":", 2)
        cur = cfg[key]
        if val in cur:
            if len(cur) > 1:
                cur.remove(val)
        else:
            cur.append(val)
        if key == "tfs":
            cur.sort(key=lambda x: TF_MS[x])
        save_state()
        t, r = key_menu(key)
        show(mid, t, r)
    elif data.startswith("b:"):
        key = data[2:]
        cfg[key] = not cfg[key]
        save_state()
        t, r = group_menu(SPEC[key]["g"])
        show(mid, t, r)
    elif data.startswith("c:"):
        key = data[2:]
        STATE["awaiting"] = key
        lo, hi = SPEC[key]["rng"]
        show(mid, f"✏️ <b>{SPEC[key]['t']}</b>\nОтправьте число ({lo}…{hi})."
                  + ("\nДоли: 0.3 = 30%." if key in ("min_wick", "max_body", "max_opp", "sl_buffer") else ""),
             [[("Отмена", "k:" + key)]])
    elif data == "st":
        show(mid, stats_text(), back)
    elif data == "op":
        show(mid, open_text(), [[("🔄 Обновить", "op"), ("◀️ Меню", "m")]])
    elif data == "hi":
        show(mid, history_text(), [[("♻️ Сбросить статистику", "rst")], [("◀️ Меню", "m")]])
    elif data == "rst":
        show(mid, "⚠️ Удалить ВСЮ историю сделок и статистику?",
             [[("Да, удалить", "rstok"), ("Отмена", "hi")]])
    elif data == "rstok":
        with LOCK:
            STATE["trades"] = []
        save_state()
        show(mid, "Статистика сброшена.", back)
    elif data == "pause":
        cfg["paused"] = not cfg["paused"]
        save_state()
        show(mid, main_text(), main_rows())
    elif data == "scan":
        send("🔎 Сканирую последние закрытые свечи…", silent=True)
        threading.Thread(target=manual_scan, daemon=True).start()


def handle_message(m):
    text = (m.get("text") or "").strip()
    key = STATE.get("awaiting")
    if key and not text.startswith("/"):
        try:
            v = float(text.replace(",", "."))
            lo, hi = SPEC[key]["rng"]
            if not lo <= v <= hi:
                raise ValueError
            STATE["cfg"][key] = int(v) if v.is_integer() and key not in ("rr", "min_qvol") else v
            STATE["awaiting"] = None
            save_state()
            t, r = key_menu(key)
            send(t, r)
        except ValueError:
            send("Нужно число в допустимом диапазоне. Попробуйте ещё раз.")
        return
    STATE["awaiting"] = None
    if text in ("/stats", "/st"):
        send(stats_text(), [[("◀️ Меню", "m")]])
    elif text == "/open":
        send(open_text(), [[("◀️ Меню", "m")]])
    elif text == "/settings":
        send("<b>⚙️ Настройки</b>", [[(n, "g:" + g)] for g, n in GROUPS] + [[("◀️ Меню", "m")]])
    else:
        send(main_text(), main_rows())


def poll_loop():
    while not STOP.is_set():
        try:
            ups = tg("getUpdates", {"offset": STATE["offset"], "timeout": 25,
                                    "allowed_updates": json.dumps(["message", "callback_query"])}, timeout=35)
            for u in ups or []:
                STATE["offset"] = u["update_id"] + 1
                obj = u.get("callback_query") or u.get("message")
                if not obj:
                    continue
                chat = str((obj.get("message") or obj)["chat"]["id"])
                if not CHAT:
                    tg("sendMessage", {"chat_id": chat, "text":
                       f"Ваш chat_id: {chat}\nДобавьте его в GitHub Secrets как TELEGRAM_CHAT_ID и перезапустите workflow."})
                    continue
                if chat != CHAT:
                    continue
                try:
                    if "callback_query" in u:
                        handle_callback(u["callback_query"])
                    else:
                        handle_message(u["message"])
                except Exception as e:
                    log("handler error", e)
            if ups:
                save_state()
        except Exception as e:
            log("poll error", e)
            time.sleep(3)


# =============================================================== main
def main():
    if not TOKEN:
        sys.exit("TELEGRAM_TOKEN не задан")
    load_state()
    log("start; trades:", len(STATE["trades"]))
    if CHAT:
        if not STATE["welcomed"]:
            STATE["welcomed"] = True
            send("✅ Бот запущен. Это скринер: свеча-доджи снимает ликвидность → разворот.\n\n" + main_text(),
                 main_rows())
        else:
            send("♻️ Плановый перезапуск бота (состояние сохранено).", silent=True)
    threads = [threading.Thread(target=f, daemon=True) for f in (poll_loop, scanner_loop, tracker_loop)]
    for t in threads:
        t.start()
    deadline = time.time() + RUN_SECONDS
    last_git = time.time()
    while time.time() < deadline:
        time.sleep(10)
        save_state()
        if time.time() - last_git > 1800:
            git_push()
            last_git = time.time()
    STOP.set()
    for t in threads:
        t.join(timeout=40)
    save_state()
    git_push()
    log("finished")


if __name__ == "__main__":
    main()
