"""
Стратегия: свеча-ДОДЖИ, которая снимает ликвидность.

ЛОНГ:
  1. Есть незатронутый swing low (под ним стоят стопы покупателей = ликвидность).
  2. Закрытая свеча уходит НИЖЕ этого минимума (тень), но ЗАКРЫВАЕТСЯ ВЫШЕ уровня
     -> ложный пробой, ликвидность снята.
  3. Свеча - доджи: маленькое тело, длинная тень в сторону снятия, короткая
     противоположная тень (продавцы выбиты, покупатели забрали всё).
  4. Вход по закрытию свечи, стоп за тенью, тейк по RR или до ближайшей
     ликвидности с другой стороны.
ШОРТ - зеркально (снимается swing high).

Свечи: [open_time, open, high, low, close, volume, close_time]
"""

T, O, H, L, C, V, TC = range(7)

DEFAULTS = {
    # основное
    "tfs": ["15m", "1h"],
    "direction": "both",
    "sessions": ["asia", "london", "ny", "other"],
    # свеча-доджи
    "min_wick": 0.60,        # тень снятия >= 60% диапазона свечи
    "max_body": 0.30,        # тело <= 30% диапазона
    "max_opp": 0.30,         # противоположная тень <= 30%
    "min_pierce": 0.02,      # на сколько % цены тень должна уйти за уровень
    "min_range_atr": 0.8,    # диапазон свечи >= 0.8 ATR(14)
    "vol_mult": 1.2,         # объём >= 1.2 x среднего за 20 свечей (0 = выкл)
    # уровень ликвидности
    "pivot_n": 3,
    "lookback": 60,
    "min_age": 5,
    "ema": "off",            # off / ema200
    # сделка
    "rr": 2.0,
    "tp_mode": "rr",         # rr / liq
    "sl_buffer": 0.10,       # отступ стопа за тень, доля диапазона свечи
    "max_risk_pct": 3.0,     # макс. расстояние до стопа в % (0 = выкл)
    "timeout_bars": 100,     # закрыть по рынку через N свечей (0 = выкл)
    "one_per_symbol": True,
    # рынок
    "top_n": 150,
    "min_qvol": 5.0,         # млн USDT за 24ч
    # уведомления
    "notify_close": True,
    "send_chart": True,
    "paused": False,
}

SESSIONS = {"asia": (0, 8), "london": (8, 16), "ny": (13, 21)}
SESSION_NAMES = {"asia": "Азия", "london": "Лондон", "ny": "Нью-Йорк", "other": "вне сессий"}

TF_MS = {
    "5m": 300_000, "15m": 900_000, "30m": 1_800_000, "1h": 3_600_000,
    "2h": 7_200_000, "4h": 14_400_000, "1d": 86_400_000,
}


# ---------------------------------------------------------------- helpers
def fp(x):
    x = float(x)
    a = abs(x)
    d = 2 if a >= 100 else 4 if a >= 1 else 5 if a >= 0.1 else 6 if a >= 0.01 else 8
    return f"{x:.{d}f}"


def atr(c, i, n=14):
    s, k0 = 0.0, max(1, i - n)
    cnt = 0
    for k in range(k0, i):
        tr = max(c[k][H] - c[k][L], abs(c[k][H] - c[k - 1][C]), abs(c[k][L] - c[k - 1][C]))
        s += tr
        cnt += 1
    return s / cnt if cnt else 0.0


def ema_last(values, n):
    k = 2 / (n + 1)
    e = values[0]
    for v in values[1:]:
        e = v * k + e * (1 - k)
    return e


def session_of(t_open_ms):
    h = (t_open_ms // 3_600_000) % 24
    hit = [name for name, (a, b) in SESSIONS.items() if a <= h < b]
    return hit or ["other"]


def in_sessions(t_open_ms, selected):
    return any(s in selected for s in session_of(t_open_ms))


def untouched_pivots(c, i, cfg, kind):
    """Незатронутые swing low / high до свечи i (не включая её)."""
    pn = int(cfg["pivot_n"])
    first = max(pn, i - int(cfg["lookback"]))
    last = i - max(pn + 1, int(cfg["min_age"]))
    out = []
    for j in range(first, last + 1):
        if kind == "low":
            v = c[j][L]
            ok = True
            for k in range(j - pn, i):
                if k == j:
                    continue
                if (k < j and c[k][L] <= v) or (k > j and c[k][L] < v):
                    ok = False
                    break
        else:
            v = c[j][H]
            ok = True
            for k in range(j - pn, i):
                if k == j:
                    continue
                if (k < j and c[k][H] >= v) or (k > j and c[k][H] > v):
                    ok = False
                    break
        if ok:
            out.append((j, v))
    return out


# ---------------------------------------------------------------- detection
def detect(c, cfg):
    """Ищет сигнал на ПОСЛЕДНЕЙ (закрытой) свече списка c."""
    i = len(c) - 1
    if i < max(int(cfg["lookback"]), 30) + int(cfg["pivot_n"]) + 2:
        return None
    cd = c[i]
    o, h, l, cl = cd[O], cd[H], cd[L], cd[C]
    rng = h - l
    if rng <= 0 or cl <= 0:
        return None

    body_pct = abs(cl - o) / rng
    if body_pct > cfg["max_body"]:
        return None                                   # это не доджи
    up_pct = (h - max(o, cl)) / rng
    lo_pct = (min(o, cl) - l) / rng

    a = atr(c, i)
    if cfg["min_range_atr"] > 0 and a > 0 and rng < cfg["min_range_atr"] * a:
        return None                                   # слишком мелкая свеча

    vol_ratio = None
    prev = [x[V] for x in c[max(0, i - 20):i]]
    if prev and sum(prev) > 0:
        vol_ratio = cd[V] / (sum(prev) / len(prev))
    if cfg["vol_mult"] > 0 and (vol_ratio is None or vol_ratio < cfg["vol_mult"]):
        return None

    if not in_sessions(cd[T], cfg["sessions"]):
        return None

    side = None
    if cfg["direction"] in ("both", "long") and lo_pct >= cfg["min_wick"] and up_pct <= cfg["max_opp"]:
        side = "long"
    elif cfg["direction"] in ("both", "short") and up_pct >= cfg["min_wick"] and lo_pct <= cfg["max_opp"]:
        side = "short"
    if side is None:
        return None

    if cfg["ema"] == "ema200":
        if i < 200:
            return None
        e = ema_last([x[C] for x in c[:i + 1]], 200)
        if (side == "long" and cl < e) or (side == "short" and cl > e):
            return None

    # --- уровень ликвидности, который снесла тень
    kind = "low" if side == "long" else "high"
    piv = untouched_pivots(c, i, cfg, kind)
    pf = cfg["min_pierce"] / 100.0
    swept = []
    for j, lv in piv:
        if side == "long" and l < lv * (1 - pf) and cl > lv:
            swept.append((j, lv))
        if side == "short" and h > lv * (1 + pf) and cl < lv:
            swept.append((j, lv))
    if not swept:
        return None
    j, level = max(swept, key=lambda x: x[1]) if side == "long" else min(swept, key=lambda x: x[1])
    eq_count = sum(1 for _, v in piv if abs(v - level) / level <= 0.002)
    pierce_pct = abs((l if side == "long" else h) - level) / level * 100

    # --- параметры сделки
    entry = cl
    if side == "long":
        sl = l - cfg["sl_buffer"] * rng
        risk = entry - sl
    else:
        sl = h + cfg["sl_buffer"] * rng
        risk = sl - entry
    if risk <= 0:
        return None
    risk_pct = risk / entry * 100
    if cfg["max_risk_pct"] > 0 and risk_pct > cfg["max_risk_pct"]:
        return None

    tp, tp_kind = None, "rr"
    if cfg["tp_mode"] == "liq":
        opp = untouched_pivots(c, i, {**cfg, "min_age": 2}, "high" if side == "long" else "low")
        if side == "long":
            cands = [v for _, v in opp if v > entry]
            tgt = min(cands) if cands else None
        else:
            cands = [v for _, v in opp if v < entry]
            tgt = max(cands) if cands else None
        if tgt is not None and abs(tgt - entry) >= risk:
            tp, tp_kind = tgt, "liq"
    if tp is None:
        tp = entry + cfg["rr"] * risk if side == "long" else entry - cfg["rr"] * risk
    rr = abs(tp - entry) / risk

    return {
        "dir": side, "i": i, "t_open": cd[T], "t_close": cd[TC],
        "level": level, "level_idx": j, "level_age": i - j, "eq_count": eq_count,
        "swept_count": len(swept), "pierce_pct": pierce_pct,
        "body_pct": body_pct, "wick_pct": lo_pct if side == "long" else up_pct,
        "opp_pct": up_pct if side == "long" else lo_pct,
        "vol_ratio": vol_ratio, "range_atr": (rng / a) if a > 0 else None,
        "entry": entry, "sl": sl, "tp": tp, "rr": rr, "tp_kind": tp_kind,
        "risk_pct": risk_pct, "wick_extreme": l if side == "long" else h,
        "session": "/".join(SESSION_NAMES[s] for s in session_of(cd[T])),
    }


# ---------------------------------------------------------------- text
def build_reason(sig, symbol, tf):
    long = sig["dir"] == "long"
    who_out, who_in = ("продавцов", "покупатели") if long else ("покупателей", "продавцы")
    liq = "swing low" if long else "swing high"
    side_word = "ниже" if long else "выше"
    stops = "стопы покупателей" if long else "стопы продавцов"
    eq = f" (equal {'lows' if long else 'highs'} ×{sig['eq_count']} — ликвидности ещё больше)" if sig["eq_count"] > 1 else ""
    vol = f", объём ×{sig['vol_ratio']:.1f} от среднего" if sig.get("vol_ratio") else ""
    tp_txt = "до ближайшей ликвидности с другой стороны" if sig["tp_kind"] == "liq" else f"по RR 1:{sig['rr']:.1f}"
    return (
        f"<b>Почему входим:</b>\n"
        f"1️⃣ Ликвидность: {liq} <code>{fp(sig['level'])}</code> ({sig['level_age']} св. назад) никто не трогал — "
        f"за ним лежат {stops}{eq}.\n"
        f"2️⃣ Снятие: тень ушла {side_word} уровня на {sig['pierce_pct']:.2f}% до <code>{fp(sig['wick_extreme'])}</code>, "
        f"но свеча ЗАКРЫЛАСЬ обратно {'выше' if long else 'ниже'} уровня — ложный пробой.\n"
        f"3️⃣ Доджи: тело {sig['body_pct'] * 100:.0f}% свечи, тень снятия {sig['wick_pct'] * 100:.0f}%, "
        f"противоположная {sig['opp_pct'] * 100:.0f}%{vol}. Ликвидность забрали, {who_in} "
        f"перехватили цену, {who_out} выбили — движение разворачивается {'вверх' if long else 'вниз'}.\n"
        f"4️⃣ Вход по закрытию свечи, стоп за тенью, тейк {tp_txt}."
    )


# ---------------------------------------------------------------- trade tracking
def resolve_trade(tr, candles, timeout_bars=0):
    """candles - ЗАКРЫТЫЕ свечи после сигнальной. Возвращает None или dict результата.
    Если в одной свече задеты и стоп и тейк - считаем СТОП (консервативно)."""
    long = tr["dir"] == "long"
    risk = abs(tr["entry"] - tr["sl"])
    bars = 0
    for x in candles:
        if x[T] <= tr["t_open"]:
            continue
        bars += 1
        hit_sl = x[L] <= tr["sl"] if long else x[H] >= tr["sl"]
        hit_tp = x[H] >= tr["tp"] if long else x[L] <= tr["tp"]
        if hit_sl:
            return {"result": "loss", "exit": tr["sl"], "r": -1.0, "t": x[TC], "bars": bars}
        if hit_tp:
            r = abs(tr["tp"] - tr["entry"]) / risk
            return {"result": "win", "exit": tr["tp"], "r": r, "t": x[TC], "bars": bars}
        if timeout_bars and bars >= timeout_bars:
            r = ((x[C] - tr["entry"]) if long else (tr["entry"] - x[C])) / risk
            return {"result": "timeout", "exit": x[C], "r": r, "t": x[TC], "bars": bars}
    return None
