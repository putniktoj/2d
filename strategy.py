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
    # вход от FVG (после снятия ликвидности)
    "entry_mode": "fvg",     # fvg = лимитка в FVG после подтверждения / close = по закрытию доджи
    "fvg_point": "near",     # near = ближний край FVG / mid = 50% / far = дальний край
    "fvg_wait": 6,           # сколько свечей после доджи ждём импульс с FVG
    "fvg_expire": 8,         # сколько свечей живёт лимитка до входа
    "fvg_min_body": 0.6,     # тело импульсной свечи >= 60% её диапазона
    "fvg_min_atr": 1.0,      # диапазон импульсной свечи >= 1.0 x ATR
    "fvg_min_gap": 0.2,      # размер FVG >= 0.2 x ATR
    # уведомления
    "notify_setup": False,   # тихое сообщение «доджи снял ликвидность, ждём FVG»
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
        "level": level, "level_idx": j, "level_t": c[j][T], "level_age": i - j, "eq_count": eq_count,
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
    text = (
        f"<b>Почему входим:</b>\n"
        f"1️⃣ Ликвидность: {liq} <code>{fp(sig['level'])}</code> ({sig['level_age']} св. назад) никто не трогал — "
        f"за ним лежат {stops}{eq}.\n"
        f"2️⃣ Снятие: тень ушла {side_word} уровня на {sig['pierce_pct']:.2f}% до <code>{fp(sig['wick_extreme'])}</code>, "
        f"но свеча ЗАКРЫЛАСЬ обратно {'выше' if long else 'ниже'} уровня — ложный пробой.\n"
        f"3️⃣ Доджи: тело {sig['body_pct'] * 100:.0f}% свечи, тень снятия {sig['wick_pct'] * 100:.0f}%, "
        f"противоположная {sig['opp_pct'] * 100:.0f}%{vol}. Ликвидность забрали, {who_in} "
        f"перехватили цену, {who_out} выбили — движение разворачивается {'вверх' if long else 'вниз'}.\n"
    )
    f = sig.get("fvg")
    if f:
        pt = {"near": "ближнем крае", "mid": "50% (CE)", "far": "дальнем крае"}[f["point"]]
        text += (
            f"4️⃣ Подтверждение: после доджи импульсная свеча (тело {f['body'] * 100:.0f}%, {f['range_atr']:.1f}×ATR) "
            f"закрылась {'выше максимума' if long else 'ниже минимума'} доджи — структура сломана в сторону разворота. "
            f"Она оставила FVG (имбаланс) <code>{fp(f['bottom'])}</code>–<code>{fp(f['top'])}</code> ({f['gap_atr']:.1f}×ATR).\n"
            f"5️⃣ Вход лимиткой на {pt} FVG: ждём возврат цены в имбаланс. Стоп за тенью снятия, тейк {tp_txt}. "
            f"Если цена уйдёт без возврата или ордер не исполнится за {sig.get('expire', '?')} св. — сделки не будет."
        )
    else:
        text += f"4️⃣ Вход по закрытию свечи, стоп за тенью, тейк {tp_txt}."
    return text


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


# ---------------------------------------------------------------- FVG-вход
def find_fvg(c, s, side, cfg):
    """c[s] - сигнальная доджи; c[s+1:] - ЗАКРЫТЫЕ свечи после неё.
    Ищет ИМПУЛЬСНЫЙ FVG: средняя свеча - сильный импульс в сторону разворота, который
    закрылся за экстремумом доджи (слом структуры), и между свечами 1 и 3 остался гэп.
    Из нескольких кандидатов берёт самый крупный (в ATR). Возвращает dict или None."""
    last = len(c) - 1
    best = None
    for k in range(s + 1, last):                       # нужна свеча k+1
        a, d, e = c[k - 1], c[k], c[k + 1]
        rng = d[H] - d[L]
        if rng <= 0:
            continue
        at = atr(c, k)
        body = abs(d[C] - d[O]) / rng
        if body < cfg["fvg_min_body"]:
            continue
        if at > 0 and rng < cfg["fvg_min_atr"] * at:
            continue
        if side == "long":
            if not (d[C] > d[O] and d[C] > c[s][H]):
                continue
            bottom, top = a[H], e[L]
        else:
            if not (d[C] < d[O] and d[C] < c[s][L]):
                continue
            top, bottom = a[L], e[H]
        gap = top - bottom
        if gap <= 0:
            continue
        if at > 0 and gap < cfg["fvg_min_gap"] * at:
            continue
        score = gap / at if at > 0 else gap
        if best is None or score > best["score"]:
            best = {"k": k, "a_idx": k - 1, "top": top, "bottom": bottom, "body": body,
                    "range_atr": (rng / at) if at > 0 else 0.0,
                    "gap_atr": (gap / at) if at > 0 else 0.0, "score": score}
    return best


def build_fvg_signal(base, c, s, f, cfg):
    """Собирает лимитный сигнал: вход в FVG, стоп за тенью снятия (из base), тейк по RR / до ликвидности."""
    side = base["dir"]
    long = side == "long"
    top, bot = f["top"], f["bottom"]
    near, far = (top, bot) if long else (bot, top)
    entry = {"near": near, "mid": (top + bot) / 2, "far": far}[cfg["fvg_point"]]
    # если цена после FVG уже заходила в точку входа - ордер бы уже исполнился, мы опоздали
    for x in c[f["k"] + 2:]:
        if (long and x[L] <= entry) or (not long and x[H] >= entry):
            return None
    sl = base["sl"]
    risk = (entry - sl) if long else (sl - entry)
    if risk <= 0:
        return None
    risk_pct = risk / entry * 100
    if cfg["max_risk_pct"] > 0 and risk_pct > cfg["max_risk_pct"]:
        return None
    tp, tp_kind = None, "rr"
    if base.get("tp_kind") == "liq":
        t0 = base["tp"]
        if ((long and t0 > entry) or (not long and t0 < entry)) and abs(t0 - entry) >= risk:
            tp, tp_kind = t0, "liq"
    if tp is None:
        tp = entry + cfg["rr"] * risk if long else entry - cfg["rr"] * risk
    last = len(c) - 1
    sig = dict(base)
    sig.update({
        "entry": entry, "sl": sl, "tp": tp, "rr": abs(tp - entry) / risk, "tp_kind": tp_kind,
        "risk_pct": risk_pct, "i": last, "sweep_idx": s, "t_place": c[last][TC],
        "expire": int(cfg["fvg_expire"]),
        "level_idx": next((j for j, x in enumerate(c) if x[T] == base.get("level_t")), 0),
        "fvg": {"a_idx": f["a_idx"], "k_idx": f["k"], "top": top, "bottom": bot, "body": f["body"],
                "range_atr": f["range_atr"], "gap_atr": f["gap_atr"], "point": cfg["fvg_point"]},
    })
    return sig


def resolve_limit(tr, candles, expire_bars, timeout_bars=0):
    """Лимитная заявка (статус pending). candles - ЗАКРЫТЫЕ свечи после t_place.
    Возвращает {"filled": {"t","tc"}|None, "result": dict|None, "cancel": текст|None}.
    Консервативно: если в свече исполнения задет и стоп - это убыток; тейк в свече входа не засчитывается.
    Если цена дошла до тейка, так и не вернувшись в точку входа - заявка отменяется."""
    long = tr["dir"] == "long"
    bars = 0
    for idx, x in enumerate(candles):
        if x[T] <= tr["t_place"]:
            continue
        bars += 1
        touched = x[L] <= tr["entry"] if long else x[H] >= tr["entry"]
        if touched:
            fill = {"t": x[T], "tc": x[TC]}
            sl_hit = x[L] <= tr["sl"] if long else x[H] >= tr["sl"]
            if sl_hit:
                return {"filled": fill, "cancel": None,
                        "result": {"result": "loss", "exit": tr["sl"], "r": -1.0, "t": x[TC], "bars": 1}}
            res = resolve_trade({**tr, "t_open": x[T]}, candles[idx + 1:], timeout_bars)
            return {"filled": fill, "result": res, "cancel": None}
        if (long and x[H] >= tr["tp"]) or (not long and x[L] <= tr["tp"]):
            return {"filled": None, "result": None, "cancel": "цена ушла к тейку без возврата в FVG"}
        if expire_bars and bars >= expire_bars:
            return {"filled": None, "result": None, "cancel": f"не исполнилась за {int(expire_bars)} св."}
    return {"filled": None, "result": None, "cancel": None}
