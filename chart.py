import io
import datetime as dt

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Rectangle, Ellipse

from strategy import T, O, H, L, C, fp

BG, GRID, UP, DN = "#131722", "#232734", "#089981", "#f23645"


def make_chart(c, sig, symbol, tf, n=70, ext=10):
    i = sig["i"]
    start = max(0, i - n + 1)
    seg = c[start:i + 1]
    m = len(seg)
    long = sig["dir"] == "long"

    fig, ax = plt.subplots(figsize=(9, 6), dpi=110)
    fig.patch.set_facecolor(BG)
    ax.set_facecolor(BG)

    for k, cd in enumerate(seg):
        col = UP if cd[C] >= cd[O] else DN
        ax.plot([k, k], [cd[L], cd[H]], color=col, lw=1, zorder=2)
        ax.add_patch(Rectangle((k - 0.33, min(cd[O], cd[C])), 0.66,
                               max(abs(cd[C] - cd[O]), (cd[H] - cd[L]) * 0.004),
                               color=col, zorder=3))

    # уровень ликвидности
    lx = max(0, sig["level_idx"] - start)
    ax.hlines(sig["level"], lx, m - 1 + ext, colors="#29b6f6", lw=1.8, zorder=4)
    ax.text(lx + 0.5, sig["level"], "  Liquidity", color="#e0e0e0", fontsize=11,
            va="top" if long else "bottom", zorder=6)

    # кружок на снятии (как на скриншоте)
    sidx = sig.get("sweep_idx", i)
    sx = max(0, sidx - start)
    sw = c[sidx]
    rng = sw[H] - sw[L]
    cy = (sig["level"] + sig["wick_extreme"]) / 2
    hgt = abs(sig["level"] - sig["wick_extreme"]) * 2.8 + rng * 0.25
    ax.add_patch(Ellipse((sx, cy), 4.5, hgt, fill=False, ec="#ff5252", lw=2, zorder=7))

    # FVG (имбаланс), от которого стоит лимитка
    fv = sig.get("fvg")
    if fv:
        fx = max(0, fv["a_idx"] - start)
        ax.add_patch(Rectangle((fx - 0.4, fv["bottom"]), (m - 1 + ext) - fx + 0.4, fv["top"] - fv["bottom"],
                               color="#ffb300", alpha=0.25, zorder=1))
        ax.text(fx + 0.2, fv["top"], "FVG", color="#ffb300", fontsize=10, va="bottom", zorder=6)

    # вход / стоп / тейк
    x0, x1 = m - 1, m - 1 + ext
    ax.add_patch(Rectangle((x0, min(sig["entry"], sig["tp"])), ext, abs(sig["tp"] - sig["entry"]),
                           color=UP, alpha=0.15, zorder=1))
    ax.add_patch(Rectangle((x0, min(sig["entry"], sig["sl"])), ext, abs(sig["sl"] - sig["entry"]),
                           color=DN, alpha=0.15, zorder=1))
    for price, col, lab in ((sig["entry"], "#ffffff", "ENTRY"), (sig["sl"], DN, "SL"), (sig["tp"], UP, "TP")):
        ax.hlines(price, x0, x1, colors=col, lw=1.2, linestyles="--", zorder=5)
        ax.text(x1 + 0.2, price, f"{lab} {fp(price)}", color=col, fontsize=9, va="center", zorder=6)

    lo = min(min(x[L] for x in seg), sig["sl"])
    hi = max(max(x[H] for x in seg), sig["tp"])
    pad = (hi - lo) * 0.05
    ax.set_ylim(lo - pad, hi + pad)
    ax.set_xlim(-1, x1 + 9)

    ticks = list(range(0, m, max(1, m // 6)))
    ax.set_xticks(ticks)
    ax.set_xticklabels(
        [dt.datetime.utcfromtimestamp(seg[k][T] / 1000).strftime("%d.%m %H:%M") for k in ticks],
        color="#9aa0aa", fontsize=8)
    ax.tick_params(axis="y", colors="#9aa0aa", labelsize=8)
    ax.grid(color=GRID, lw=0.6)
    for s in ax.spines.values():
        s.set_color(GRID)
    title = f"{symbol} · {tf} · {'LONG' if long else 'SHORT'}  —  Doji sweep{' + FVG limit' if fv else ''} (UTC)"
    ax.set_title(title, color="#e0e0e0", fontsize=12, loc="left")
    fig.tight_layout()

    buf = io.BytesIO()
    fig.savefig(buf, format="png", facecolor=BG)
    plt.close(fig)
    return buf.getvalue()
