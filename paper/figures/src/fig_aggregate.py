import json, math, subprocess, sys
import matplotlib
matplotlib.use("pdf")
import matplotlib.pyplot as plt
from matplotlib import font_manager
from matplotlib.patches import Patch

OUT = sys.argv[1] if len(sys.argv) > 1 else "figures/fig-aggregate.pdf"
STATEFUL = ["q23", "q9", "q7", "q20", "q16", "q4", "q19", "q18", "q11", "q5", "q15", "q17", "q8", "q12", "q3"]
PLAIN, TUNE, SF, SLIM_BLUE = "#b4b4b4", "#8fb89c", "#d6ae6b", "#0173b2"
INK, INK2, GRID = "#262626", "#595959", "#e7e7e7"
for name in ("LinBiolinum_R.otf", "LinBiolinum_RB.otf"):
    try:
        p = subprocess.run(["kpsewhich", name], capture_output=True, text=True).stdout.strip()
        if p:
            font_manager.fontManager.addfont(p)
    except FileNotFoundError:
        pass
plt.rcParams.update({"font.family": ["Linux Biolinum O", "DejaVu Sans"], "font.size": 7.5, "axes.edgecolor": "#c2c2c2",
                     "axes.linewidth": 0.6, "xtick.color": INK2, "ytick.color": INK2, "pdf.fonttype": 42})
d = json.load(open("data/fig-gainmap.json"))
for q, r in json.load(open("data/stateless-reuse.json")).items():
    d["gain"][q]["best\ntuning"] = r["gain"]
try:
    sfd = json.load(open("data/streamfusion.json")); vm = {r["q"]: r for r in json.load(open("data/main.json"))}
except FileNotFoundError:
    sfd = {}
for q in d["gain"]:
    v = sfd.get(q) or {}
    d["gain"][q]["StreamFusion"] = v["gain"] if v.get("gain") else float("nan")
    st0 = (vm.get(q) or {}).get("stock", {}).get("state")
    if v.get("failed"):
        d["keep_of_stock_log10"][q]["StreamFusion"] = 0.0
    elif v.get("sf_state") and st0:
        d["keep_of_stock_log10"][q]["StreamFusion"] = math.log10(v["sf_state"] / st0)
    else:
        d["keep_of_stock_log10"][q]["StreamFusion"] = float("nan")
STATELESS = [q for q in d["gain"] if q not in STATEFUL and "geomean" not in q]
gm = lambda v: math.exp(sum(map(math.log, v)) / len(v))
ARMS = [("plain DataStream", ["plain\nDataStream"], PLAIN), ("best tuning", ["best\ntuning"], TUNE),
        ("StreamFusion", ["StreamFusion"], SF), ("SLIM", ["SLIM\nattempt 1", "SLIM\nattempt 2"], SLIM_BLUE)]
GROUPS = [("15 stateful queries", STATEFUL, 0.0), ("7 stateless queries", STATELESS, 4.6)]

def per_query(qs, keys, field):
    out = []
    for q in qs:
        v = [d[field][q][k] for k in keys if d[field][q][k] == d[field][q][k]]
        if v:
            out.append(gm(v) if field == "gain" else 100 * 10 ** (sum(v) / len(v)))
    return out

def stats(qs, keys):
    g = [d["gain"][q][k] for q in qs for k in keys if d["gain"][q][k] == d["gain"][q][k]]
    s = [100 * 10 ** d["keep_of_stock_log10"][q][k] for q in qs for k in keys if q in STATEFUL
         and d["keep_of_stock_log10"][q][k] == d["keep_of_stock_log10"][q][k]]
    return ((gm(g), min(g), max(g)) if g else None), (gm(s) if s else None)

fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(3.33, 2.9), sharex=True, gridspec_kw={"hspace": 0.1, "height_ratios": [1, 1]})
for ax in (ax1, ax2):
    ax.set_yscale("log"); ax.grid(axis="y", color=GRID, linewidth=0.5); ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    ax.tick_params(length=2, width=0.5)
    ax.axvline(3.8, color="#c2c2c2", lw=0.6, ls=":")
W = 0.72

def sem_bar(ax, x, vals):
    logs = [math.log(v) for v in vals]
    n = len(logs); mu = sum(logs) / n
    se = (sum((l - mu) ** 2 for l in logs) / (n - 1)) ** 0.5 / n ** 0.5 if n > 1 else 0.0
    lo, hi = math.exp(mu - se), math.exp(mu + se)
    ax.errorbar([x], [math.exp(mu)], yerr=[[math.exp(mu) - lo], [hi - math.exp(mu)]], fmt="none", ecolor=INK,
                elinewidth=0.7, capsize=1.8, capthick=0.7, zorder=4)
    return hi

fmt_g = lambda m: f"{m:.1f}×" if m < 10 else f"{m:.0f}×"
fmt_k = lambda k: (f"{k:.1f}" if k < 10 else f"{k:.0f}") + "%"
summary = {}
for gname, qs, x0 in GROUPS:
    for j, (lab, keys, col) in enumerate(ARMS):
        x = x0 + j; g, k = stats(qs, keys); bold = "bold" if lab == "SLIM" else "normal"
        summary[f"{gname}: {lab}"] = dict(gain_gmean_min_max=g, state_kept_pct_gmean=k)
        if g is None:
            ax1.text(x, 1.15, "not\nmeasured", ha="center", va="bottom", color=INK2, fontsize=5.8, linespacing=0.95)
            continue
        m, lo, hi = g
        ax1.bar([x], [m - 1], bottom=1, width=W, color=col, edgecolor="white", lw=0.6)
        top = sem_bar(ax1, x, per_query(qs, keys, "gain"))
        ax1.text(x, top * 1.25, fmt_g(m), ha="center", va="bottom", color=INK, fontsize=7, fontweight=bold)
        if k is not None:
            ax2.bar([x], [100 - k], bottom=k, width=W, color=col, edgecolor="white", lw=0.6)
            sem_bar(ax2, x, per_query(qs, keys, "keep_of_stock_log10"))
            ax2.text(x, 0.36, fmt_k(k), ha="center", va="bottom", color=INK, fontsize=7, fontweight=bold)
ax1.axhline(1, color=INK2, lw=0.6, ls=":")
ax1.set_ylim(0.6, 120); ax1.set_yticks([1, 10, 100], ["1×", "10×", "100×"])
ax1.set_ylabel("gain over stock Flink", color=INK2)
ax2.axhline(100, color=INK2, lw=0.6, ls=":")
ax2.set_ylim(0.25, 250); ax2.set_yticks([1, 10, 100], ["1%", "10%", "100%"])
ax2.set_ylabel("state kept,\n% of stock Flink's", color=INK2)
ax2.add_patch(plt.Rectangle((4.05, 0.25), 4.1, 250, facecolor="none", edgecolor="#8a8a8a", hatch="////", lw=0, zorder=1))
ax2.text(6.1, 8, "no state\nto remove", ha="center", va="center", color=INK, fontsize=6.5, zorder=3,
         bbox=dict(boxstyle="round,pad=0.35", fc="white", ec="none"))
ax2.text(3.7, 112, "stock Flink", color=INK2, va="bottom", ha="right", fontsize=6.3)
ax2.set_xticks([1.5, 6.1], [g[0] for g in GROUPS], color=INK, fontsize=7.2)
ax2.tick_params(axis="x", length=0); ax1.tick_params(axis="x", length=0)
ax2.set_xlim(-0.55, 8.15)
fig.legend(handles=[Patch(color=c, label=l) for l, _, c in ARMS], loc="upper center", bbox_to_anchor=(0.55, 1.02), ncol=4,
           frameon=False, fontsize=6.5, handlelength=0.9, handletextpad=0.3, columnspacing=0.8)
fig.savefig(OUT, bbox_inches="tight", pad_inches=0.02)
if OUT == "figures/fig-aggregate.pdf":
    json.dump(summary, open("data/fig-aggregate.json", "w"), indent=1)
print(summary)
