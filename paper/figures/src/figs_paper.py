import json
import math
import subprocess
import sys
from pathlib import Path

import matplotlib as mpl
mpl.use("pdf")
import matplotlib.pyplot as plt
import numpy as np
import seaborn as sns
from matplotlib import font_manager
from matplotlib.lines import Line2D
from matplotlib.patches import Patch

ROOT = Path(__file__).resolve().parents[2]
DATA, OUT = ROOT / "data", ROOT / "figures"

for f in sorted(Path.home().glob("Library/Fonts/LinBiolinum_R*.ttf")) + sorted(Path.home().glob(".local/share/fonts/LinBiolinum_R*.ttf")):
    font_manager.fontManager.addfont(str(f))
if not any("Biolinum" in f.name for f in font_manager.fontManager.ttflist):
    for name in ("LinBiolinum_R.otf", "LinBiolinum_RB.otf", "LinBiolinum_RI.otf"):
        try:
            p = subprocess.run(["kpsewhich", name], capture_output=True, text=True).stdout.strip()
            if p:
                font_manager.fontManager.addfont(p)
        except FileNotFoundError:
            pass
sns.set_theme(style="ticks", context="paper", font="Linux Biolinum O")
mpl.rcParams.update({"pdf.fonttype": 42, "axes.linewidth": 0.6, "xtick.major.width": 0.6, "ytick.major.width": 0.6,
                     "hatch.linewidth": 0.4})
PAL = sns.color_palette("colorblind")
ST = ["q3", "q4", "q5", "q7", "q8", "q9", "q11", "q12", "q15", "q16", "q17", "q18", "q19", "q20", "q23"]
FLOOR = 14.0
R = {r["q"]: r for r in json.load(open(DATA / "main.json"))}
BY_STOCK = lambda q: -R[q]["stock"]["cpu"]
load = lambda name: json.load(open(DATA / f"fig-{name}.json"))
gm = lambda v: math.exp(sum(map(math.log, v)) / len(v))

def finish(fig, axes):
    for ax in axes:
        ax.tick_params(labelsize=6.3, length=2.5)
        sns.despine(ax=ax)
    fig.tight_layout(pad=0.2)

def teaser():
    C_STOCK, C_GEN, C_UNS = "0.62", PAL[0], sns.light_palette(PAL[0], 4)[2]
    rows = []
    for q, J in R.items():
        j = [J["slim1"]["cpu"], J["slim2"]["cpu"]]
        gs = [J["stock"]["cpu"] / x for x in j if x]
        if not gs:
            continue
        rng = lambda a: (min(a["runs"]), max(a["runs"])) if a.get("runs") else None
        rows.append(dict(q=q, rs=rng(J["stock"]), rj=[rng(J["slim1"]), rng(J["slim2"])], stock=J["stock"]["cpu"], j=j,
                         stateful=q in ST, gain=gm(gs)))
    rows.sort(key=lambda r: (not r["stateful"], -r["stock"]))
    fig, ax = plt.subplots(figsize=(7.0, 1.95))
    w, xs = 0.28, range(len(rows))
    ERR = dict(lw=0.8, capsize=1.2, capthick=0.8, ecolor="0.1")
    yerr = lambda vals, rngs: [[v - (g[0] if g else v) for v, g in zip(vals, rngs)], [(g[1] if g else v) - v for v, g in zip(vals, rngs)]]
    ax.bar([x - w for x in xs], [r["stock"] for r in rows], w, color=C_STOCK, lw=0,
           yerr=yerr([r["stock"] for r in rows], [r["rs"] for r in rows]), error_kw=ERR)
    for k, col in ((0, C_GEN), (1, C_UNS)):
        vals = [r["j"][k] or 0 for r in rows]
        ax.bar([x + k * w for x in xs], vals, w, color=col, lw=0.4 if k else 0, edgecolor=C_GEN if k else None,
               hatch="////" if k else None, yerr=yerr(vals, [r["rj"][k] if r["j"][k] else None for r in rows]), error_kw=ERR)
    xr = len(rows) - 0.4
    for yv, lab in ((FLOOR, "pass-through"), (3 * FLOOR, "3× target")):
        ax.axhline(yv, color="0.35", lw=0.6, ls=":", zorder=0)
        ax.text(1.004, yv, lab, transform=ax.get_yaxis_transform(), ha="left", va="center", fontsize=6.0, color="0.25",
                clip_on=False, linespacing=0.95)
    nsf = sum(r["stateful"] for r in rows)
    ax.axvline(nsf - 0.5, color="0.55", lw=0.6, ls=":")
    ax.text((nsf - 1) / 2, 16000, f"stateful queries ({nsf})", ha="center", va="top", fontsize=6.8, color="0.3")
    ax.text(nsf + (len(rows) - nsf - 1) / 2, 16000, f"stateless ({len(rows) - nsf})", ha="center", va="top", fontsize=6.8, color="0.3")
    for x, r in zip(xs, rows):
        g = r["gain"]
        ax.text(x, r["stock"] * 1.15, f"{g:.0f}×" if g >= 100 else f"{g:.1f}×", ha="center", va="bottom", fontsize=6.4, color="0.15")
    ax.set_yscale("log"); ax.set_ylim(3, 30000); ax.set_xlim(-0.6, xr)
    ax.set_xticks(list(xs)); ax.set_xticklabels([r["q"] for r in rows], fontsize=6.8)
    ax.set_ylabel("CPU seconds\n(50 M events)", fontsize=7.2, linespacing=1.0)
    ax.tick_params(axis="y", labelsize=6.5, length=2.5); ax.tick_params(axis="x", length=0)
    sns.despine(ax=ax)
    ax.legend(handles=[Patch(color=C_STOCK, label="stock Flink"), Patch(color=C_GEN, label="SLIM, attempt 1"),
                       Patch(facecolor=C_UNS, edgecolor=C_GEN, hatch="////", label="SLIM, attempt 2")],
              fontsize=7, frameon=False, loc="upper right", ncol=3, handlelength=1.0, borderaxespad=0.0, bbox_to_anchor=(1.0, 1.1))
    fig.tight_layout(pad=0.2); fig.subplots_adjust(right=0.925)
    return fig, "fig1"

CCOL = {"restore": PAL[4], "state backend": PAL[3], "operator logic": PAL[0], "serialization": "0.6", "generator": PAL[9],
        "network and runtime": PAL[5], "GC and JVM": PAL[2]}

def profile():
    P = load("profile")
    qs = sorted({k.split("/")[0] for k in P}, key=lambda q: int(q[1:]))
    cats = ["restore", "state backend", "operator logic", "serialization", "network and runtime", "GC and JVM", "generator"]
    fig, axes = plt.subplots(1, 2, figsize=(3.3, 0.17 * len(qs) + 0.8), sharey=True)
    for ax, arm in zip(axes, ("stock", "SLIM")):
        for y, q in enumerate(qs):
            v = P.get(f"{q}/{arm}")
            if not v:
                continue
            left = 0
            for c in cats:
                wd = v["fractions"].get(c, 0); ax.barh(y, wd, left=left, color=CCOL[c], height=0.75, lw=0); left += wd
        ax.set_xlim(0, 1); ax.set_xticks([0, 0.5, 1], ["0", "50%", "100%"])
        ax.set_title("SLIM" if arm == "SLIM" else "stock Flink", fontsize=7, pad=9)
    axes[0].set_yticks(range(len(qs)), qs); axes[0].invert_yaxis()
    fig.legend(handles=[Patch(color=CCOL[c], label=c) for c in cats], fontsize=5.8, frameon=False, loc="lower center", ncol=4,
               handlelength=0.9, handletextpad=0.3, columnspacing=0.7)
    finish(fig, axes); fig.tight_layout(pad=0.2, rect=(0, 0.11, 1, 1)); fig.subplots_adjust(wspace=0.15)
    return fig, "fig-profile"

def growth():
    G = load("growth")
    fig, ax = plt.subplots(figsize=(3.3, 2.1))
    col = {"q4": PAL[0], "q9": PAL[4], "q18": PAL[2], "q20": PAL[3]}
    for q in ("q4", "q9", "q18", "q20"):
        S = G["stock_mb"].get(q)
        if S:
            ax.plot(*zip(*S), color=col[q], lw=0.9, ls="--", marker="D", ms=2.2)
            ax.annotate(f"{q} stock", S[-1], xytext=(0, 4), textcoords="offset points", ha="center", fontsize=5.8, color=col[q])
        J = sorted(G["slim_mb"].get(q, []))
        if J:
            ax.plot([p[0] for p in J], [p[1] for p in J], color=col[q], lw=1.1, marker="o", ms=3)
            ax.annotate(f"{q} SLIM", (J[-1][0], J[-1][1]), xytext=(4, -2), textcoords="offset points",
                        fontsize=5.8, color=col[q], va="center")
    ax.set_xscale("log"); ax.set_yscale("log"); ax.set_xlim(40, 600)
    ax.set_xticks([50, 100, 150, 200, 300], ["50", "100", "150", "200", "300"]); ax.xaxis.set_minor_formatter(mpl.ticker.NullFormatter())
    ax.set_xlabel("events before the checkpoint (millions)", fontsize=7); ax.set_ylabel("checkpointed state (MB)", fontsize=7)
    ax.legend(handles=[Line2D([], [], color="0.3", lw=1.1, marker="o", ms=3, label="SLIM"),
                       Line2D([], [], color="0.3", lw=0.9, ls="--", marker="D", ms=2.2, label="stock Flink")],
              fontsize=6.0, frameon=False, loc="upper left", handletextpad=0.3, borderaxespad=0.3)
    finish(fig, [ax])
    return fig, "fig-growth"

def bounds():
    B = load("bounds")
    qs = sorted(B, key=lambda q: -B[q]["stock_mb"])
    fig, ax = plt.subplots(figsize=(3.3, 2.85))
    for y, q in enumerate(qs):
        b = B[q]; st = b["stock_mb"]
        jobs = [max(s, 1e-3) for s in b["slim_mb"] if s is not None]
        ax.plot([min(jobs + [b["bound_mb"]]), st], [y, y], color="0.85", lw=0.8, zorder=1)
        ax.scatter([b["bound_mb"]], [y], marker="|", s=60, color="0.1", lw=1.2, zorder=3)
        ax.scatter(jobs, [y] * len(jobs), marker="o", s=12, facecolor=[PAL[0], "white"][:len(jobs)], edgecolor=PAL[0], lw=0.8, zorder=4)
        ax.scatter([st], [y], marker="D", s=11, color=PAL[3], zorder=4)
        r = min(jobs) / b["bound_mb"]
        ax.text(1.02, y, f"{r:.1f}×" if r < 10 else f"{r:.0f}×", transform=ax.get_yaxis_transform(), va="center", ha="left",
                fontsize=5.8, color="0.1" if r <= 10 else PAL[3], clip_on=False)
    ax.text(1.02, -1.0, "SLIM /\nbound", transform=ax.get_yaxis_transform(), va="bottom", ha="left", fontsize=5.6, color="0.3",
            clip_on=False, linespacing=0.95)
    ax.set_yticks(range(len(qs)), [q + (" ≈" if B[q]["approx"] else "") for q in qs], fontsize=6.3)
    ax.invert_yaxis(); ax.set_xscale("log")
    ax.set_xlabel("state at 150 M events (MB, log scale)", fontsize=7)
    ax.legend(handles=[Line2D([], [], marker="|", ls="", color="0.1", ms=6, mew=1.2, label="estimated bound"),
                       Line2D([], [], marker="o", ls="", color=PAL[0], ms=3.5, label="SLIM, attempt 1"),
                       Line2D([], [], marker="o", ls="", mfc="white", mec=PAL[0], ms=3.5, label="SLIM, attempt 2"),
                       Line2D([], [], marker="D", ls="", color=PAL[3], ms=3.2, label="stock Flink")],
              fontsize=6.0, frameon=False, loc="upper center", bbox_to_anchor=(0.5, -0.17), ncol=4, handletextpad=0.1, columnspacing=0.8)
    finish(fig, [ax]); fig.subplots_adjust(right=0.86, bottom=0.2)
    return fig, "fig-bounds"

def safety():
    S = load("safety")
    safe = sns.light_palette(PAL[2], 5)
    VCOL = {"exact": safe[1], "set aside": safe[3], "WRONG": PAL[3]}
    n = max(len(r[k]) for r in S for k in ("slim", "one_prompt"))
    wrong = lambda k: sum(1 for r in S for _, v in r[k] if v == "WRONG")
    total = lambda k: sum(len(r[k]) for r in S)
    jobs_wrong = sum(1 for r in S if any(v == "WRONG" for _, v in r["one_prompt"]))
    fig, axes = plt.subplots(1, 2, figsize=(3.3, 0.16 * len(S) + 0.62), sharey=True)
    for ax, k, title in ((axes[0], "slim", f"SLIM (attempt 1)\n{wrong('slim')} wrong of {total('slim')} streams"),
                         (axes[1], "one_prompt", f"one-prompt agent\n{wrong('one_prompt')} wrong of {total('one_prompt')} ({jobs_wrong} jobs)")):
        for y, r in enumerate(S):
            for x, (name, v) in enumerate(r[k]):
                ax.add_patch(plt.Rectangle((x + 0.08, y + 0.08), 0.84, 0.84, color=VCOL[v], lw=0))
        ax.set_xlim(0, n); ax.set_ylim(len(S), 0); ax.set_xticks([])
        ax.set_title(title, fontsize=6.6, pad=3, color=PAL[3] if wrong(k) else "0.1", linespacing=1.1)
        sns.despine(ax=ax, left=True, bottom=True); ax.tick_params(length=0, labelsize=6.3)
    axes[0].set_yticks([y + 0.5 for y in range(len(S))], [r["q"] for r in S])
    fig.legend(handles=[Patch(color=VCOL["exact"], label="exact"), Patch(color=VCOL["set aside"], label="set aside by its guard"),
                        Patch(color=VCOL["WRONG"], label="wrong answer")],
               fontsize=6.0, frameon=False, loc="lower center", ncol=4, handlelength=0.9, handletextpad=0.3, columnspacing=0.8)
    fig.tight_layout(pad=0.2, rect=(0, 0.08, 1, 1)); fig.subplots_adjust(wspace=0.16)
    return fig, "fig-safety"

def lifetimes():
    H = load("lifetimes")
    sets = [("Nexmark", "a bid, after its auction opened"), ("perturbed Nexmark", "a bid, after its auction opened"),
            ("NYC taxi trips (January 2015)", "a dropoff, after its pickup")]
    sets = [s for s in sets if s[0] in H]
    fig, ax = plt.subplots(figsize=(3.3, 0.78 * len(sets) + 0.55))
    T = lambda t: f"{t * 1000:.0f} ms" if t < 1 else (f"{t:.0f} s" if t < 120 else (f"{t / 60:.0f} min" if t < 7200 else f"{t / 3600:.0f} h"))
    for i, (n, what) in enumerate(sets):
        d = H[n]; bins = np.array(d["bins_log10_s"]); x = (bins[1:] + bins[:-1]) / 2
        h = np.convolve(np.array(d["density"]), np.ones(3) / 3, mode="same"); base = (len(sets) - 1 - i) * 1.0; h = h / h.max() * 0.5
        col = [PAL[0], PAL[1], PAL[2]][i]
        ax.fill_between(x, base, base + h, color=col, alpha=0.75, lw=0, zorder=10 - i)
        ax.plot(x, base + h, color="white", lw=0.8, zorder=10 - i); ax.axhline(base, color=col, lw=0.6, zorder=11)
        mx = d["max_s"]
        if math.log10(mx) < 6:
            ax.plot([math.log10(mx)], [base + 0.035], marker="^", ms=3.2, color=col, zorder=12, clip_on=False)
            ax.text(math.log10(mx) + 0.08, base + 0.07, "longest", fontsize=5.2, color=col, va="bottom", zorder=13)
        ax.text(-3, base + 0.86, n, fontsize=6.4, fontweight="bold", color=col, va="center", zorder=13, bbox=dict(fc="white", ec="none", pad=0.4))
        ax.text(-3, base + 0.73, what, fontsize=5.6, color="0.3", va="center", zorder=13, bbox=dict(fc="white", ec="none", pad=0.4))
        note = f"median {T(d['median_s'])}, p99 {T(d['p99_s'])}" + (f", longest {T(mx)}" if math.log10(mx) < 6 else "")
        ax.text(-3, base + 0.61, note, fontsize=5.2, color="0.3", va="center", zorder=13, bbox=dict(fc="white", ec="none", pad=0.4))
    wd = math.log10(4)
    ax.axvline(wd, color="0.2", lw=0.6, ls=":", zorder=12)
    ax.text(wd + 0.06, len(sets) - 0.05, "watermark delay (4 s)", fontsize=5.6, color="0.2", va="top", zorder=13)
    ticks = [(1e-3, "1 ms"), (1, "1 s"), (60, "1 min"), (3600, "1 h"), (86400, "1 day")]
    ax.set_xticks([math.log10(t) for t, _ in ticks], [l for _, l in ticks], fontsize=5.8)
    ax.set_xticks(range(-3, 7), minor=True)
    ax.set_xlim(-3, 6); ax.set_ylim(-0.05, len(sets)); ax.set_yticks([]); ax.set_ylabel("share of keys\n(each ridge scaled to its peak)", fontsize=6.3)
    ax.set_xlabel("time after the key's first event (log scale)", fontsize=7)
    sns.despine(ax=ax, left=True); ax.tick_params(length=2.5); ax.tick_params(which="minor", length=1.5)
    fig.tight_layout(pad=0.2)
    return fig, "fig-lifetimes"

def runstrip():
    import pandas as pd
    D = pd.DataFrame(load("runstrip"))
    D["kind"] = D.arm.map({"agent-w": "discarded warm-up run", "stock": "stock Flink (calibration)"}).fillna("SLIM")
    med = D[D.kind == "SLIM"].groupby("q").cpu.median()
    qs = sorted(set(D.q), key=lambda q: med.get(q, 1e9))
    fig, ax = plt.subplots(figsize=(3.3, 2.0))
    order = ["SLIM", "discarded warm-up run", "stock Flink (calibration)"]
    for kind, colr, size, mk in zip(order, [PAL[0], PAL[3], "0.35"], [2.4, 2.4, 3.0], ["o", "o", "D"]):
        sns.stripplot(D[D.kind == kind], x="q", y="rel", order=qs, color=colr, size=size, marker=mk, jitter=0.15, ax=ax,
                      label=kind, linewidth=0)
    ax.axhline(1, color="0.4", lw=0.5)
    ax.set_ylabel("run's CPU / median of\nits job's runs", fontsize=7, linespacing=1.0); ax.set_xlabel("")
    ax.set_xticks(range(len(qs)), [f"{q}  {med[q]:.0f} s" if q in med else q for q in qs])
    plt.setp(ax.get_xticklabels(), rotation=90, fontsize=5.4)
    h = [Line2D([], [], marker=m, ls="", color=c, ms=s * 1.1, label=k) for k, c, s, m in
         zip(order, [PAL[0], PAL[3], "0.35"], [2.4, 2.4, 3.0], ["o", "o", "D"])]
    ax.legend(handles=h, fontsize=5.8, frameon=False, loc="upper right", handletextpad=0.1)
    finish(fig, [ax])
    return fig, "fig-runstrip"

def gainmap():
    import pandas as pd
    d = load("gainmap")
    G = pd.DataFrame(d["gain"]).T; K = pd.DataFrame(d["keep_of_stock_log10"]).T.astype(float)
    cols = list(G.columns); geo = "stateful\ngeomean"
    stateful = [q for q in G.index if q in ST]; stateless = [q for q in G.index if q != geo and q not in ST]
    rows = stateful + [geo] + stateless
    G, K = G.loc[rows], K.loc[rows]
    K.loc[stateless + [geo]] = np.nan
    lab = G.map(lambda v: "–" if v != v else (f"{v:.0f}" if v >= 10 else f"{v:.1f}"))
    cmap = sns.color_palette("rocket", as_cmap=True)
    fig, ax = plt.subplots(figsize=(3.3, 4.75))
    sns.heatmap(K, ax=ax, cmap=cmap, vmin=-5, vmax=0, annot=lab.where(K == K, ""), fmt="", annot_kws={"fontsize": 5.6},
                linewidths=0.6, linecolor="white", cbar_kws={"ticks": [0, -1, -3, -5], "shrink": 0.5, "aspect": 25})
    for y, q in enumerate(rows):
        for x, c in enumerate(cols):
            if K.loc[q, c] == K.loc[q, c]:
                continue
            blank = G.loc[q, c] != G.loc[q, c]
            ax.add_patch(plt.Rectangle((x, y), 1, 1, color="0.9" if q == geo else "0.95", lw=0.6, ec="white", zorder=2))
            ax.text(x + 0.5, y + 0.5, lab.loc[q, c], ha="center", va="center", fontsize=5.6,
                    color="0.55" if blank else "0.1", fontweight="bold" if q == geo else "normal", zorder=3)
    cb = ax.collections[0].colorbar; cb.set_ticklabels(["all", "1/10", "1/1000", "1/100k"]); cb.ax.tick_params(labelsize=5.8)
    cb.set_label("colour: state kept, of stock Flink's", fontsize=6.5)
    ax.set_xlabel(""); ax.set_ylabel(""); ax.xaxis.tick_top(); ax.tick_params(length=0, labelsize=6.0)
    ax.set_yticklabels([q if q != geo else "geomean,\n15 stateful" for q in rows], rotation=0)
    plt.setp(ax.get_xticklabels(), fontsize=5.8)
    ns = len(stateful) + 1
    ax.axhline(len(stateful), color="0.2", lw=0.8); ax.axhline(ns, color="0.2", lw=0.8)
    ax.text(len(cols) + 0.15, ns + len(stateless) / 2, "stateless:\nno state,\ngrey", fontsize=5.6, color="0.35", va="center", ha="left",
            clip_on=False)
    fig.text(0.02, 0.995, "number: gain over stock Flink", fontsize=6.3, color="0.2", va="top")
    fig.tight_layout(pad=0.2, rect=(0, 0, 1, 0.975))
    return fig, "fig-gainmap"

def ladder():
    L = load("ladder")
    qs = sorted(L, key=lambda q: -math.prod(s["factor"] for s in L[q]))
    gcol = {"operators": PAL[7], "summary": PAL[1], "heap": PAL[0]}
    fig, ax = plt.subplots(figsize=(3.3, 2.2))
    for x, q in enumerate(qs):
        g = 1.0; w = 0.84 / len(L[q]); top = 1.0
        for j, st in enumerate(L[q]):
            h = g * st["factor"]; x0 = x - 0.42 + j * w
            ax.add_patch(plt.Rectangle((x0, min(g, h)), w * 0.92, abs(h - g) or 1e-9, facecolor=gcol[st["group"]] if h >= g else "white",
                                       edgecolor=gcol[st["group"]] if h >= g else "0.3", hatch=None if h >= g else "//////", lw=0.4))
            if j:
                ax.plot([x0 - w * 0.08, x0], [g, g], color="0.4", lw=0.3)
            g = h; top = max(top, g)
        ax.text(x, top * 1.25, f"{g:.0f}", ha="center", fontsize=5.4, color="0.25")
    ax.axhline(1, color="0.5", lw=0.5)
    ax.set_yscale("log"); ax.set_xlim(-0.6, len(qs) - 0.4); ax.set_ylim(0.15, 4000)
    ax.set_xticks(range(len(qs)), qs, fontsize=6.0)
    ax.set_ylabel("gain over stock Flink\n(cumulative, steps left to right)", fontsize=6.6, linespacing=1.0)
    ax.set_title("ablation ladders of SLIM's jobs (attempt 1)", fontsize=6.8, pad=3, loc="left")
    ax.legend(handles=[Patch(color=gcol["operators"], label="operators (plain DataStream, object reuse)"),
                       Patch(color=gcol["summary"], label="SLIM's summary, pre-aggregation (managed state)"),
                       Patch(color=gcol["heap"], label="operator-owned state"),
                       Patch(facecolor="white", edgecolor="0.3", hatch="//////", lw=0.4, label="step that slows the job")],
              fontsize=5.8, frameon=False, loc="upper right", handlelength=0.9, handletextpad=0.3)
    finish(fig, [ax])
    return fig, "fig-ladder"

def lateness():
    D = load("lateness")
    Ls = [0, 60, 600, 3600, 86400]; lab = ["0", "1 min", "10 min", "1 h", "1 day"]
    q = {"t4": ("per day", PAL[7]), "t5": ("per hour", PAL[1]), "t6": ("per minute", PAL[0])}
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(3.3, 1.75))
    att = lambda k: [(a, D[k].get("attempts", {}).get(a, D[k] if a == "1" else None)) for a in ("1", "2")]
    sty = {"1": dict(marker="o", ls="-"), "2": dict(marker="o", ls=(0, (2, 1.2)), mfc="white")}
    for k in ("t5", "t6"):
        name, c = q[k]
        for a, E in att(k):
            if not E: continue
            xs = [i for i, L in enumerate(Ls) if str(L) in E["L"]]
            a1.plot(xs, [E["L"][str(Ls[i])]["state_mb"] for i in xs], color=c, ms=2.5, lw=0.9, **sty[a])
        a1.axhline(D[k]["stock_state_mb"], color=c, ls="--", lw=0.7)
        a1.text(4.15, D[k]["stock_state_mb"], f"stock,\n{name}", fontsize=5.0, color=c, va="center", ha="left", linespacing=0.9)
    a1.set_yscale("log"); a1.set_ylabel("state kept (MB)", fontsize=6.4)
    for k in ("t4", "t5", "t6"):
        name, c = q[k]
        for a, E in att(k):
            if not E: continue
            xs = [i for i, L in enumerate(Ls) if str(L) in E["L"]]
            a2.plot(xs, [100 * E["L"][str(Ls[i])]["set_aside_check"] / 20e6 for i in xs], color=c, ms=2.5, lw=0.9,
                    label=name if a == "1" else None, **sty[a])
    a2.set_yscale("log"); a2.set_ylabel("pickups set aside (%)", fontsize=6.4)
    h, l = a2.get_legend_handles_labels()
    h += [Line2D([], [], color="0.4", lw=0.9, marker="o", ms=2.5), Line2D([], [], color="0.4", lw=0.9, marker="o", ms=2.5, ls=(0, (2, 1.2)), mfc="white")]
    l += ["attempt 1", "attempt 2"]
    a2.legend(h, l, fontsize=5.0, frameon=False, loc="lower left", handlelength=1.6)
    for a in (a1, a2):
        a.set_xticks(range(len(Ls)), lab, fontsize=5.6, rotation=30); a.set_xlabel("allowed lateness $L$", fontsize=6.2)
        a.tick_params(labelsize=5.6)
    a1.set_xlim(-0.3, 5.3)
    finish(fig, [a1, a2]); fig.subplots_adjust(wspace=0.55)
    return fig, "fig-lateness"

def beyond():
    P = json.load(open(DATA / "perturbed.json")); T = json.load(open(DATA / "trace.json"))
    rows = [("perturbed Nexmark", q, q, [P[q].get("agent-pert1", {}).get("gain"), P[q].get("agent-pert2", {}).get("gain")],
             P[q]["agent-std"]["gain"]) for q in ("q7", "q5", "q4", "q20", "q19")]
    names = {"t1": "t1 join + aggregate", "t3": "t3 join + distinct", "t2": "t2 window top-10"}
    rows += [("NYC taxi trips", t, names[t], [T.get(f"{t}:1", {}).get("gain"), T.get(f"{t}:2", {}).get("gain")], None)
             for t in ("t1", "t3", "t2")]
    fig, ax = plt.subplots(figsize=(3.3, 2.2))
    ys, y, prev, labels = [], 0, None, []
    for grp, key, name, att, std in rows:
        if grp != prev:
            if prev is not None:
                y += 0.6
            ax.text(0.9, y - 0.75, grp, fontsize=6.4, fontweight="bold", color="0.2", va="center", ha="left")
            y += 0.45; prev = grp
        ys.append(y); labels.append(name)
        g = [v for v in att if v]
        ax.plot([min(g + ([std] if std else [])), max(g + ([std] if std else []))], [y, y], color="0.85", lw=0.8, zorder=1)
        if std:
            ax.scatter([std], [y], marker="D", s=11, color="0.45", zorder=3)
        ax.scatter([v for v in att[:1] if v], [y] * len([v for v in att[:1] if v]), marker="o", s=13, color=PAL[0], zorder=4)
        ax.scatter([v for v in att[1:] if v], [y] * len([v for v in att[1:] if v]), marker="o", s=13, facecolor="white", edgecolor=PAL[0], lw=0.8, zorder=4)
        top = max(g + ([std] if std else []))
        ax.text(top * 1.25, y, f"{g[0]:.0f}×" if g[0] >= 10 else f"{g[0]:.1f}×", va="center", fontsize=5.8, color="0.15")
        y += 1
    ax.axvline(1, color="0.5", lw=0.5, ls=":")
    ax.set_xscale("log"); ax.set_xlim(0.9, 900)
    ax.set_xticks([1, 10, 100], ["1×", "10×", "100×"])
    ax.set_yticks(ys, labels, fontsize=6.3); ax.set_ylim(y - 0.4, -1.0)
    ax.set_xlabel("gain over stock Flink (median Cores×Time, log scale)", fontsize=7)
    ax.tick_params(axis="y", length=0)
    ax.legend(handles=[Line2D([], [], marker="o", ls="", color=PAL[0], ms=3.6, label="attempt 1"),
                       Line2D([], [], marker="o", ls="", mfc="white", mec=PAL[0], ms=3.6, label="attempt 2"),
                       Line2D([], [], marker="D", ls="", color="0.45", ms=3.2, label="job built on standard Nexmark")],
              fontsize=5.8, frameon=False, loc="upper center", bbox_to_anchor=(0.42, -0.2), ncol=3, handletextpad=0.1, columnspacing=0.8)
    finish(fig, [ax]); sns.despine(ax=ax, left=True); fig.subplots_adjust(bottom=0.24)
    return fig, "fig-beyond"

ALL = [teaser, profile, growth, bounds, safety, lifetimes, beyond, runstrip, gainmap, ladder, lateness]

if __name__ == "__main__":
    names = sys.argv[1:] or [f.__name__ for f in ALL]
    for f in ALL:
        if f.__name__ in names:
            fig, out = f()
            fig.savefig(OUT / f"{out}.pdf", dpi=300)
            plt.close(fig)
            print("wrote", OUT / f"{out}.pdf")
