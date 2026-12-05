#!/usr/bin/env python3
"""Generate Fig2.pdf … Fig5.pdf — editorial vector plots from CSV aggregates."""
from __future__ import annotations

import csv
from pathlib import Path

import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np
from matplotlib.lines import Line2D
ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
OUT_DIR = ROOT.parent / "results" / "publication" / "figures"
OUT_DIR.mkdir(parents=True, exist_ok=True)

# Editorial style (Springer-like)
INK = "#1A1A1A"
GRID = "#D0D0D0"
GREY = "#8A8A8A"
STEEL = "#6B8CAE"
NAVY = "#1B3A5F"
H1_COLOR = "#8B1E1E"

plt.rcParams.update(
    {
        "pdf.fonttype": 42,
        "ps.fonttype": 42,
        "font.family": "Times New Roman",
        "font.size": 9,
        "axes.labelsize": 10,
        "axes.titlesize": 10.5,
        "xtick.labelsize": 9,
        "ytick.labelsize": 9,
        "axes.linewidth": 0.8,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.edgecolor": INK,
        "xtick.color": INK,
        "ytick.color": INK,
        "text.color": INK,
        "axes.labelcolor": INK,
        "figure.facecolor": "white",
        "axes.facecolor": "white",
        "legend.frameon": False,
        "legend.fontsize": 8.5,
    }
)

H1 = 85.0


def _read(name: str) -> list[dict]:
    with (DATA / name).open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def _save(fig: plt.Figure, name: str) -> Path:
    out = OUT_DIR / name
    fig.savefig(out, format="pdf", bbox_inches="tight", pad_inches=0.05, facecolor="white")
    plt.close(fig)
    print(f"Wrote {out}")
    return out


def _style_ax(ax, ylabel: str | None = None, ylim=None):
    if ylabel:
        ax.set_ylabel(ylabel)
    if ylim:
        ax.set_ylim(*ylim)
    ax.yaxis.grid(True, linestyle="-", linewidth=0.45, color=GRID, zorder=0)
    ax.set_axisbelow(True)
    ax.tick_params(length=3.5, width=0.7)


def _h1(ax, x_right: float | None = None):
    ax.axhline(H1, color=H1_COLOR, linestyle="--", linewidth=1.0, zorder=1)
    xr = x_right if x_right is not None else ax.get_xlim()[1]
    ax.text(xr, H1 + 1.8, "H1 = 85%", color=H1_COLOR, fontsize=8.5, ha="right", va="bottom")


def generate_figure_2() -> Path:
    rows = _read("figure_2_ea_conditions.csv")
    short = ["A\nzero-shot", "B\ndomain", "D\ndomain"]
    models = ["Ollama", "Ollama", "GPT-4o"]
    ea = np.array([float(r["ea_pct"]) for r in rows])
    lo = np.array([float(r["ci_low"]) for r in rows])
    hi = np.array([float(r["ci_high"]) for r in rows])
    yerr = np.vstack([ea - lo, hi - ea])
    colors = [GREY, STEEL, NAVY]

    fig, ax = plt.subplots(figsize=(4.6, 3.5))
    x = np.arange(len(rows))
    for i in range(len(rows)):
        ax.errorbar(
            x[i],
            ea[i],
            yerr=[[yerr[0, i]], [yerr[1, i]]],
            fmt="o",
            color=colors[i],
            ecolor=INK,
            elinewidth=1.0,
            capsize=3.5,
            markersize=8,
            markeredgecolor=INK,
            markeredgewidth=0.6,
            zorder=3,
        )
        # labels right/below the point (clear of H1 = 85% line)
        ax.annotate(
            f"{ea[i]:.1f}%",
            (x[i], ea[i]),
            textcoords="offset points",
            xytext=(11, -10),
            fontsize=8,
            ha="left",
            va="top",
            color=INK,
        )

    _style_ax(ax, "Execution accuracy (%)", (0, 100))
    ax.set_xlim(-0.55, len(rows) - 0.35)
    ax.set_xticks(x)
    ax.set_xticklabels([f"{s}\n({m})" for s, m in zip(short, models)])
    _h1(ax, len(rows) - 0.4)
    ax.set_title("N = 50, SP/2022 (Wilson 95% CI)", pad=8)
    return _save(fig, "Fig2.pdf")


def generate_figure_3() -> Path:
    """Grouped horizontal bars — readable, no hatch noise."""
    rows = _read("figure_3_failure_taxonomy.csv")
    categories = [
        "Wrong output shape",
        "Missing columns",
        "Wrong row count",
        "Extra columns",
        "Numeric near-miss",
        "Other structural",
    ]

    def vals(cond: str) -> list[int]:
        m = {r["failure_type"]: int(r["count"]) for r in rows if r["condition"] == cond}
        return [m[c] for c in categories]

    b_vals = vals("B")
    d_vals = vals("D")
    y = np.arange(len(categories))
    h = 0.36

    fig, ax = plt.subplots(figsize=(5.8, 3.6))
    bars_b = ax.barh(y + h / 2, b_vals, height=h, color=STEEL, edgecolor="none", linewidth=0, label="B — Ollama", zorder=3)
    bars_d = ax.barh(y - h / 2, d_vals, height=h, color=NAVY, edgecolor="none", linewidth=0, label="D — GPT-4o", zorder=3)

    for bars in (bars_b, bars_d):
        for rect in bars:
            w = rect.get_width()
            if w > 0:
                ax.text(w + 0.12, rect.get_y() + rect.get_height() / 2, f"{int(w)}", va="center", ha="left", fontsize=8)

    ax.set_yticks(y)
    ax.set_yticklabels(categories)
    ax.set_xlabel("Number of failures")
    ax.set_xlim(0, max(max(b_vals), max(d_vals)) + 1.4)
    ax.invert_yaxis()
    ax.xaxis.grid(True, linestyle="-", linewidth=0.45, color=GRID, zorder=0)
    ax.set_axisbelow(True)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.set_title("Format-following failures (N = 50)", pad=8)
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.14), ncol=2, handlelength=1.2)
    fig.subplots_adjust(bottom=0.18)
    return _save(fig, "Fig3.pdf")


def generate_figure_4() -> Path:
    rows = _read("figure_4_sovereignty.csv")
    panels = {
        "N50": [r for r in rows if r["panel"] == "N50"],
        "N118": [r for r in rows if r["panel"] == "N118"],
    }
    titles = {
        "N50": "Primary (N = 50)",
        "N118": "Expanded (N = 118)",
    }

    fig, axes = plt.subplots(1, 2, figsize=(6.4, 3.45), sharey=True)
    for ax, key in zip(axes, ["N50", "N118"]):
        panel = panels[key]
        xs = np.array([0.0, 1.0])
        eas = np.array([float(r["ea_pct"]) for r in panel])
        los = np.array([float(r["ci_low"]) for r in panel])
        his = np.array([float(r["ci_high"]) for r in panel])
        colors = [STEEL, NAVY]

        for i in range(2):
            ax.errorbar(
                xs[i],
                eas[i],
                yerr=[[eas[i] - los[i]], [his[i] - eas[i]]],
                fmt="o",
                color=colors[i],
                ecolor=INK,
                elinewidth=1.0,
                capsize=3.5,
                markersize=8,
                markeredgecolor=INK,
                markeredgewidth=0.6,
                zorder=3,
            )
            # labels right/below the point (clear of H1 = 85% line)
            ax.annotate(
                f"{eas[i]:.1f}%",
                (xs[i], eas[i]),
                textcoords="offset points",
                xytext=(11, -10),
                fontsize=8,
                ha="left",
                va="top",
                color=INK,
            )

        delta = next((r["delta_pp"] for r in panel if r.get("delta_pp")), None)
        if delta:
            # Compact delta callout between points (no overlapping arrow)
            ax.text(
                0.5,
                min(eas) - 5.5,
                f"Δ = +{delta} pp",
                ha="center",
                va="top",
                fontsize=8.5,
                color=INK,
            )

        _style_ax(ax, ylim=(48, 98))
        ax.set_xlim(-0.45, 1.45)
        ax.set_xticks(xs)
        ax.set_xticklabels(["B\nOllama", "D\nGPT-4o"])
        ax.set_title(titles[key], pad=6)
        ax.axhline(H1, color=H1_COLOR, linestyle="--", linewidth=1.0, zorder=1)

    axes[0].set_ylabel("Execution accuracy (%)")
    axes[1].text(1.42, H1 + 1.2, "H1 = 85%", color=H1_COLOR, fontsize=8, ha="right")
    fig.suptitle("Data-sovereignty cost (Wilson 95% CI, SP/2022)", y=1.01, fontsize=10.5)
    fig.tight_layout()
    return _save(fig, "Fig4.pdf")


def generate_figure_5() -> Path:
    """Dumbbell focused on domain conditions; zero-shot as grey reference."""
    rows = _read("figure_5_refinement.csv")
    # Order for narrative: A, B, C, D
    order = ["A", "B", "C", "D"]
    short = {
        "A": "A\nzero-shot",
        "B": "B\ndomain",
        "C": "C\nzero-shot",
        "D": "D\ndomain",
    }
    by = {c: [r for r in rows if r["condition"] == c] for c in order}

    fig, ax = plt.subplots(figsize=(5.2, 3.55))
    x = np.arange(len(order))

    for i, cond in enumerate(order):
        items = by[cond]
        before = next((float(r["ea_pct"]) for r in items if r["phase"] == "before"), None)
        after = next((float(r["ea_pct"]) for r in items if r["phase"] == "after"), None)
        domain = cond in ("B", "D")
        col = STEEL if cond in ("A", "B") else NAVY

        if before is not None and after is not None:
            ax.plot([i, i], [before, after], color=col, lw=1.8, solid_capstyle="round", zorder=2)
            ax.scatter([i], [before], s=55, facecolors="white", edgecolors=col, linewidths=1.5, zorder=3)
            ax.scatter([i], [after], s=55, facecolors=col, edgecolors=INK, linewidths=0.6, zorder=3)
            # labels right/below points (clear of H1 = 85% line)
            ax.annotate(
                f"{after:.1f}%",
                (i, after),
                textcoords="offset points",
                xytext=(11, -10),
                fontsize=8,
                ha="left",
                va="top",
                color=INK,
            )
            ax.annotate(
                f"{before:.1f}%",
                (i, before),
                textcoords="offset points",
                xytext=(11, -10),
                fontsize=7.5,
                ha="left",
                va="top",
                color="#555555",
            )
        else:
            ax.scatter([i], [after], s=45, facecolors=GREY, edgecolors=INK, linewidths=0.5, zorder=3, alpha=0.9)
            ax.annotate(
                f"{after:.1f}%",
                (i, after),
                textcoords="offset points",
                xytext=(11, -10),
                fontsize=8,
                ha="left",
                va="top",
                color="#555555",
            )

    _style_ax(ax, "Execution accuracy (%)", (0, 100))
    ax.set_xlim(-0.45, len(order) - 0.05)
    ax.set_xticks(x)
    ax.set_xticklabels([short[c] for c in order])
    ax.set_title("EA before vs after output-contract prompt revision\n(N = 118, SP/2022)", pad=8)
    ax.axhline(H1, color=H1_COLOR, linestyle="--", linewidth=1.0, zorder=1)
    ax.text(len(order) - 0.15, H1 + 2.2, "H1 = 85%", color=H1_COLOR, fontsize=8.5, ha="right", va="bottom")

    handles = [
        Line2D([0], [0], marker="o", color="none", markerfacecolor="white", markeredgecolor=INK, markersize=7, label="Before revision"),
        Line2D([0], [0], marker="o", color="none", markerfacecolor=NAVY, markeredgecolor=INK, markersize=7, label="After revision"),
        Line2D([0], [0], marker="o", color="none", markerfacecolor=GREY, markeredgecolor=INK, markersize=6, label="Zero-shot reference"),
    ]
    ax.legend(handles=handles, loc="center left", bbox_to_anchor=(0.02, 0.52))
    return _save(fig, "Fig5.pdf")


def main() -> None:
    generate_figure_2()
    generate_figure_3()
    generate_figure_4()
    generate_figure_5()


if __name__ == "__main__":
    main()
