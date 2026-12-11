#!/usr/bin/env python3
"""Genera las figuras del informe final a partir de los resultados agregados.

Uso: python3 docs/figures.py
Requiere: pandas, matplotlib y numpy (Python del host).
"""
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.patheffects as pe
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.colors import LinearSegmentedColormap
from matplotlib.lines import Line2D
from matplotlib.ticker import FuncFormatter

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "results"
OUT = ROOT / "docs" / "figures"
OUT.mkdir(parents=True, exist_ok=True)

INK = "#141414"
MUTED = "#625759"
LINE = "#E5DCDD"
RED = "#D1000F"
ROSE = "#B5AAAC"
PALE = "#FBE9EA"

plt.rcParams.update(
    {
        "font.family": ["Lato", "DejaVu Sans"],
        "font.size": 8,
        "axes.edgecolor": LINE,
        "axes.linewidth": 0.7,
        "axes.labelcolor": INK,
        "axes.titlecolor": INK,
        "xtick.color": MUTED,
        "ytick.color": MUTED,
        "text.color": INK,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "legend.frameon": False,
        "figure.dpi": 300,
        "savefig.dpi": 300,
        "savefig.bbox": "tight",
        "savefig.pad_inches": 0.02,
    }
)


def miles(x, pos):
    """Etiqueta con coma decimal y separador de miles opcional."""
    if abs(x) >= 1000:
        return f"{x:,.0f}".replace(",", " ")
    return f"{x:.1f}".replace(".", ",")


# ---------------------------------------------------------------------------
# Figura 1: elección de k y estabilidad mensual
# ---------------------------------------------------------------------------
def fig_k_stability():
    m = pd.read_csv(RESULTS / "clustering_metrics.csv").sort_values("k")
    s = pd.read_csv(RESULTS / "clustering_stability.csv")

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(6.85, 2.15), gridspec_kw={"width_ratios": [1, 1.05], "wspace": 0.42}
    )

    ax1.axvspan(5.6, 6.4, color=PALE, zorder=0, lw=0)
    ax1.plot(m.k, m.sse, color=ROSE, lw=1.6, marker="o", ms=3.5, zorder=3, label="SSE")
    ax1.fill_between(m.k, m.sse, color=ROSE, alpha=0.12, zorder=1)
    ax1.set_xlabel("k")
    ax1.set_ylabel("SSE", color=MUTED)
    ax1.set_xticks(range(3, 11))
    ax1.set_ylim(6000, 11800)
    ax1.yaxis.set_major_formatter(FuncFormatter(miles))
    ax1.tick_params(axis="y", labelcolor=MUTED)

    ax1b = ax1.twinx()
    ax1b.plot(m.k, m.silhouette, color=RED, lw=1.6, marker="o", ms=3.5, label="Silueta")
    ax1b.set_ylabel("Silueta", color=RED)
    ax1b.set_ylim(0.24, 0.38)
    ax1b.tick_params(axis="y", labelcolor=RED)
    ax1b.spines["right"].set_visible(True)
    ax1b.spines["right"].set_color(LINE)
    ax1b.spines["top"].set_visible(False)

    k6 = m[m.k == 6].iloc[0]
    ax1b.annotate(
        "k = 6 elegido",
        xy=(6, k6.silhouette),
        xytext=(6.35, 0.345),
        fontsize=7,
        color=INK,
        arrowprops=dict(arrowstyle="-", color=MUTED, lw=0.6),
    )
    ax1b.annotate(
        "máx. 0,351",
        xy=(3, m[m.k == 3].silhouette.iloc[0]),
        xytext=(3.15, 0.365),
        fontsize=6.5,
        color=MUTED,
    )
    ax1.set_title("Elección de k", loc="left", fontsize=9, fontweight="bold", pad=6)

    x = np.arange(len(s))
    labels = ["Ene", "Feb", "Mar", "Abr", "May", "Jun"]
    ax2.bar(x, s.ari_final_vs_month, width=0.58, color=ROSE, label="ARI", zorder=2)
    ax2.axhline(s.ari_final_vs_month.mean(), color=MUTED, lw=0.8, ls=(0, (3, 2)), zorder=1)

    ax2.set_xticks(x, labels)
    ax2.set_ylabel("ARI")
    ax2.set_ylim(0, 0.68)

    ax2b = ax2.twinx()
    ax2b.plot(
        x,
        s.silhouette_final_k,
        color=RED,
        lw=1.4,
        marker="o",
        ms=3,
        label="Silueta mensual",
    )
    ax2b.set_ylim(0.22, 0.34)
    ax2b.set_ylabel("Silueta mensual", color=RED)
    ax2b.tick_params(axis="y", labelcolor=RED)
    ax2b.spines["right"].set_visible(True)
    ax2b.spines["right"].set_color(LINE)
    ax2b.spines["top"].set_visible(False)

    handles = [
        Line2D([0], [0], color=ROSE, lw=4, label="ARI (barras)"),
        Line2D([0], [0], color=RED, lw=1.4, marker="o", ms=3, label="Silueta (línea)"),
    ]
    ax2.legend(handles=handles, loc="upper left", fontsize=6.3, handlelength=1.4)
    ax2.set_title("Estabilidad mensual", loc="left", fontsize=9, fontweight="bold", pad=6)

    fig.savefig(OUT / "fig_k_stability.png")
    plt.close(fig)


# ---------------------------------------------------------------------------
# Figura 2: mapa de estaciones por clúster
# ---------------------------------------------------------------------------
def fig_map():
    sc = pd.read_csv(RESULTS / "station_clusters.csv")
    colors = {
        0: "#CDC2C4",
        1: "#A99D9F",
        2: "#7F7274",
        3: RED,
        4: "#2E292A",
        5: "#5C4F52",
    }
    short = {
        0: "C0 baja",
        1: "C1 baja",
        2: "C2 baja",
        3: "C3 déficit",
        4: "C4 alta",
        5: "C5 alta",
    }

    # Encuadre completo con un margen mínimo; el mapa queda en retrato,
    # por eso se coloca junto a la tabla de perfiles en el informe.
    pad_lng = (sc.lng.max() - sc.lng.min()) * 0.03
    pad_lat = (sc.lat.max() - sc.lat.min()) * 0.03
    lng_lo, lng_hi = sc.lng.min() - pad_lng, sc.lng.max() + pad_lng
    lat_lo, lat_hi = sc.lat.min() - pad_lat, sc.lat.max() + pad_lat

    fig, ax = plt.subplots(figsize=(3.6, 4.95))
    dep = sc.departures.to_numpy()
    size = 5 + 34 * (dep - dep.min()) / (dep.max() - dep.min())

    for c in [0, 1, 2, 5, 4, 3]:
        d = sc[sc.cluster == c]
        ax.scatter(
            d.lng,
            d.lat,
            s=size[d.index],
            color=colors[c],
            alpha=0.9 if c == 3 else 0.8,
            linewidths=0,
            zorder=3 if c == 3 else 2,
        )

    ax.set_xlim(lng_lo, lng_hi)
    ax.set_ylim(lat_lo, lat_hi)
    ax.set_aspect(1.0)
    ax.set_xticks([])
    ax.set_yticks([])
    for spine in ax.spines.values():
        spine.set_visible(False)

    labels = {
        "Manhattan": (-74.012, 40.775),
        "Brooklyn": (-73.955, 40.642),
        "Queens": (-73.845, 40.72),
        "Bronx": (-73.875, 40.868),
    }
    for name, (x, y) in labels.items():
        ax.text(
            x,
            y,
            name,
            fontsize=6.8,
            color=INK,
            ha="center",
            va="center",
            alpha=0.9,
            path_effects=[pe.withStroke(linewidth=2.4, foreground="white")],
        )

    handles = [
        Line2D(
            [0],
            [0],
            marker="o",
            color="none",
            markerfacecolor=colors[c],
            markeredgecolor="none",
            markersize=5,
            label=short[c],
        )
        for c in range(6)
    ]
    fig.legend(
        handles=handles,
        loc="lower center",
        ncol=3,
        fontsize=6.7,
        handletextpad=0.25,
        columnspacing=0.8,
        bbox_to_anchor=(0.5, -0.01),
    )
    fig.subplots_adjust(left=0.01, right=0.99, top=0.99, bottom=0.11)
    fig.savefig(OUT / "fig_map.png")
    plt.close(fig)


# ---------------------------------------------------------------------------
# Figura 3: mapa de calor día × hora
# ---------------------------------------------------------------------------
def fig_heatmap():
    days = 182  # 2024-01-01 a 2024-06-30: 26 semanas exactas
    chunks = []
    for chunk in pd.read_csv(
        RESULTS / "demand_station_hour.csv",
        usecols=["day", "hour", "departures"],
        parse_dates=["day"],
        chunksize=750_000,
    ):
        chunk["dow"] = chunk.day.dt.dayofweek
        chunks.append(chunk.groupby(["dow", "hour"], as_index=False).departures.sum())
    cell = pd.concat(chunks).groupby(["dow", "hour"], as_index=False).departures.sum()

    # Cada día de la semana aparece 26 veces en el semestre.
    matrix = (
        cell.pivot(index="dow", columns="hour", values="departures")
        .reindex(index=range(7), columns=range(24))
        .to_numpy()
        / 26
    )

    cmap = LinearSegmentedColormap.from_list("citi", ["#FFF8F7", "#F5C9CD", RED])
    fig, ax = plt.subplots(figsize=(6.85, 2.05))
    im = ax.imshow(matrix, aspect="auto", cmap=cmap, interpolation="nearest")

    ax.set_xticks(range(0, 24, 3), [f"{h:02d}" for h in range(0, 24, 3)])
    ax.set_yticks(range(7), ["Lun", "Mar", "Mié", "Jue", "Vie", "Sáb", "Dom"])
    ax.set_xlabel("hora local (Nueva York)")
    ax.tick_params(length=0)
    for spine in ax.spines.values():
        spine.set_visible(False)
    ax.set_xticks(np.arange(-0.5, 24, 1), minor=True)
    ax.set_yticks(np.arange(-0.5, 7, 1), minor=True)
    ax.grid(which="minor", color="white", linewidth=0.8)
    ax.tick_params(which="minor", length=0)

    peak = np.unravel_index(np.argmax(matrix), matrix.shape)
    ax.scatter(peak[1], peak[0], s=26, facecolors="none", edgecolors="white", linewidths=1.1, zorder=3)
    ax.annotate(
        f"máx. {miles(matrix[peak], 0)} salidas/h (mar 17 h)",
        xy=(peak[1], peak[0]),
        xytext=(8.6, 5.7),
        fontsize=6.3,
        color=INK,
        bbox=dict(boxstyle="round,pad=0.3", fc="white", ec="none", alpha=0.88),
        arrowprops=dict(arrowstyle="-", color=MUTED, lw=0.7),
    )

    cbar = fig.colorbar(im, ax=ax, fraction=0.022, pad=0.012)
    cbar.set_label("salidas medias por hora", fontsize=6.5, color=MUTED)
    cbar.ax.tick_params(labelsize=6, colors=MUTED, length=0)
    cbar.outline.set_visible(False)
    cbar.formatter = FuncFormatter(miles)
    cbar.update_ticks()

    fig.tight_layout(pad=0.3)
    fig.savefig(OUT / "fig_heatmap.png")
    plt.close(fig)


# ---------------------------------------------------------------------------
# Figura 4: rendimiento Spark/DuckDB y ganancias de optimización
# ---------------------------------------------------------------------------
def fig_performance():
    perf = pd.read_csv(RESULTS / "perf" / "initial.csv")
    spark = perf[perf.engine == "spark"].set_index("query")
    duck = perf[perf.engine == "duckdb"].set_index("query")

    order = ["demand", "net_flow", "od_matrix"]
    names = ["Demanda", "Flujo neto", "Matriz OD"]
    spark_s = [spark.loc[q, "seconds"] for q in order]
    duck_s = [duck.loc[q, "seconds"] for q in order]

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(6.85, 2.15), gridspec_kw={"width_ratios": [1.1, 1], "wspace": 0.55}
    )

    y = np.arange(len(names))
    h = 0.36
    ax1.barh(y - h / 2, spark_s, height=h, color="#3B3435", label="Spark")
    ax1.barh(y + h / 2, duck_s, height=h, color=ROSE, label="DuckDB")
    ax1.set_xscale("log")
    ax1.set_xlim(0.8, 90)
    ax1.set_xticks([1, 5, 10, 50], ["1", "5", "10", "50"])
    ax1.set_yticks(y, names)
    ax1.invert_yaxis()
    ax1.set_xlabel("segundos (escala logarítmica)")
    ax1.tick_params(length=0)
    for i, (a, b) in enumerate(zip(spark_s, duck_s)):
        ax1.text(a * 1.08, i - h / 2, f"{a:.1f} s".replace(".", ","), va="center", fontsize=6.2, color=INK)
        ax1.text(b * 1.08, i + h / 2, f"{b:.1f} s".replace(".", ","), va="center", fontsize=6.2, color=MUTED)
    ax1.legend(loc="lower right", fontsize=6.5, handlelength=1.2)
    ax1.set_title("Spark frente a DuckDB", loc="left", fontsize=9, fontweight="bold", pad=6)

    opts = [
        ("Parquet frente a CSV", 45.241 / 1.825),
        ("Poda por mes", 2.501 / 0.297),
        ("1 frente a 13 columnas", 6.339 / 0.214),
        ("Broadcast join", 6.715 / 1.388),
    ]
    labels = [o[0] for o in opts][::-1]
    vals = [o[1] for o in opts][::-1]
    colors = [ROSE, ROSE, ROSE, RED]
    ax2.barh(range(len(vals)), vals, color=colors, height=0.55)
    ax2.set_yticks(range(len(vals)), labels, fontsize=7)
    ax2.set_xlim(0, 34)
    ax2.set_xlabel("veces más rápido")
    ax2.tick_params(length=0)
    for i, v in enumerate(vals):
        ax2.text(v + 0.7, i, f"{v:.1f}×".replace(".", ","), va="center", fontsize=6.5, color=INK)
    ax2.set_title("Optimizaciones medidas", loc="left", fontsize=9, fontweight="bold", pad=6)

    fig.savefig(OUT / "fig_performance.png")
    plt.close(fig)


# ---------------------------------------------------------------------------
# Capturas del dashboard
# ---------------------------------------------------------------------------
def dashboard_crops():
    from PIL import Image

    src = ROOT / "docs" / "dashboard-final.png"
    img = Image.open(src)
    # La sección de rendimiento está en la captura completa (1440 px de ancho).
    perf_crop = img.crop((0, 4635, 1440, 5560))
    perf_crop.save(OUT / "fig_dashboard_perf.png", optimize=True)


if __name__ == "__main__":
    fig_k_stability()
    fig_map()
    fig_heatmap()
    fig_performance()
    dashboard_crops()
    print("Figuras escritas en", OUT)
