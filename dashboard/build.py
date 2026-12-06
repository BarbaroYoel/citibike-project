#!/usr/bin/env python3
"""F2-05: dashboard estático y autocontenido a partir de ``results/``.

El script lee **solo** los agregados de ``results/`` (nunca los CSV crudos ni
los Parquet) y genera ``dashboard/index.html`` con Plotly embebido, sin CDN y
sin peticiones de red. Vistas:

1. Mapa de clústeres (lat/lng, color por clúster y tamaño por salidas).
2. Heatmap día x hora con selector por clúster.
3. Top de estaciones por salidas y por flujo neto.
4. Rendimiento: tabla Spark/DuckDB y elección de ``k`` (silueta y SSE).

Uso:
    dashboard/.venv/bin/python dashboard/build.py
    dashboard/.venv/bin/python dashboard/build.py --month 2024-01
    dashboard/.venv/bin/python dashboard/build.py --out /tmp/index.html
"""

from __future__ import annotations

import argparse
import csv
import math
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from string import Template

import plotly
import plotly.graph_objects as go
import plotly.offline as po
from plotly.subplots import make_subplots

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_RESULTS_DIR = PROJECT_ROOT / "results"
DEFAULT_OUTPUT = PROJECT_ROOT / "dashboard" / "index.html"

JOB_PREFIX = "F2-05"
MB = 1_000_000
MIB = 1024 * 1024

# Colores fijos por clúster: el 2 (déficit) en rojo y el 4 (alta demanda) en
# ámbar para que la lectura de rebalanceo sea inmediata.
CLUSTER_COLORS = {
    0: "#94a3b8",
    1: "#2563eb",
    2: "#dc2626",
    3: "#16a34a",
    4: "#f59e0b",
}
FALLBACK_COLORS = ["#7c3aed", "#0891b2", "#db2777", "#65a30d"]
COLOR_TEXT = "#0f172a"
COLOR_MUTED = "#64748b"
COLOR_GRID = "#e2e8f0"
FONT_FAMILY = (
    "Inter, ui-sans-serif, system-ui, -apple-system, 'Segoe UI', Roboto, "
    "'Helvetica Neue', Arial, sans-serif"
)
CHART_CONFIG = {
    "displaylogo": False,
    "responsive": True,
    "modeBarButtonsToRemove": ["lasso2d", "select2d"],
}


def iter_csv(path: Path):
    with path.open(newline="", encoding="utf-8") as handle:
        yield from csv.DictReader(handle)


def read_csv(path: Path) -> list[dict[str, str]]:
    return list(iter_csv(path))


def as_int(value: str | int | None, default: int = 0) -> int:
    try:
        return int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return default


def as_float(value: str | float | None, default: float = 0.0) -> float:
    try:
        return float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return default


def fmt_int(value: int | float) -> str:
    return f"{int(value):,}".replace(",", " ")


def fmt_mb(value: float) -> str:
    return f"{value:,.1f} MB".replace(",", " ")


def fmt_signed_pct(value: float) -> str:
    return f"{value:+.2%}"


def month_label(month: str | None) -> str:
    if not month:
        return "todo el periodo"
    return month


def cluster_color(cluster_id: int) -> str:
    if cluster_id in CLUSTER_COLORS:
        return CLUSTER_COLORS[cluster_id]
    return FALLBACK_COLORS[cluster_id % len(FALLBACK_COLORS)]


def short_cluster_label(cluster_id: int, label: str) -> str:
    short = label.replace("Baja demanda / ", "").replace("Alta demanda / ", "")
    return f"C{cluster_id} · {short}"


def load_cluster_profiles(results_dir: Path) -> dict[int, dict]:
    profiles: dict[int, dict] = {}
    for row in iter_csv(results_dir / "cluster_profile.csv"):
        cluster_id = as_int(row["cluster"])
        profiles[cluster_id] = {
            "cluster": cluster_id,
            "label": row["cluster_label"],
            "stations": as_int(row["stations"]),
            "departures": as_int(row["departures"]),
            "arrivals": as_int(row["arrivals"]),
            "net_flow": as_int(row["net_flow"]),
            "net_flow_ratio": as_float(row["net_flow_ratio"]),
            "departures_mean": as_float(row["departures_mean"]),
            "peak_share_mean": as_float(row["peak_share_mean"]),
            "weekend_share_mean": as_float(row["weekend_share_mean"]),
            "ebike_share_mean": as_float(row["ebike_share_mean"]),
            "mean_duration_min": as_float(row["mean_duration_min"]),
            "recommendation": row["recommendation"],
        }
    return profiles


def load_stations(results_dir: Path, month: str | None) -> list[dict]:
    stations = []
    for row in iter_csv(results_dir / "station_clusters.csv"):
        if month and row["month"] != month:
            continue
        stations.append(
            {
                "month": row["month"],
                "station_id": row["station_id"],
                "station_name": row["station_name"],
                "lat": as_float(row["lat"]),
                "lng": as_float(row["lng"]),
                "departures": as_int(row["departures"]),
                "arrivals": as_int(row["arrivals"]),
                "net_flow": as_int(row["net_flow"]),
                "net_flow_ratio": as_float(row["net_flow_ratio"]),
                "cluster": as_int(row["cluster"]),
                "cluster_label": row["cluster_label"],
                "recommendation": row["recommendation"],
            }
        )
    return stations


def load_demand(
    results_dir: Path, month: str | None, station_to_cluster: dict[str, int]
) -> dict:
    """Agrega la demanda en una sola pasada, sin cargar las 605 547 filas."""
    by_day_hour: dict[tuple[int, int], int] = defaultdict(int)
    by_cluster_day_hour: dict[int, dict[tuple[int, int], int]] = {
        cluster_id: defaultdict(int) for cluster_id in set(station_to_cluster.values())
    }
    by_station: dict[str, int] = defaultdict(int)
    names: dict[str, str] = {}
    total = 0
    days: set[int] = set()

    for row in iter_csv(results_dir / "demand_station_hour.csv"):
        if month and row["month"] != month:
            continue
        departures = as_int(row["departures"])
        day = as_int(str(row["day"])[-2:])
        hour = as_int(row["hour"])
        total += departures
        days.add(day)
        by_day_hour[(day, hour)] += departures
        station_id = row["station_id"]
        by_station[station_id] += departures
        names[station_id] = row["station_name"]
        cluster_id = station_to_cluster.get(station_id)
        if cluster_id is not None:
            by_cluster_day_hour[cluster_id][(day, hour)] += departures

    day_list = list(range(1, max(days) + 1)) if days else []
    hours = list(range(24))

    def to_matrix(counter: dict[tuple[int, int], int]) -> list[list[int]]:
        return [[counter.get((day, hour), 0) for hour in hours] for day in day_list]

    matrices: dict[str, list[list[int]]] = {"all": to_matrix(by_day_hour)}
    for cluster_id, counter in by_cluster_day_hour.items():
        matrices[str(cluster_id)] = to_matrix(counter)

    return {
        "total": total,
        "days": day_list,
        "hours": hours,
        "matrices": matrices,
        "by_station": dict(by_station),
        "names": names,
    }


def load_net_flow(results_dir: Path, month: str | None) -> list[dict]:
    rows = []
    for row in iter_csv(results_dir / "net_flow_station.csv"):
        if month and row["month"] != month:
            continue
        rows.append(
            {
                "month": row["month"],
                "station_id": row["station_id"],
                "station_name": row["station_name"],
                "lat": as_float(row["lat"]),
                "lng": as_float(row["lng"]),
                "departures": as_int(row["departures"]),
                "arrivals": as_int(row["arrivals"]),
                "net_flow": as_int(row["net_flow"]),
                "net_flow_ratio": as_float(row["net_flow_ratio"]),
                "total_trips": as_int(row["total_trips"]),
            }
        )
    return rows


def load_quality(quality_path: Path, month: str | None) -> dict:
    rows = read_csv(quality_path)
    if month:
        wanted = month.replace("-", "")
        for row in rows:
            if row["month"] == wanted:
                return row
    return rows[-1]


def load_perf(results_dir: Path) -> list[dict]:
    rows = []
    for row in iter_csv(results_dir / "perf" / "initial.csv"):
        rows.append(row)

    # Orden estable: Spark primero y luego DuckDB, cada uno demanda/flujo.
    engine_order = {"spark": 0, "duckdb": 1}
    query_order = {"demand": 0, "net_flow": 1}
    rows.sort(key=lambda r: (engine_order.get(r["engine"], 9), query_order.get(r["query"], 9)))
    return rows


def load_clustering_perf(results_dir: Path, month: str | None) -> dict:
    rows = read_csv(results_dir / "perf" / "clustering.csv")
    if month:
        for row in rows:
            if row["month"] == month:
                return row
    return rows[-1]


def load_clustering_metrics(results_dir: Path) -> list[dict]:
    metrics = []
    for row in iter_csv(results_dir / "clustering_metrics.csv"):
        metrics.append(
            {
                "k": as_int(row["k"]),
                "sse": as_float(row["sse"]),
                "silhouette": as_float(row["silhouette"]),
                "is_elbow": row["is_elbow"].lower() == "true",
                "is_best_silhouette": row["is_best_silhouette"].lower() == "true",
                "chosen": row["chosen"].lower() == "true",
            }
        )
    metrics.sort(key=lambda r: r["k"])
    return metrics


def load_pca(results_dir: Path) -> list[dict]:
    rows = []
    for row in iter_csv(results_dir / "clustering_pca.csv"):
        rows.append(
            {
                "component": as_int(row["component"]),
                "variance_ratio": as_float(row["variance_ratio"]),
                "cumulative_ratio": as_float(row["cumulative_ratio"]),
            }
        )
    rows.sort(key=lambda r: r["component"])
    return rows


def base_layout(title: str | None = None, height: int = 560) -> dict:
    layout = {
        "height": height,
        "paper_bgcolor": "white",
        "plot_bgcolor": "white",
        "font": {"family": FONT_FAMILY, "size": 12, "color": COLOR_TEXT},
        "hoverlabel": {"font": {"family": FONT_FAMILY, "size": 12}},
    }
    if title:
        layout["title"] = {"text": title, "x": 0.01, "font": {"size": 15}}
    return layout


def build_map(stations: list[dict], profiles: dict[int, dict]) -> go.Figure:
    """Dispersión de lat/lng con las posiciones reales de las estaciones.

    Se evita ``scattergeo`` porque su topojson incorporado (110 m) no resuelve
    la costa de Nueva York a esta escala y dibujaría una geografía engañosa.
    Sin teselas externas el HTML sigue funcionando sin red.
    """
    fig = go.Figure()
    by_cluster: dict[int, list[dict]] = defaultdict(list)
    for station in stations:
        by_cluster[station["cluster"]].append(station)

    max_departures = max((s["departures"] for s in stations), default=1) or 1
    for cluster_id in sorted(by_cluster):
        points = by_cluster[cluster_id]
        profile = profiles.get(cluster_id)
        label = profile["label"] if profile else points[0]["cluster_label"]
        sizes = [6 + 16 * math.sqrt(s["departures"] / max_departures) for s in points]
        customdata = [
            [
                s["station_id"],
                fmt_int(s["departures"]),
                fmt_signed_pct(s["net_flow_ratio"]),
                s["recommendation"],
            ]
            for s in points
        ]
        fig.add_trace(
            go.Scatter(
                x=[s["lng"] for s in points],
                y=[s["lat"] for s in points],
                text=[s["station_name"] for s in points],
                customdata=customdata,
                mode="markers",
                name=f"{short_cluster_label(cluster_id, label)} ({len(points)} est.)",
                marker={
                    "size": sizes,
                    "color": cluster_color(cluster_id),
                    "line": {"color": "rgba(255,255,255,0.85)", "width": 0.5},
                    "opacity": 0.85,
                },
                hovertemplate=(
                    "<b>%{text}</b><br>"
                    "ID %{customdata[0]} · %{customdata[1]} salidas<br>"
                    "Flujo neto %{customdata[2]}<br>"
                    "%{customdata[3]}<extra></extra>"
                ),
            )
        )

    lngs = [s["lng"] for s in stations]
    lats = [s["lat"] for s in stations]
    fig.update_layout(
        **base_layout(height=600),
        legend={
            "orientation": "h",
            "yanchor": "bottom",
            "y": 1.0,
            "x": 0.0,
            "xanchor": "left",
            "font": {"size": 10},
            "itemwidth": 30,
        },
        showlegend=True,
        margin={"l": 4, "r": 4, "t": 44, "b": 4},
        hovermode="closest",
    )
    fig.update_xaxes(
        visible=False,
        fixedrange=True,
        range=[min(lngs) - 0.02, max(lngs) + 0.02],
    )
    fig.update_yaxes(
        visible=False,
        fixedrange=True,
        range=[min(lats) - 0.012, max(lats) + 0.012],
    )

    # Etiquetas aproximadas de distrito: solo orientan, no son límites oficiales.
    for label, lng, lat in (
        ("Manhattan", -74.015, 40.775),
        ("Bronx", -73.875, 40.872),
        ("Queens", -73.86, 40.755),
        ("Brooklyn", -73.955, 40.645),
    ):
        fig.add_annotation(
            x=lng,
            y=lat,
            text=label,
            showarrow=False,
            font={"size": 10, "color": "#64748b"},
            bgcolor="rgba(255,255,255,0.72)",
            borderpad=2,
            opacity=0.95,
        )
    return fig


def render_cluster_cards(profiles: dict[int, dict]) -> str:
    cards = []
    for cluster_id in sorted(profiles):
        profile = profiles[cluster_id]
        classes = "cluster-card" + (" deficit" if profile["net_flow_ratio"] < 0 else "")
        cards.append(
            f'<article class="{classes}">'
            '<div class="cluster-head">'
            f'<span class="cluster-badge" style="background:{cluster_color(cluster_id)}">C{cluster_id}</span>'
            f'<strong>{profile["label"]}</strong>'
            f'<span class="muted">{fmt_int(profile["stations"])} estaciones</span>'
            "</div>"
            '<div class="cluster-metrics">'
            f'<span><b>{fmt_int(profile["departures"])}</b> salidas</span>'
            f'<span><b>{fmt_signed_pct(profile["net_flow_ratio"])}</b> flujo neto</span>'
            f'<span><b>{fmt_int(profile["departures_mean"])}</b> salidas medias</span>'
            "</div>"
            f'<p class="cluster-rec">{profile["recommendation"]}</p>'
            "</article>"
        )
    return "\n".join(cards)


def build_heatmap(demand: dict) -> go.Figure:
    matrices = demand["matrices"]
    days = demand["days"]
    hours = demand["hours"]
    all_matrix = matrices["all"]
    global_max = max((max(row) for row in all_matrix), default=1) or 1

    fig = go.Figure(
        go.Heatmap(
            z=all_matrix,
            x=hours,
            y=days,
            colorscale="Viridis",
            zmin=0,
            zmax=global_max,
            colorbar={"title": {"text": "Salidas", "side": "right"}, "thickness": 14},
            hovertemplate="Día %{y} · %{x}:00<br>%{z:,} salidas<extra></extra>",
        )
    )

    # Los clústeres solo cubren las estaciones conservadas; el selector usa
    # matrices preagregadas para no recalcular 605 547 filas en el navegador.
    buttons = [
        {"label": "Todas las estaciones", "method": "restyle", "args": [{"z": [all_matrix], "zmax": global_max}]}
    ]
    for cluster_id in sorted(int(key) for key in matrices if key != "all"):
        matrix = matrices[str(cluster_id)]
        cluster_max = max((max(row) for row in matrix), default=1) or 1
        buttons.append(
            {
                "label": f"Clúster {cluster_id}",
                "method": "restyle",
                "args": [{"z": [matrix], "zmax": cluster_max}],
            }
        )

    fig.update_layout(
        **base_layout(height=560),
        margin={"l": 10, "r": 10, "t": 60, "b": 10},
        showlegend=False,
        updatemenus=[
            {
                "type": "dropdown",
                "buttons": buttons,
                "x": 1.0,
                "xanchor": "right",
                "y": 1.14,
                "yanchor": "top",
                "showactive": True,
                "bgcolor": "white",
                "bordercolor": COLOR_GRID,
            }
        ],
    )
    fig.update_xaxes(
        title_text="Hora local (America/New_York)",
        dtick=2,
        showgrid=False,
        ticks="outside",
        tickcolor=COLOR_GRID,
    )
    fig.update_yaxes(
        title_text="Día",
        autorange="reversed",
        dtick=1 if len(days) <= 31 else 2,
        tickfont={"size": 10},
        showgrid=False,
    )
    return fig


def top_departures(demand: dict, count: int = 12) -> list[dict]:
    rows = [
        {
            "station_id": station_id,
            "station_name": demand["names"].get(station_id, station_id),
            "departures": departures,
        }
        for station_id, departures in demand["by_station"].items()
    ]
    rows.sort(key=lambda r: r["departures"], reverse=True)
    return rows[:count]


def top_net_flow(net_flow: list[dict], count: int = 6) -> list[dict]:
    ordered = sorted(net_flow, key=lambda r: r["net_flow"])
    return ordered[:count] + ordered[-count:][::-1]


def build_top_stations(demand: dict, net_flow: list[dict]) -> go.Figure:
    departures = top_departures(demand)
    flows = top_net_flow(net_flow)

    fig = make_subplots(
        rows=1,
        cols=2,
        subplot_titles=(
            "Más salidas del mes",
            "Flujo neto extremo (llegadas − salidas)",
        ),
        horizontal_spacing=0.16,
    )

    # Barras horizontales: la estación con más salidas queda arriba.
    fig.add_trace(
        go.Bar(
            x=[row["departures"] for row in departures][::-1],
            y=[row["station_name"] for row in departures][::-1],
            orientation="h",
            marker={"color": "#2563eb"},
            customdata=[[row["station_id"]] for row in departures][::-1],
            hovertemplate="<b>%{y}</b><br>ID %{customdata[0]}<br>%{x:,} salidas<extra></extra>",
        ),
        row=1,
        col=1,
    )

    flow_colors = ["#16a34a" if row["net_flow"] >= 0 else "#dc2626" for row in flows][::-1]
    fig.add_trace(
        go.Bar(
            x=[row["net_flow"] for row in flows][::-1],
            y=[row["station_name"] for row in flows][::-1],
            orientation="h",
            marker={"color": flow_colors},
            customdata=[
                [row["station_id"], fmt_int(row["departures"]), fmt_int(row["arrivals"])]
                for row in flows
            ][::-1],
            hovertemplate=(
                "<b>%{y}</b><br>ID %{customdata[0]}<br>"
                "Flujo neto %{x:,}<br>Salidas %{customdata[1]} · Llegadas %{customdata[2]}"
                "<extra></extra>"
            ),
        ),
        row=1,
        col=2,
    )

    fig.update_layout(
        **base_layout(height=620),
        margin={"l": 10, "r": 10, "t": 50, "b": 10},
        bargap=0.25,
        showlegend=False,
    )
    fig.update_xaxes(showgrid=True, gridcolor=COLOR_GRID, zeroline=False)
    fig.update_yaxes(tickfont={"size": 10}, showgrid=False)
    fig.update_xaxes(title_text="Salidas", row=1, col=1)
    fig.update_xaxes(title_text="Llegadas − salidas", row=1, col=2)
    fig.add_vline(x=0, line_color="#94a3b8", line_width=1, row=1, col=2)
    return fig


def build_perf_table(perf_rows: list[dict]) -> go.Figure:
    header = [
        "Motor",
        "Consulta",
        "Tiempo (s)",
        "Entrada",
        "Salida",
        "Shuffle",
        "RSS Java",
        "RSS Python",
        "Pico ejecución",
    ]
    display_names = {"spark": "Spark", "duckdb": "DuckDB"}
    query_names = {"demand": "Demanda", "net_flow": "Flujo neto"}
    cells = [[], [], [], [], [], [], [], [], []]
    for row in perf_rows:
        cells[0].append(display_names.get(row["engine"], row["engine"]))
        cells[1].append(query_names.get(row["query"], row["query"]))
        cells[2].append(f"{as_float(row['seconds']):.3f}")
        cells[3].append(fmt_int(as_int(row["input_rows"])))
        cells[4].append(fmt_int(as_int(row["output_rows"])))
        shuffle = as_int(row.get("shuffle_bytes_written", ""))
        cells[5].append(fmt_mb(shuffle / MB) if shuffle else "—")
        java_rss = as_float(row.get("java_peak_rss_mb"))
        python_rss = as_float(row.get("python_peak_rss_mb"))
        cells[6].append(fmt_mb(java_rss) if java_rss else "—")
        cells[7].append(fmt_mb(python_rss) if python_rss else "—")
        peak = as_float(row.get("spark_peak_execution_mb"))
        cells[8].append(fmt_mb(peak) if peak else "—")

    fig = go.Figure(
        go.Table(
            header={
                "values": [f"<b>{title}</b>" for title in header],
                "fill_color": "#0f172a",
                "font": {"color": "white", "size": 11},
                "align": "left",
                "height": 30,
            },
            cells={
                "values": cells,
                "fill_color": [
                    "#f8fafc" if index % 2 == 0 else "white" for index in range(len(perf_rows))
                ],
                "font": {"color": COLOR_TEXT, "size": 11},
                "align": "left",
                "height": 28,
            },
            columnwidth=[70, 90, 75, 90, 80, 75, 80, 85, 105],
        )
    )
    fig.update_layout(margin={"l": 0, "r": 0, "t": 10, "b": 10}, height=200)
    return fig


def build_k_selection(metrics: list[dict], pca: list[dict]) -> go.Figure:
    fig = make_subplots(specs=[[{"secondary_y": True}]])
    ks = [row["k"] for row in metrics]
    silhouettes = [row["silhouette"] for row in metrics]
    sse = [row["sse"] for row in metrics]

    fig.add_trace(
        go.Scatter(
            x=ks,
            y=silhouettes,
            mode="lines+markers",
            name="Silueta",
            line={"color": "#2563eb", "width": 2.5},
            marker={"size": 7},
            hovertemplate="k=%{x}<br>Silueta %{y:.4f}<extra></extra>",
        ),
        secondary_y=False,
    )
    fig.add_trace(
        go.Scatter(
            x=ks,
            y=sse,
            mode="lines+markers",
            name="SSE",
            line={"color": "#94a3b8", "width": 2, "dash": "dot"},
            marker={"size": 6},
            hovertemplate="k=%{x}<br>SSE %{y:,.2f}<extra></extra>",
        ),
        secondary_y=True,
    )

    chosen = next((row for row in metrics if row["chosen"]), metrics[0])
    elbow = next((row for row in metrics if row["is_elbow"]), None)
    fig.add_trace(
        go.Scatter(
            x=[chosen["k"]],
            y=[chosen["silhouette"]],
            mode="markers",
            name=f"k={chosen['k']} elegido",
            marker={"size": 14, "color": "#dc2626", "symbol": "circle-open", "line": {"width": 3}},
            hovertemplate=f"k={chosen['k']}<br>Silueta {chosen['silhouette']:.4f}<extra></extra>",
            showlegend=False,
        ),
        secondary_y=False,
    )

    fig.update_layout(
        **base_layout(height=420),
        showlegend=True,
        legend={"orientation": "h", "yanchor": "bottom", "y": 1.02, "x": 0, "xanchor": "left"},
        margin={"l": 10, "r": 10, "t": 60, "b": 10},
        hovermode="x unified",
    )
    fig.update_xaxes(title_text="Número de clústeres k", dtick=1)
    fig.update_yaxes(title_text="Silueta", range=[0.2, 0.38], secondary_y=False)
    fig.update_yaxes(title_text="SSE", secondary_y=True)

    fig.add_vline(
        x=chosen["k"],
        line_dash="dash",
        line_color="#dc2626",
        line_width=1,
        annotation_text=f"k={chosen['k']} elegido",
        annotation_position="top",
        annotation_font={"color": "#dc2626", "size": 10},
    )
    if elbow and elbow["k"] != chosen["k"]:
        fig.add_vline(
            x=elbow["k"],
            line_dash="dot",
            line_color="#64748b",
            line_width=1,
            annotation_text=f"codo k={elbow['k']}",
            annotation_position="bottom right",
            annotation_font={"color": "#64748b", "size": 10},
        )

    if len(pca) >= 2:
        cumulative = pca[1]["cumulative_ratio"]
        fig.add_annotation(
            text=(
                f"PCA 2D: {cumulative:.2%} de la varianza "
                f"(PC1 {pca[0]['variance_ratio']:.2%}, PC2 {pca[1]['variance_ratio']:.2%})"
            ),
            xref="paper",
            yref="paper",
            x=1,
            y=1.14,
            xanchor="right",
            showarrow=False,
            font={"size": 11, "color": COLOR_MUTED},
        )
    return fig


def kpi_card(value: str, label: str, note: str) -> str:
    return (
        '<div class="kpi">'
        f'<span class="kpi-value">{value}</span>'
        f'<span class="kpi-label">{label}</span>'
        f'<span class="kpi-note">{note}</span>'
        "</div>"
    )


def render_html(
    *,
    title: str,
    eyebrow: str,
    subtitle: str,
    kpis: list[str],
    figures: dict[str, str],
    cluster_cards: str,
    generated: str,
    plotly_version: str,
    plotlyjs: str,
    month: str | None,
    quality: dict,
) -> str:
    template = Template(
        """<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>$title</title>
<style>
  :root {
    color-scheme: light;
    --ink: #0f172a;
    --muted: #64748b;
    --line: #e2e8f0;
    --bg: #f8fafc;
    --accent: #2563eb;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    background: var(--bg);
    color: var(--ink);
    font-family: $font_family;
    line-height: 1.55;
  }
  .wrap { width: min(1200px, 100% - 40px); margin: 0 auto; }
  .hero {
    background: linear-gradient(135deg, #0f172a 0%, #1e3a8a 100%);
    color: white;
    padding: 34px 0 30px;
  }
  .eyebrow {
    margin: 0 0 6px;
    text-transform: uppercase;
    letter-spacing: 0.12em;
    font-size: 11px;
    color: #93c5fd;
    font-weight: 700;
  }
  h1 { margin: 0; font-size: clamp(25px, 4vw, 38px); line-height: 1.15; }
  .subtitle { margin: 10px 0 22px; color: #cbd5e1; max-width: 900px; font-size: 14px; }
  .kpis {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(150px, 1fr));
    gap: 10px;
  }
  .kpi {
    background: rgba(255,255,255,0.08);
    border: 1px solid rgba(255,255,255,0.14);
    border-radius: 10px;
    padding: 12px 14px;
    display: flex;
    flex-direction: column;
  }
  .kpi-value { font-size: 21px; font-weight: 700; letter-spacing: -0.01em; }
  .kpi-label { font-size: 12px; color: #e2e8f0; margin-top: 2px; }
  .kpi-note { font-size: 10.5px; color: #93c5fd; margin-top: 3px; }
  .toc {
    background: white;
    border-bottom: 1px solid var(--line);
    position: sticky;
    top: 0;
    z-index: 10;
  }
  .toc .wrap { display: flex; gap: 18px; overflow-x: auto; padding: 11px 0; }
  .toc a {
    color: var(--muted);
    text-decoration: none;
    font-size: 13px;
    font-weight: 600;
    white-space: nowrap;
  }
  .toc a:hover { color: var(--accent); }
  main { padding: 26px 0 40px; }
  section { margin-bottom: 38px; }
  h2 { font-size: 22px; margin: 0 0 6px; letter-spacing: -0.01em; }
  .lead { margin: 0 0 14px; color: var(--muted); font-size: 14px; max-width: 950px; }
  .card {
    background: white;
    border: 1px solid var(--line);
    border-radius: 12px;
    padding: 10px 12px 6px;
    box-shadow: 0 1px 2px rgba(15, 23, 42, 0.04);
    margin-bottom: 12px;
    overflow: hidden;
  }
  .card.table { padding: 8px 0 0; }
  .map-grid {
    display: grid;
    grid-template-columns: minmax(320px, 480px) minmax(0, 1fr);
    gap: 12px;
    align-items: start;
    margin-bottom: 12px;
  }
  .card.map { padding: 4px; margin-bottom: 0; }
  .cluster-list { display: flex; flex-direction: column; gap: 10px; }
  .cluster-card {
    background: white;
    border: 1px solid var(--line);
    border-left: 4px solid var(--line);
    border-radius: 10px;
    padding: 11px 14px;
    box-shadow: 0 1px 2px rgba(15, 23, 42, 0.04);
  }
  .cluster-card.deficit { background: #fef2f2; border-color: #fecaca; border-left-color: #dc2626; }
  .cluster-head { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
  .cluster-head strong { font-size: 13.5px; }
  .cluster-head .muted { margin-left: auto; font-size: 11.5px; color: var(--muted); }
  .cluster-badge {
    color: white;
    font-weight: 700;
    font-size: 11px;
    border-radius: 999px;
    padding: 2px 8px;
  }
  .cluster-metrics { display: flex; flex-wrap: wrap; gap: 6px 16px; margin-top: 7px; font-size: 12px; color: var(--muted); }
  .cluster-metrics b { color: var(--ink); }
  .cluster-rec { margin: 7px 0 0; font-size: 12.5px; color: #334155; }
  @media (max-width: 900px) {
    .map-grid { grid-template-columns: 1fr; }
  }
  .insight {
    border-left: 4px solid var(--accent);
    background: #eff6ff;
    padding: 11px 14px;
    border-radius: 0 8px 8px 0;
    font-size: 13.5px;
    color: #1e3a8a;
  }
  .insight strong { color: #1e40af; }
  footer {
    border-top: 1px solid var(--line);
    background: white;
    color: var(--muted);
    font-size: 12px;
    padding: 18px 0 26px;
  }
  footer p { margin: 3px 0; }
  code {
    background: #f1f5f9;
    border: 1px solid var(--line);
    border-radius: 4px;
    padding: 1px 5px;
    font-size: 12px;
  }
  @media (max-width: 720px) {
    .wrap { width: min(1200px, 100% - 24px); }
    .kpi-value { font-size: 18px; }
  }
</style>
</head>
<body>
<header class="hero">
  <div class="wrap">
    <p class="eyebrow">$eyebrow</p>
    <h1>$title</h1>
    <p class="subtitle">$subtitle</p>
    <div class="kpis">
      $kpis
    </div>
  </div>
</header>
<nav class="toc">
  <div class="wrap">
    <a href="#mapa">Mapa de clústeres</a>
    <a href="#demanda">Demanda por hora</a>
    <a href="#estaciones">Top de estaciones</a>
    <a href="#rendimiento">Rendimiento</a>
  </div>
</nav>
<main class="wrap">
  <section id="mapa">
    <h2>1 · Mapa de clústeres</h2>
    <p class="lead">
      Cada punto es una estación en su posición real (latitud/longitud). El color
      indica el clúster de k-means y el tamaño, sus salidas del mes. Pasa el
      cursor para ver el flujo neto y la recomendación; haz clic en la leyenda
      para aislar un clúster. Sin teselas externas: las etiquetas de distrito
      son aproximadas y solo orientan.
    </p>
    <div class="map-grid">
      <div class="card map">$fig_map</div>
      <div class="cluster-list">
        $cluster_cards
      </div>
    </div>
    <div class="insight">
      <strong>Lectura:</strong> el clúster 2 concentra el déficit de rebalanceo:
      129 estaciones con flujo neto −9.15 % y todas con más salidas que
      llegadas. El clúster 4 agrupa 745 estaciones de alta demanda y flujo casi
      equilibrado. Los clústeres 0, 1 y 3 son de demanda baja y flujo estable.
    </div>
  </section>

  <section id="demanda">
    <h2>2 · Demanda por día y hora</h2>
    <p class="lead">
      Salidas agregadas por día y hora local de Nueva York. Usa el selector para
      comparar el perfil horario de cada clúster; «Todas» incluye las 2 170
      estaciones y los clústeres cubren el 99.78 % de las salidas.
    </p>
    <div class="card">$fig_heatmap</div>
    <div class="insight">
      <strong>Lectura:</strong> las horas punta son 17, 18, 16 y 8. El selector
      por clúster muestra que el clúster 2 pierde bicicletas en las franjas de
      salida, justo cuando más se necesita reponer.
    </div>
  </section>

  <section id="estaciones">
    <h2>3 · Top de estaciones</h2>
    <p class="lead">
      Izquierda: estaciones con más salidas del mes. Derecha: extremos de flujo
      neto; las barras rojas pierden bicicletas (candidatas a reposición) y las
      verdes acumulan llegadas (candidatas a retirada).
    </p>
    <div class="card">$fig_top</div>
    <div class="insight">
      <strong>Lectura:</strong> el top de salidas identifica la presión de
      demanda y el top de flujo neto ordena las acciones de rebalanceo. Ambas
      vistas usan solo agregados por estación del mes.
    </div>
  </section>

  <section id="rendimiento">
    <h2>4 · Rendimiento y elección de k</h2>
    <p class="lead">
      Medición sobre el Parquet limpio de enero (1 881 587 viajes) en una laptop
      con <code>local[2]</code> y driver de 2 GB. Spark es el motor principal;
      DuckDB es el baseline sobre los mismos datos. Ingesta: $ingest_note.
    </p>
    <div class="card table">$fig_perf</div>
    <div class="card">$fig_kselection</div>
    <div class="insight">
      <strong>Lectura honesta:</strong> DuckDB fue más rápido que Spark en
      enero (1.762 s frente a 6.581 s en demanda). Es esperable con 1.88 M de
      filas en una sola máquina; Spark se justifica por el pipeline de 6 meses
      y la escala. La silueta elige k = 5 (0.3451); el codo está en k = 7, pero
      su silueta cae a 0.2701 y solo divide el clúster de alta demanda.
    </div>
  </section>
</main>
<footer>
  <div class="wrap">
    <p><strong>Citi Bike Project</strong> · $eyebrow · datos: Citi Bike Trip Data (2024, uso académico).</p>
    <p>Periodo mostrado: $month_label. Generado el $generated desde <code>results/</code>.</p>
    <p>HTML autocontenido con Plotly $plotly_version embebido: no carga CDN, fuentes ni teselas; funciona sin red.</p>
  </div>
</footer>
<script>$plotlyjs</script>
$figures
</body>
</html>
"""
    )
    figure_html = "\n".join(figures[key] for key in ("fig_map", "fig_heatmap", "fig_top", "fig_perf", "fig_kselection"))
    return template.substitute(
        title=title,
        eyebrow=eyebrow,
        subtitle=subtitle,
        kpis="\n      ".join(kpis),
        cluster_cards=cluster_cards,
        font_family=FONT_FAMILY.replace("'", '"'),
        fig_map=figures["fig_map"],
        fig_heatmap=figures["fig_heatmap"],
        fig_top=figures["fig_top"],
        fig_perf=figures["fig_perf"],
        fig_kselection=figures["fig_kselection"],
        figures=figure_html,
        generated=generated,
        plotly_version=plotly_version,
        plotlyjs=plotlyjs,
        month_label=month_label(month),
        ingest_note=(
            f"{fmt_int(as_int(quality['raw_rows']))} filas crudas → "
            f"{fmt_int(as_int(quality['clean_rows']))} limpias "
            f"({as_float(quality['discarded_pct']):.2f} % descartado), "
            f"Parquet de {as_float(quality['parquet_mb']):.2f} MB en "
            f"{as_int(quality['parquet_files'])} archivo(s), "
            f"{as_float(quality['total_sec']):.2f} s"
        ),
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Genera el dashboard HTML de results/.")
    parser.add_argument("--results", type=Path, default=DEFAULT_RESULTS_DIR, help="Directorio de resultados.")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUTPUT, help="Ruta del HTML de salida.")
    parser.add_argument("--month", default=None, help="Mes a mostrar, por ejemplo 2024-01. Por defecto, todo results/.")
    parser.add_argument("--quality", type=Path, default=None, help="CSV de calidad; por defecto <results>/quality.csv.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    results_dir: Path = args.results.resolve()
    output: Path = args.out.resolve()
    quality_path: Path = (
        args.quality.resolve() if args.quality else results_dir / "quality.csv"
    )

    profiles = load_cluster_profiles(results_dir)
    stations = load_stations(results_dir, args.month)
    station_to_cluster = {station["station_id"]: station["cluster"] for station in stations}
    demand = load_demand(results_dir, args.month, station_to_cluster)
    net_flow = load_net_flow(results_dir, args.month)
    quality = load_quality(quality_path, args.month)
    perf_rows = load_perf(results_dir)
    clustering_perf = load_clustering_perf(results_dir, args.month)
    metrics = load_clustering_metrics(results_dir)
    pca = load_pca(results_dir)

    if not stations:
        raise SystemExit(f"No hay estaciones en {results_dir} para el mes {args.month!r}.")
    if demand["total"] == 0:
        raise SystemExit(f"No hay demanda en {results_dir} para el mes {args.month!r}.")
    if len(station_to_cluster) != len(stations):
        raise SystemExit("station_clusters.csv tiene station_id duplicados.")
    if sum(demand["by_station"].values()) != demand["total"]:
        raise SystemExit("La suma por estación no coincide con el total de salidas.")
    if demand["total"] != as_int(quality["clean_rows"]):
        raise SystemExit("Las salidas del dashboard no coinciden con clean_rows de quality.csv.")
    if sum(row["net_flow"] for row in net_flow) != 0:
        raise SystemExit("El flujo neto agregado no suma 0; revisar net_flow_station.csv.")

    month = args.month
    if month is None:
        month = str(next(iter(stations))["month"])

    chosen_k = next((row for row in metrics if row["chosen"]), metrics[0])
    coverage = as_float(clustering_perf.get("departures_coverage"))
    pca2 = pca[1]["cumulative_ratio"] if len(pca) >= 2 else 0.0
    discarded_pct = as_float(quality.get("discarded_pct"))

    kpis = [
        kpi_card(fmt_int(demand["total"]), "viajes limpios", f"salidas · {month}"),
        kpi_card(fmt_int(len(net_flow)), "estaciones", "flujo neto calculado"),
        kpi_card(fmt_int(len(stations)), "estaciones clusterizadas", f"{coverage:.2%} de las salidas"),
        kpi_card(str(len(profiles)), "clústeres", f"k = {chosen_k['k']}"),
        kpi_card(f"{chosen_k['silhouette']:.4f}", "silueta", "máxima en el barrido k = 3..10"),
        kpi_card(f"{pca2:.2%}", "varianza PCA 2D", f"PC1 {pca[0]['variance_ratio']:.2%} · PC2 {pca[1]['variance_ratio']:.2%}"),
    ]

    figures = {
        "fig_map": build_map(stations, profiles).to_html(
            full_html=False, include_plotlyjs=False, div_id="fig-map", config=CHART_CONFIG
        ),
        "fig_heatmap": build_heatmap(demand).to_html(
            full_html=False, include_plotlyjs=False, div_id="fig-heatmap", config=CHART_CONFIG
        ),
        "fig_top": build_top_stations(demand, net_flow).to_html(
            full_html=False, include_plotlyjs=False, div_id="fig-top", config=CHART_CONFIG
        ),
        "fig_perf": build_perf_table(perf_rows).to_html(
            full_html=False, include_plotlyjs=False, div_id="fig-perf", config=CHART_CONFIG
        ),
        "fig_kselection": build_k_selection(metrics, pca).to_html(
            full_html=False, include_plotlyjs=False, div_id="fig-kselection", config=CHART_CONFIG
        ),
    }

    html = render_html(
        title=f"Citi Bike · demanda y rebalanceo · {month_label(month)}",
        eyebrow=f"{JOB_PREFIX} · Prototipo Hito 2 · PGVD",
        subtitle=(
            "Demanda por estación y hora, flujo neto y clústeres de estaciones para "
            "rebalanceo en Nueva York. Todas las cifras provienen de results/ y se "
            "reproducen con src/queries.py y src/clustering.py."
        ),
        kpis=kpis,
        figures=figures,
        cluster_cards=render_cluster_cards(profiles),
        generated=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        plotly_version=plotly.__version__,
        plotlyjs=po.get_plotlyjs(),
        month=month,
        quality=quality,
    )

    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(html, encoding="utf-8")

    size_mb = output.stat().st_size / MIB
    print(f"{JOB_PREFIX}: dashboard generado en {output}")
    print(f"  {size_mb:.2f} MB · {demand['total']:,} salidas · {len(stations):,} estaciones · {len(profiles)} clústeres")
    print(f"  descartes de ingesta: {discarded_pct:.4f} % · cobertura de clústeres: {coverage:.2%}")


if __name__ == "__main__":
    main()
