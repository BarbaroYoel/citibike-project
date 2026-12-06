#!/usr/bin/env python3
"""F3-03: dashboard final del semestre, autocontenido y sin red.

Lee **solo** los agregados de ``results/`` y los cortes mensuales de
``results/months/AAAA-MM/``. Genera ``dashboard/index.html`` con Plotly y las
fuentes embebidas: no hay CDN, teselas, peticiones de red ni dependencias del
sistema.

Vistas:
    1. Panorama: viajes limpios por mes y ficha del periodo.
    2. Mapa de las estaciones, coloreadas por el clúster final.
    3. Demanda por mes/día y hora, con filtro por clúster.
    4. Top de estaciones por salidas y por flujo neto.
    5. Rendimiento (Spark vs. DuckDB, particiones, shuffle y optimización) y
       estabilidad del clustering mensual frente al final.

El selector de periodo cubre el semestre y cada mes. La agrupación que se
muestra es siempre la final del semestre: los clústeres mensuales se usan para
medir estabilidad, no para recolorear el mapa, porque sus etiquetas no son
comparables entre meses.

Uso:
    dashboard/.venv/bin/python dashboard/build.py
    dashboard/.venv/bin/python dashboard/build.py --month 2024-03
    dashboard/.venv/bin/python dashboard/build.py --month all --out /tmp/index.html
"""

from __future__ import annotations

import argparse
import base64
import calendar
import csv
import html as html_lib
import json
import math
import re
import statistics
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import plotly
import plotly.graph_objects as go
import plotly.offline as po
from plotly.subplots import make_subplots

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_RESULTS_DIR = PROJECT_ROOT / "results"
DEFAULT_MONTHS_DIR = DEFAULT_RESULTS_DIR / "months"
DEFAULT_OUTPUT = PROJECT_ROOT / "dashboard" / "index.html"
FONT_DIR = PROJECT_ROOT / "dashboard" / "fonts"

JOB_PREFIX = "F3-03"
MIB = 1024 * 1024

# Tokens visuales de la guía de marca del proyecto. Solo se usan color, tipo y
# forma; no se incluye ningún elemento de la marca original.
BRAND = {
    "red": "#F50314",
    "red_action": "#D1000F",
    "red_text": "#D1000F",
    "err": "#B3122B",
    "bg": "#FBF8F8",
    "surface": "#FFFFFF",
    "line": "#E5DCDD",
    "fg": "#141414",
    "muted": "#625759",
    "soft": "#D9C7C9",
    "pale": "#EFE7E8",
    "mid": "#9C8E90",
    "ink": "#141414",
}

# Paleta categórica cálida: el rojo queda reservado al clúster de déficit y los
# tonos oscuros a la alta demanda. Los símbolos añaden una segunda codificación.
CLUSTER_STYLE = {
    0: {"color": "#C9BFC0", "symbol": "circle", "short": "C0"},
    1: {"color": "#9C8E90", "symbol": "square", "short": "C1"},
    2: {"color": "#E3A6AB", "symbol": "diamond", "short": "C2"},
    3: {"color": "#D1000F", "symbol": "circle", "short": "C3"},
    4: {"color": "#7A3E45", "symbol": "triangle-up", "short": "C4"},
    5: {"color": "#141414", "symbol": "hexagon", "short": "C5"},
}
FALLBACK_COLORS = ["#C9BFC0", "#9C8E90", "#E3A6AB", "#D1000F", "#7A3E45", "#141414"]

HEATMAP_SCALE = [
    [0.0, "#FBF8F8"],
    [0.18, "#F3E3E4"],
    [0.42, "#E3A6AB"],
    [0.68, "#D1000F"],
    [1.0, "#7A0008"],
]

FONT_FILES = {
    "Outfit": ("outfit-latin-var.woff2", "100 900"),
    "DM Sans": ("dm-sans-latin-var.woff2", "100 900"),
    "JetBrains Mono": ("jetbrains-mono-latin-var.woff2", "100 800"),
}
FONT_BODY = "'DM Sans', ui-sans-serif, system-ui, -apple-system, 'Segoe UI', sans-serif"
FONT_DISPLAY = "'Outfit', 'DM Sans', ui-sans-serif, system-ui, sans-serif"
FONT_MONO = "'JetBrains Mono', ui-monospace, SFMono-Regular, Menlo, monospace"
PLOTLY_FONT = "DM Sans, ui-sans-serif, system-ui, sans-serif"
PLOTLY_TITLE_FONT = "Outfit, DM Sans, ui-sans-serif, sans-serif"

MONTH_NAMES = {
    1: "enero",
    2: "febrero",
    3: "marzo",
    4: "abril",
    5: "mayo",
    6: "junio",
    7: "julio",
    8: "agosto",
    9: "septiembre",
    10: "octubre",
    11: "noviembre",
    12: "diciembre",
}
MONTH_SHORT = {
    1: "ene",
    2: "feb",
    3: "mar",
    4: "abr",
    5: "may",
    6: "jun",
    7: "jul",
    8: "ago",
    9: "sep",
    10: "oct",
    11: "nov",
    12: "dic",
}

QUERY_NAMES = {"demand": "Demanda", "net_flow": "Flujo neto", "od_matrix": "Matriz OD"}
ENGINE_NAMES = {"spark": "Spark", "duckdb": "DuckDB"}
QUERY_ORDER = {"demand": 0, "net_flow": 1, "od_matrix": 2}
ENGINE_ORDER = {"spark": 0, "duckdb": 1}

CHART_CONFIG = {
    "displaylogo": False,
    "responsive": True,
    "displayModeBar": "hover",
    "modeBarButtonsToRemove": ["lasso2d", "select2d", "autoScale2d"],
    "toImageButtonOptions": {
        "format": "png",
        "filename": "citibike-dashboard",
        "scale": 2,
    },
}


# ---------------------------------------------------------------------------
# Utilidades
# ---------------------------------------------------------------------------


def iter_csv(path: Path):
    with path.open(newline="", encoding="utf-8") as handle:
        yield from csv.DictReader(handle)


def read_csv(path: Path) -> list[dict[str, str]]:
    return list(iter_csv(path))


def as_int(value: str | int | float | None, default: int = 0) -> int:
    try:
        return int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return default


def as_float(value: str | int | float | None, default: float = 0.0) -> float:
    try:
        return float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return default


def esc(value: object) -> str:
    return html_lib.escape(str(value), quote=True)


def fmt_int(value: int | float | str) -> str:
    return f"{int(round(float(value))):,}".replace(",", "\u00a0")


def fmt_signed_int(value: int | float) -> str:
    number = int(round(value))
    sign = "+" if number > 0 else "−" if number < 0 else ""
    return f"{sign}{fmt_int(abs(number))}"


def fmt_compact_signed(value: int | float) -> str:
    number = int(round(value))
    magnitude = abs(number)
    if magnitude >= 1_000_000:
        text = f"{magnitude / 1_000_000:.1f}M"
    elif magnitude >= 10_000:
        text = f"{magnitude / 1_000:.0f}k"
    elif magnitude >= 1_000:
        text = f"{magnitude / 1_000:.1f}k"
    else:
        text = str(magnitude)
    sign = "+" if number > 0 else "−" if number < 0 else ""
    return f"{sign}{text}"


def _minus(text: str) -> str:
    return text.replace("-", "−", 1) if text.startswith("-") else text


def fmt_pct(value: float, digits: int = 1, signed: bool = False) -> str:
    template = f"{{:+.{digits}%}}" if signed else f"{{:.{digits}%}}"
    return _minus(template.format(value)).replace("%", "\u00a0%")


def fmt_mb(value_mb: float, digits: int = 1) -> str:
    if abs(value_mb) < 0.01:
        return "< 0.01 MB"
    return _minus(f"{value_mb:,.{digits}f} MB".replace(",", "\u00a0"))


def fmt_seconds(value: float, digits: int = 1) -> str:
    return _minus(f"{value:,.{digits}f} s".replace(",", "\u00a0"))


def month_label(month: str) -> str:
    year, number = month.split("-")
    return f"{MONTH_NAMES[int(number)].capitalize()} {year}"


def month_short(month: str) -> str:
    year, number = month.split("-")
    return MONTH_SHORT[int(number)]


def month_short_cap(month: str) -> str:
    return month_short(month).capitalize()


def month_days(month: str) -> int:
    year, number = (int(part) for part in month.split("-"))
    return calendar.monthrange(year, number)[1]


def join_es(items: list[str]) -> str:
    if not items:
        return ""
    if len(items) == 1:
        return items[0]
    return ", ".join(items[:-1]) + " y " + items[-1]


def cluster_color(cluster_id: int) -> str:
    return CLUSTER_STYLE.get(cluster_id, {}).get(
        "color", FALLBACK_COLORS[cluster_id % len(FALLBACK_COLORS)]
    )


def cluster_symbol(cluster_id: int) -> str:
    return CLUSTER_STYLE.get(cluster_id, {}).get("symbol", "circle")


def cluster_short(cluster_id: int) -> str:
    return CLUSTER_STYLE.get(cluster_id, {}).get("short", f"C{cluster_id}")


def encode_fonts() -> str:
    """Devuelve el CSS con las tres fuentes variables embebidas en base64."""
    blocks = []
    for family, (filename, weight_range) in FONT_FILES.items():
        path = FONT_DIR / filename
        if not path.is_file():
            raise SystemExit(
                f"Falta la fuente {path}. Debe estar versionada en dashboard/fonts/."
            )
        payload = base64.b64encode(path.read_bytes()).decode("ascii")
        blocks.append(
            "@font-face {"
            f"font-family:'{family}';"
            f"src:url(data:font/woff2;base64,{payload}) format('woff2');"
            f"font-weight:{weight_range};font-style:normal;font-display:swap;"
            "}"
        )
    return "\n".join(blocks)


# ---------------------------------------------------------------------------
# Carga de datos
# ---------------------------------------------------------------------------


def load_quality(path: Path) -> dict:
    rows: dict[str, dict[str, str]] = {}
    for row in iter_csv(path):
        raw_month = row["month"].strip()
        if len(raw_month) != 6 or not raw_month.isdigit():
            raise SystemExit(f"Mes de calidad inválido en {path}: {raw_month!r}")
        iso = f"{raw_month[:4]}-{raw_month[4:]}"
        rows[iso] = row
    if not rows:
        raise SystemExit(f"No hay filas en {path}")

    months = sorted(rows)
    parquet_bytes = sum(as_int(row.get("parquet_bytes")) for row in rows.values())
    totals = {
        "raw_rows": sum(as_int(row["raw_rows"]) for row in rows.values()),
        "clean_rows": sum(as_int(row["clean_rows"]) for row in rows.values()),
        "discarded_rows": sum(as_int(row["discarded_rows"]) for row in rows.values()),
        "parquet_mb": (
            parquet_bytes / MIB
            if parquet_bytes
            else sum(as_float(row["parquet_mb"]) for row in rows.values())
        ),
        "parquet_files": sum(as_int(row["parquet_files"]) for row in rows.values()),
        "total_sec": sum(as_float(row["total_sec"]) for row in rows.values()),
    }
    totals["discarded_pct"] = (
        totals["discarded_rows"] / totals["raw_rows"] if totals["raw_rows"] else 0.0
    )
    totals["clean_pct"] = (
        totals["clean_rows"] / totals["raw_rows"] if totals["raw_rows"] else 0.0
    )
    return {"rows": rows, "months": months, "totals": totals}


def load_final_stations(results_dir: Path) -> list[dict]:
    stations: list[dict] = []
    seen: set[str] = set()
    for row in iter_csv(results_dir / "station_clusters.csv"):
        station_id = row["station_id"].strip()
        if not station_id:
            continue
        if station_id in seen:
            raise SystemExit(f"station_id duplicado en station_clusters.csv: {station_id}")
        seen.add(station_id)
        stations.append(
            {
                "station_id": station_id,
                "station_name": row["station_name"],
                "months_active": as_int(row["months_active"]),
                "lat": as_float(row["lat"]),
                "lng": as_float(row["lng"]),
                "departures_mean": as_float(row["departures"]),
                "arrivals_mean": as_float(row["arrivals"]),
                "net_flow_mean": as_float(row["net_flow"]),
                "net_flow_ratio": as_float(row["net_flow_ratio"]),
                "cluster": as_int(row["cluster"]),
                "cluster_label": row["cluster_label"],
                "recommendation": row["recommendation"],
                "pc1": as_float(row["pc1"]),
                "pc2": as_float(row["pc2"]),
            }
        )
    if not stations:
        raise SystemExit("No hay estaciones en station_clusters.csv")
    return stations


def load_profiles(results_dir: Path) -> dict[int, dict]:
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
            "lat_mean": as_float(row["lat_mean"]),
            "lng_mean": as_float(row["lng_mean"]),
            "recommendation": row["recommendation"],
        }
    if not profiles:
        raise SystemExit("No hay perfiles en cluster_profile.csv")
    return profiles


def load_stability(results_dir: Path) -> dict:
    rows: list[dict] = []
    for row in iter_csv(results_dir / "clustering_stability.csv"):
        rows.append(
            {
                "month": row["month"],
                "stations_month": as_int(row["stations_month"]),
                "silhouette": as_float(row["silhouette_final_k"]),
                "best_k": as_int(row["best_k_month"]) if row["best_k_month"] else None,
                "best_silhouette": as_float(row["best_silhouette_month"]),
                "ari": as_float(row["ari_final_vs_month"]),
                "deficit_stations_month": as_int(row["deficit_stations_month"]),
                "deficit_clusters_month": row["deficit_clusters_month"].strip(),
                "deficit_recall": as_float(row["deficit_recall"]),
                "station_deficit_stations_month": as_int(
                    row["station_deficit_stations_month"]
                ),
                "station_deficit_persistence": as_float(
                    row["station_deficit_persistence"]
                ),
                "station_deficit_recall": as_float(row["station_deficit_recall"]),
            }
        )
    rows.sort(key=lambda row: row["month"])
    if not rows:
        raise SystemExit("No hay filas en clustering_stability.csv")

    persistence_rows = [
        row
        for row in iter_csv(results_dir / "cluster_persistence.csv")
        if row["is_deficit_final"].strip() == "1"
    ]
    months_in_deficit = [as_int(row["months_station_deficit"]) for row in persistence_rows]
    share_in_deficit = [as_float(row["station_deficit_share"]) for row in persistence_rows]
    histogram = {months: 0 for months in range(0, 7)}
    for months in months_in_deficit:
        histogram[min(6, max(0, months))] += 1

    summary = {
        "ari_mean": statistics.fmean(row["ari"] for row in rows),
        "persistence_mean": statistics.fmean(
            row["station_deficit_persistence"] for row in rows
        ),
        "deficit_total": len(persistence_rows),
        "ge3": sum(months >= 3 for months in months_in_deficit),
        "six": sum(months == 6 for months in months_in_deficit),
        "half_active": sum(share >= 0.5 for share in share_in_deficit),
        "all_active": sum(share >= 0.999999 for share in share_in_deficit),
        "share_mean": statistics.fmean(share_in_deficit) if share_in_deficit else 0.0,
        "share_median": statistics.median(share_in_deficit) if share_in_deficit else 0.0,
        "histogram": histogram,
    }
    return {"rows": rows, "summary": summary}


def load_monthly_info(months_dir: Path, months: list[str]) -> dict[str, dict]:
    info: dict[str, dict] = {}
    for month in months:
        month_dir = months_dir / month
        metrics_path = month_dir / "clustering_metrics.csv"
        profile_path = month_dir / "cluster_profile.csv"
        pca_path = month_dir / "clustering_pca.csv"
        perf_path = month_dir / "perf" / "clustering.csv"
        item: dict = {
            "stations": 0,
            "silhouette": None,
            "best_k": None,
            "best_silhouette": None,
            "pca2": None,
            "seconds_total": None,
            "java_rss": None,
        }
        if profile_path.is_file():
            item["stations"] = sum(
                as_int(row["stations"]) for row in iter_csv(profile_path)
            )
        if metrics_path.is_file():
            metrics = read_csv(metrics_path)
            chosen = next(
                (row for row in metrics if row["chosen"].strip().lower() == "true"),
                None,
            )
            if chosen is None:
                chosen = next((row for row in metrics if as_int(row["k"]) == 6), None)
            if chosen is not None:
                item["silhouette"] = as_float(chosen["silhouette"])
            if metrics:
                best = max(metrics, key=lambda row: as_float(row["silhouette"]))
                item["best_k"] = as_int(best["k"])
                item["best_silhouette"] = as_float(best["silhouette"])
        if pca_path.is_file():
            pca = read_csv(pca_path)
            if len(pca) >= 2:
                item["pca2"] = as_float(pca[1]["cumulative_ratio"])
        if perf_path.is_file():
            perf = read_csv(perf_path)
            if perf:
                item["seconds_total"] = as_float(perf[-1].get("seconds_total"))
                item["java_rss"] = as_float(perf[-1].get("java_peak_rss_mb"))
        info[month] = item
    return info


def load_net_flow(
    results_dir: Path,
    final_map: dict[str, int],
    final_names: dict[str, str],
    clusters: list[int],
    months: list[str],
) -> dict:
    rows_by_month: dict[str, list[dict]] = {month: [] for month in months}
    semester_by_station: dict[str, dict] = defaultdict(
        lambda: {"departures": 0, "arrivals": 0, "net_flow": 0}
    )
    cluster_month: dict[str, dict[int, dict]] = {
        month: {
            cluster: {
                "departures": 0,
                "arrivals": 0,
                "net_flow": 0,
                "stations": set(),
            }
            for cluster in clusters
        }
        for month in months
    }
    active_by_month: dict[str, set[str]] = {month: set() for month in months}
    month_totals: dict[str, dict] = {
        month: {"departures": 0, "arrivals": 0, "net_flow": 0} for month in months
    }

    for row in iter_csv(results_dir / "net_flow_station.csv"):
        month = row["month"]
        if month not in rows_by_month:
            continue
        station_id = row["station_id"].strip()
        departures = as_int(row["departures"])
        arrivals = as_int(row["arrivals"])
        net_flow = as_int(row["net_flow"])
        total_trips = as_int(row["total_trips"])
        ratio = as_float(row["net_flow_ratio"])
        month_totals[month]["departures"] += departures
        month_totals[month]["arrivals"] += arrivals
        month_totals[month]["net_flow"] += net_flow
        if not station_id:
            continue
        active_by_month[month].add(station_id)
        semester_by_station[station_id]["departures"] += departures
        semester_by_station[station_id]["arrivals"] += arrivals
        semester_by_station[station_id]["net_flow"] += net_flow
        rows_by_month[month].append(
            {
                "station_id": station_id,
                "station_name": row["station_name"],
                "departures": departures,
                "arrivals": arrivals,
                "net_flow": net_flow,
                "total_trips": total_trips,
                "net_flow_ratio": ratio,
            }
        )
        cluster = final_map.get(station_id)
        if cluster is None:
            continue
        aggregate = cluster_month[month][cluster]
        aggregate["departures"] += departures
        aggregate["arrivals"] += arrivals
        aggregate["net_flow"] += net_flow
        aggregate["stations"].add(station_id)

    for month in months:
        if month_totals[month]["net_flow"] != 0:
            raise SystemExit(
                f"El flujo neto de {month} no suma 0: {month_totals[month]['net_flow']}"
            )

    def top_net(rows: list[dict]) -> dict:
        usable = [row for row in rows if row["station_id"]]
        negatives = sorted(
            (row for row in usable if row["net_flow"] < 0),
            key=lambda row: row["net_flow"],
        )[:6]
        positives = sorted(
            (row for row in usable if row["net_flow"] > 0),
            key=lambda row: row["net_flow"],
            reverse=True,
        )[:6]
        positives = sorted(positives, key=lambda row: row["net_flow"])
        selected = negatives + positives
        values = [row["net_flow"] for row in selected]
        if values:
            low, high = min(values), max(values)
            span = high - low if high > low else 1
            axis_range = [low - span * 0.18, high + span * 0.18]
        else:
            axis_range = [-1, 1]
        return {
            "x": values,
            "y": [row["station_name"] for row in selected],
            "text": [fmt_compact_signed(row["net_flow"]) for row in selected],
            "colors": [
                BRAND["err"] if row["net_flow"] < 0 else BRAND["muted"]
                for row in selected
            ],
            "customdata": [
                [
                    row["station_id"],
                    fmt_int(row["departures"]),
                    fmt_int(row["arrivals"]),
                ]
                for row in selected
            ],
            "ids": [row["station_id"] for row in selected],
            "values": values,
            "range": axis_range,
        }

    semester_rows = []
    for station_id, aggregate in semester_by_station.items():
        semester_rows.append(
            {
                "station_id": station_id,
                "station_name": final_names.get(station_id, station_id),
                "departures": aggregate["departures"],
                "arrivals": aggregate["arrivals"],
                "net_flow": aggregate["net_flow"],
                "total_trips": aggregate["departures"] + aggregate["arrivals"],
                "net_flow_ratio": (
                    aggregate["net_flow"]
                    / (aggregate["departures"] + aggregate["arrivals"])
                    if aggregate["departures"] + aggregate["arrivals"]
                    else 0.0
                ),
            }
        )

    top = {"all": top_net(semester_rows)}
    for month in months:
        top[month] = top_net(rows_by_month[month])

    semester_active = set().union(*active_by_month.values()) if active_by_month else set()
    return {
        "rows_by_month": rows_by_month,
        "semester_by_station": dict(semester_by_station),
        "cluster_month": cluster_month,
        "active_by_month": active_by_month,
        "semester_active": semester_active,
        "month_totals": month_totals,
        "top": top,
    }


def top_departures(
    station_totals: dict[str, int],
    names: dict[str, str],
    final_names: dict[str, str],
    count: int = 12,
) -> dict:
    rows = []
    for station_id, departures in station_totals.items():
        if departures <= 0:
            continue
        rows.append(
            {
                "station_id": station_id,
                "station_name": final_names.get(station_id)
                or names.get(station_id)
                or station_id,
                "departures": departures,
            }
        )
    rows.sort(key=lambda row: row["departures"], reverse=True)
    selected = rows[:count]
    selected.reverse()  # Plotly dibuja el primer elemento abajo; el top queda arriba.
    colors = [BRAND["mid"]] * len(selected)
    if colors:
        colors[-1] = BRAND["fg"]
    max_value = max((row["departures"] for row in selected), default=1)
    return {
        "x": [row["departures"] for row in selected],
        "y": [row["station_name"] for row in selected],
        "text": [fmt_int(row["departures"]) for row in selected],
        "colors": colors,
        "customdata": [[row["station_id"]] for row in selected],
        "ids": [row["station_id"] for row in selected],
        "values": [row["departures"] for row in selected],
        "range": [0, max_value * 1.12],
    }


def load_demand(
    results_dir: Path,
    final_map: dict[str, int],
    final_names: dict[str, str],
    clusters: list[int],
    months: list[str],
    quality: dict,
) -> dict:
    """Una sola pasada sobre el CSV de demanda para construir todos los cortes.

    El CSV raíz tiene una columna ``month``; no hace falta releer los CSV
    mensuales grandes. Se agrega a matrices día x hora y mes x hora en memoria.
    """
    started = time.perf_counter()
    month_total: dict[str, int] = {month: 0 for month in months}
    month_day_hour: dict[str, dict[tuple[int, int], int]] = {
        month: defaultdict(int) for month in months
    }
    month_hour: dict[str, dict[int, int]] = {
        month: defaultdict(int) for month in months
    }
    month_station: dict[str, dict[str, int]] = {
        month: defaultdict(int) for month in months
    }
    semester_station: dict[str, int] = defaultdict(int)
    cluster_month_day_hour: dict[str, dict[int, dict[tuple[int, int], int]]] = {
        month: {cluster: defaultdict(int) for cluster in clusters} for month in months
    }
    cluster_month_hour: dict[str, dict[int, dict[int, int]]] = {
        month: {cluster: defaultdict(int) for cluster in clusters} for month in months
    }
    names: dict[str, str] = {}

    path = results_dir / "demand_station_hour.csv"
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.reader(handle)
        header = next(reader)
        index = {name: position for position, name in enumerate(header)}
        required = {
            "month",
            "day",
            "hour",
            "station_id",
            "station_name",
            "departures",
        }
        missing = required - set(index)
        if missing:
            raise SystemExit(f"Faltan columnas en {path}: {sorted(missing)}")
        idx_month = index["month"]
        idx_day = index["day"]
        idx_hour = index["hour"]
        idx_station = index["station_id"]
        idx_name = index["station_name"]
        idx_departures = index["departures"]

        for row in reader:
            month = row[idx_month]
            if month not in month_total:
                continue
            departures = int(row[idx_departures])
            if departures < 0:
                raise SystemExit(f"Salidas negativas en {path}: {departures}")
            day = int(row[idx_day][-2:])
            hour = int(row[idx_hour])
            station_id = row[idx_station].strip()
            month_total[month] += departures
            month_day_hour[month][(day, hour)] += departures
            month_hour[month][hour] += departures
            if not station_id:
                continue
            month_station[month][station_id] += departures
            semester_station[station_id] += departures
            if station_id not in names and row[idx_name]:
                names[station_id] = row[idx_name]
            cluster = final_map.get(station_id)
            if cluster is None:
                continue
            cluster_month_day_hour[month][cluster][(day, hour)] += departures
            cluster_month_hour[month][cluster][hour] += departures

    elapsed = time.perf_counter() - started
    total = sum(month_total.values())
    for month in months:
        expected = as_int(quality["rows"][month]["clean_rows"])
        if month_total[month] != expected:
            raise SystemExit(
                f"Las salidas de {month} ({month_total[month]:,}) no coinciden con "
                f"clean_rows ({expected:,})."
            )
    if total != quality["totals"]["clean_rows"]:
        raise SystemExit(
            f"El total de salidas ({total:,}) no coincide con clean_rows "
            f"({quality['totals']['clean_rows']:,})."
        )

    def matrix_from_counter(counter: dict[tuple[int, int], int], days: list[int]) -> list[list[int]]:
        return [[counter.get((day, hour), 0) for hour in range(24)] for day in days]

    def zmax(matrix: list[list[int]]) -> int:
        return max((max(row) for row in matrix), default=0) or 1

    month_rows = [month_short_cap(month) for month in months]
    semester_z = {
        "all": [
            [month_hour[month].get(hour, 0) for hour in range(24)]
            for month in months
        ]
    }
    for cluster in clusters:
        semester_z[str(cluster)] = [
            [cluster_month_hour[month][cluster].get(hour, 0) for hour in range(24)]
            for month in months
        ]

    states: dict[str, dict] = {
        "all": {
            "rows": month_rows,
            "row_title": "Mes",
            "caption": "Cada fila es un mes del semestre.",
            "hovertemplate": "Mes %{y} · %{x}:00<br>%{z:,} salidas<extra></extra>",
            "z": semester_z,
            "zmax": {key: zmax(matrix) for key, matrix in semester_z.items()},
        }
    }

    for month in months:
        days = list(range(1, month_days(month) + 1))
        z = {
            "all": matrix_from_counter(month_day_hour[month], days),
        }
        for cluster in clusters:
            z[str(cluster)] = matrix_from_counter(
                cluster_month_day_hour[month][cluster], days
            )
        states[month] = {
            "rows": [str(day) for day in days],
            "row_title": "Día del mes",
            "caption": f"Cada fila es un día de {month_label(month).lower()}.",
            "hovertemplate": "Día %{y} · %{x}:00<br>%{z:,} salidas<extra></extra>",
            "z": z,
            "zmax": {key: zmax(matrix) for key, matrix in z.items()},
        }

    peak_hours: dict[str, list[int]] = {}
    semester_hour_totals = [
        sum(month_hour[month].get(hour, 0) for month in months) for hour in range(24)
    ]
    peak_hours["all"] = [
        hour
        for hour, _ in sorted(
            enumerate(semester_hour_totals), key=lambda item: item[1], reverse=True
        )[:4]
    ]
    for month in months:
        peak_hours[month] = [
            hour
            for hour, _ in sorted(
                month_hour[month].items(), key=lambda item: item[1], reverse=True
            )[:3]
        ]

    top = {
        "all": {
            "departures": top_departures(
                semester_station, names, final_names
            )
        }
    }
    for month in months:
        top[month] = {
            "departures": top_departures(
                month_station[month], names, final_names
            )
        }

    return {
        "states": states,
        "top": top,
        "peak_hours": peak_hours,
        "month_station": {month: dict(values) for month, values in month_station.items()},
        "semester_station": dict(semester_station),
        "month_totals": month_total,
        "total": total,
        "elapsed": elapsed,
        "names": names,
    }


def load_perf(results_dir: Path) -> list[dict]:
    rows = []
    for row in iter_csv(results_dir / "perf" / "initial.csv"):
        rows.append(
            {
                "engine": row["engine"],
                "query": row["query"],
                "seconds": as_float(row["seconds"]),
                "input_rows": as_int(row["input_rows"]),
                "input_mb": as_float(row["input_mb"]),
                "output_rows": as_int(row["output_rows"]),
                "output_mb": as_float(row["output_mb"]),
                "result_partitions": as_int(row["result_partitions"]),
                "shuffle_partitions_config": as_int(row["shuffle_partitions_config"]),
                "shuffle_exchanges": as_int(row["shuffle_exchanges"]),
                "shuffle_bytes_written": as_int(row["shuffle_bytes_written"]),
                "java_peak_rss_mb": as_float(row["java_peak_rss_mb"]),
                "python_peak_rss_mb": as_float(row["python_peak_rss_mb"]),
                "spark_peak_execution_mb": as_float(row["spark_peak_execution_mb"]),
                "checksum_match": row["checksum_match"].strip().lower() == "true",
            }
        )
    rows.sort(
        key=lambda row: (
            QUERY_ORDER.get(row["query"], 9),
            ENGINE_ORDER.get(row["engine"], 9),
        )
    )
    return rows


def load_clustering(results_dir: Path) -> dict:
    metrics = []
    for row in iter_csv(results_dir / "clustering_metrics.csv"):
        metrics.append(
            {
                "k": as_int(row["k"]),
                "sse": as_float(row["sse"]),
                "silhouette": as_float(row["silhouette"]),
                "is_elbow": row["is_elbow"].strip().lower() == "true",
                "is_best_silhouette": row["is_best_silhouette"].strip().lower()
                == "true",
                "chosen": row["chosen"].strip().lower() == "true",
            }
        )
    metrics.sort(key=lambda row: row["k"])
    pca = []
    for row in iter_csv(results_dir / "clustering_pca.csv"):
        pca.append(
            {
                "component": as_int(row["component"]),
                "variance_ratio": as_float(row["variance_ratio"]),
                "cumulative_ratio": as_float(row["cumulative_ratio"]),
            }
        )
    pca.sort(key=lambda row: row["component"])
    perf_rows = read_csv(results_dir / "perf" / "clustering.csv")
    perf = perf_rows[-1] if perf_rows else {}
    chosen = next((row for row in metrics if row["chosen"]), metrics[0])
    best = max(metrics, key=lambda row: row["silhouette"])
    elbow = next((row for row in metrics if row["is_elbow"]), None)
    return {
        "metrics": metrics,
        "pca": pca,
        "perf": perf,
        "chosen": chosen,
        "best": best,
        "elbow": elbow,
    }


def load_experiments(results_dir: Path) -> dict:
    path = results_dir / "perf" / "experiments.csv"
    if not path.is_file():
        return {"groups": [], "aqe": None}
    rows = read_csv(path)

    def median_seconds(experiment: str, variant: str, month: str | None = None) -> float | None:
        values = [
            as_float(row["seconds"])
            for row in rows
            if row["experiment"] == experiment
            and row["variant"] == variant
            and (month is None or row["month"] == month)
        ]
        return statistics.median(values) if values else None

    def median_bytes(
        experiment: str,
        variant: str,
        field: str,
        month: str | None = None,
    ) -> float | None:
        values = [
            as_float(row[field])
            for row in rows
            if row["experiment"] == experiment
            and row["variant"] == variant
            and (month is None or row["month"] == month)
        ]
        return statistics.median(values) if values else None

    groups: list[dict] = []

    def add_group(
        name: str,
        reference: str,
        best: str,
        reference_seconds: float | None,
        best_seconds: float | None,
        reference_bytes: float | None,
        best_bytes: float | None,
        byte_label: str,
        note: str,
    ) -> None:
        if reference_seconds is None or best_seconds is None:
            return
        gain = reference_seconds / best_seconds if best_seconds else None
        byte_gain = (
            reference_bytes / best_bytes
            if reference_bytes and best_bytes and best_bytes >= MIB
            else None
        )
        groups.append(
            {
                "name": name,
                "reference": reference,
                "best": best,
                "reference_seconds": reference_seconds,
                "best_seconds": best_seconds,
                "gain": gain,
                "reference_bytes": reference_bytes,
                "best_bytes": best_bytes,
                "byte_gain": byte_gain,
                "byte_label": byte_label,
                "note": note,
            }
        )

    add_group(
        "CSV → Parquet",
        "CSV crudo, 6 meses",
        "Parquet limpio, 6 meses",
        median_seconds("csv_parquet", "csv", "all"),
        median_seconds("csv_parquet", "parquet", "all"),
        median_bytes("csv_parquet", "csv", "input_bytes_read", "all"),
        median_bytes("csv_parquet", "parquet", "input_bytes_read", "all"),
        "leídos",
        "Flujo neto; el CSV crudo tiene 0.29 % más filas porque no pasa por la limpieza.",
    )
    add_group(
        "Poda por partición",
        "Sin filtro, 6 particiones",
        "start_month = 2024-01",
        median_seconds("partition_pruning", "all_partitions", "all"),
        median_seconds("partition_pruning", "filter_start_month", "2024-01"),
        median_bytes("partition_pruning", "all_partitions", "input_bytes_read", "all"),
        median_bytes("partition_pruning", "filter_start_month", "input_bytes_read", "2024-01"),
        "leídos",
        "La poda por started_at solo usa row groups; no elimina particiones.",
    )
    add_group(
        "Poda de columnas",
        "13 columnas",
        "1 columna",
        median_seconds("column_pruning", "all_columns", "all"),
        median_seconds("column_pruning", "one_column", "all"),
        median_bytes("column_pruning", "all_columns", "input_bytes_read", "all"),
        median_bytes("column_pruning", "one_column", "input_bytes_read", "all"),
        "leídos",
        "Mediana de 3 repeticiones; la consulta de control agrega una columna.",
    )
    add_group(
        "Broadcast join",
        "SortMergeJoin",
        "BroadcastHashJoin",
        median_seconds("broadcast_join", "sort_merge", "all"),
        median_seconds("broadcast_join", "broadcast", "all"),
        median_bytes("broadcast_join", "sort_merge", "shuffle_bytes_written", "all"),
        median_bytes("broadcast_join", "broadcast", "shuffle_bytes_written", "all"),
        "shuffle",
        "Dimensión de 2 242 estaciones; se evita el shuffle del lado grande.",
    )
    add_group(
        "AQE on + 16",
        "AQE off + 16",
        "AQE on + 16",
        median_seconds("aqe_shuffle", "aqe_off_sp16_all", "all"),
        median_seconds("aqe_shuffle", "aqe_on_sp16_all", "all"),
        median_bytes("aqe_shuffle", "aqe_off_sp16_all", "shuffle_bytes_written", "all"),
        median_bytes("aqe_shuffle", "aqe_on_sp16_all", "shuffle_bytes_written", "all"),
        "shuffle",
        "El tiempo es similar; AQE reduce particiones de salida y peak execution.",
    )

    aqe_rows = [
        row
        for row in rows
        if row["experiment"] == "aqe_shuffle" and row["month"] == "all"
    ]
    aqe = None
    if aqe_rows:
        off = next(
            (row for row in aqe_rows if row["variant"] == "aqe_off_sp16_all"), None
        )
        on = next(
            (row for row in aqe_rows if row["variant"] == "aqe_on_sp16_all"), None
        )
        if off and on:
            aqe = {
                "off_seconds": statistics.median(
                    as_float(row["seconds"])
                    for row in aqe_rows
                    if row["variant"] == "aqe_off_sp16_all"
                ),
                "on_seconds": statistics.median(
                    as_float(row["seconds"])
                    for row in aqe_rows
                    if row["variant"] == "aqe_on_sp16_all"
                ),
                "off_partitions": as_int(off["result_partitions"]),
                "on_partitions": as_int(on["result_partitions"]),
                "off_peak": as_float(off["spark_peak_execution_mb"]),
                "on_peak": as_float(on["spark_peak_execution_mb"]),
            }
    return {"groups": groups, "aqe": aqe, "count": len(rows)}


# ---------------------------------------------------------------------------
# Datos derivados para el dashboard
# ---------------------------------------------------------------------------


def build_trend(quality: dict) -> dict:
    months = quality["months"]
    values = [as_int(quality["rows"][month]["clean_rows"]) for month in months]
    labels = [month_short_cap(month) for month in months]
    days = [month_days(month) for month in months]
    total = sum(values)
    average = total / len(values) if values else 0.0
    max_index = max(range(len(values)), key=lambda index: values[index]) if values else 0
    base_colors = [BRAND["soft"]] * len(values)
    if base_colors:
        base_colors[max_index] = BRAND["mid"]
    colors = {"all": base_colors}
    for index, month in enumerate(months):
        colors[month] = [
            BRAND["red_action"] if other == month else BRAND["pale"]
            for other in months
        ]
    return {
        "months": months,
        "labels": labels,
        "values": values,
        "text": [fmt_int(value) for value in values],
        "daily": [value / day_count if day_count else 0.0 for value, day_count in zip(values, days)],
        "share": [value / total if total else 0.0 for value in values],
        "average": average,
        "max_index": max_index,
        "colors": colors,
    }


def build_stability_data(stability: dict) -> dict:
    months = [row["month"] for row in stability["rows"]]
    ari = [row["ari"] for row in stability["rows"]]
    persistence = [row["station_deficit_persistence"] for row in stability["rows"]]
    colors = {
        "all": {
            "ari": [BRAND["mid"]] * len(months),
            "persistence": [BRAND["soft"]] * len(months),
        }
    }
    for month in months:
        colors[month] = {
            "ari": [
                BRAND["red_action"] if other == month else BRAND["pale"]
                for other in months
            ],
            "persistence": [
                BRAND["red_action"] if other == month else BRAND["pale"]
                for other in months
            ],
        }
    return {
        "months": months,
        "labels": [month_short_cap(month) for month in months],
        "ari": ari,
        "persistence": persistence,
        "ari_mean": stability["summary"]["ari_mean"],
        "persistence_mean": stability["summary"]["persistence_mean"],
        "colors": colors,
    }


def build_map_data(
    stations: list[dict],
    demand: dict,
    net_flow: dict,
    final_map: dict[str, int],
    clusters: list[int],
    months: list[str],
) -> dict:
    by_cluster: dict[int, list[dict]] = defaultdict(list)
    for station in stations:
        by_cluster[station["cluster"]].append(station)
    for cluster in clusters:
        by_cluster[cluster].sort(key=lambda station: station["station_id"])

    trace_indices = []
    traces = []
    for index, cluster in enumerate(clusters):
        points = by_cluster[cluster]
        trace_indices.append(index)
        traces.append(
            {
                "cluster": cluster,
                "x": [point["lng"] for point in points],
                "y": [point["lat"] for point in points],
                "text": [point["station_name"] for point in points],
                "ids": [point["station_id"] for point in points],
                "name": f"{cluster_short(cluster)} · {len(points)} est.",
            }
        )

    def state_payload(state: str) -> dict:
        if state == "all":
            departures_by_station = demand["semester_station"]
            net_by_station = net_flow["semester_by_station"]
            max_departures = max(
                (departures_by_station.get(station["station_id"], 0) for station in stations),
                default=0,
            ) or 1
            hovertemplate = (
                "<b>%{text}</b><br>"
                "ID %{customdata[0]}<br>"
                "Salidas del semestre %{customdata[1]:,}<br>"
                "Flujo neto %{customdata[2]:+,} (%{customdata[3]:+.2%})"
                "<extra></extra>"
            )
            note = "Tamaño: salidas del semestre · color: clúster final"
        else:
            departures_by_station = demand["month_station"][state]
            net_by_station = {
                row["station_id"]: row for row in net_flow["rows_by_month"][state]
            }
            max_departures = max(
                (departures_by_station.get(station["station_id"], 0) for station in stations),
                default=0,
            ) or 1
            hovertemplate = (
                "<b>%{text}</b><br>"
                "ID %{customdata[0]}<br>"
                "Salidas del mes %{customdata[1]:,}<br>"
                "Flujo neto %{customdata[2]:+,} (%{customdata[3]:+.2%})"
                "<extra></extra>"
            )
            note = f"Tamaño: salidas de {month_label(state).lower()} · color: clúster final"

        sizes: list[list[float]] = []
        customdata: list[list[list]] = []
        opacities: list[list[float]] = []
        for cluster in clusters:
            points = by_cluster[cluster]
            cluster_sizes = []
            cluster_customdata = []
            cluster_opacities = []
            for point in points:
                station_id = point["station_id"]
                departures = int(departures_by_station.get(station_id, 0))
                if state == "all":
                    net_row = net_by_station.get(station_id)
                    net_flow_value = int(net_row["net_flow"]) if net_row else 0
                    ratio = point["net_flow_ratio"]
                else:
                    net_row = net_by_station.get(station_id)
                    net_flow_value = int(net_row["net_flow"]) if net_row else 0
                    ratio = as_float(net_row["net_flow_ratio"]) if net_row else 0.0
                size = 3.5 + 18.5 * math.sqrt(departures / max_departures) if departures else 3.5
                active = departures > 0 or net_flow_value != 0
                cluster_sizes.append(round(size, 1))
                cluster_customdata.append(
                    [station_id, departures, net_flow_value, round(ratio, 6)]
                )
                cluster_opacities.append(0.88 if active else 0.16)
            sizes.append(cluster_sizes)
            customdata.append(cluster_customdata)
            opacities.append(cluster_opacities)
        return {
            "sizes": sizes,
            "customdata": customdata,
            "opacity": opacities,
            "hovertemplate": hovertemplate,
            "note": note,
        }

    states = {"all": state_payload("all")}
    for month in months:
        states[month] = state_payload(month)
    return {"traces": traces, "traceIndices": trace_indices, "states": states}


def build_cluster_month_data(
    profiles: dict[int, dict],
    net_flow: dict,
    months: list[str],
) -> dict[str, list[dict]]:
    result: dict[str, list[dict]] = {}
    for month in months:
        cards = []
        for cluster in sorted(profiles):
            aggregate = net_flow["cluster_month"][month][cluster]
            total = aggregate["departures"] + aggregate["arrivals"]
            ratio = aggregate["net_flow"] / total if total else 0.0
            profile = profiles[cluster]
            cards.append(
                {
                    "cluster": cluster,
                    "label": profile["label"],
                    "stations": len(aggregate["stations"]),
                    "stations_final": profile["stations"],
                    "departures": aggregate["departures"],
                    "arrivals": aggregate["arrivals"],
                    "net_flow": aggregate["net_flow"],
                    "net_flow_ratio": ratio,
                    "metric_label": "estaciones activas",
                    "metric_value": fmt_int(len(aggregate["stations"])),
                    "metric_note": f"de {fmt_int(profile['stations'])} finales",
                    "recommendation": profile["recommendation"],
                    "is_deficit": profile["net_flow_ratio"] <= -0.02,
                }
            )
        result[month] = cards
    result["all"] = [
        {
            "cluster": cluster,
            "label": profile["label"],
            "stations": profile["stations"],
            "stations_final": profile["stations"],
            "departures": profile["departures"],
            "arrivals": profile["arrivals"],
            "net_flow": profile["net_flow"],
            "net_flow_ratio": profile["net_flow_ratio"],
            "metric_label": "salidas medias/mes",
            "metric_value": fmt_int(profile["departures_mean"]),
            "metric_note": "media del semestre",
            "recommendation": profile["recommendation"],
            "is_deficit": profile["net_flow_ratio"] <= -0.02,
        }
        for cluster, profile in sorted(profiles.items())
    ]
    return result


def build_kpis(
    quality: dict,
    stations: list[dict],
    profiles: dict[int, dict],
    demand: dict,
    net_flow: dict,
    stability: dict,
    monthly_info: dict,
    months: list[str],
) -> dict[str, list[dict]]:
    total = quality["totals"]["clean_rows"]
    total_departures = sum(profile["departures"] for profile in profiles.values())
    coverage = total_departures / total if total else 0.0
    deficit_profile = next(
        (profile for profile in profiles.values() if profile["net_flow_ratio"] <= -0.02),
        None,
    )
    deficit_stations = deficit_profile["stations"] if deficit_profile else 0
    deficit_net = deficit_profile["net_flow"] if deficit_profile else 0
    deficit_ratio = deficit_profile["net_flow_ratio"] if deficit_profile else 0.0
    summary = stability["summary"]
    kpis = {
        "all": [
            {
                "label": "Viajes limpios",
                "value": fmt_int(total),
                "note": f"{fmt_pct(quality['totals']['discarded_pct'], 2)} descartado · 6 meses",
                "tone": "",
            },
            {
                "label": "Estaciones activas",
                "value": fmt_int(len(net_flow["semester_active"])),
                "note": f"{fmt_int(len(stations))} en el clustering",
                "tone": "",
            },
            {
                "label": "Clústeres",
                "value": str(len(profiles)),
                "note": f"k = {len(profiles)} · cobertura {fmt_pct(coverage, 2)}",
                "tone": "",
            },
            {
                "label": "Déficit C3",
                "value": fmt_pct(deficit_ratio, 2, signed=True),
                "note": f"{fmt_int(deficit_stations)} estaciones · {fmt_signed_int(deficit_net)} netos",
                "tone": "is-deficit",
            },
            {
                "label": "ARI medio",
                "value": f"{summary['ari_mean']:.3f}",
                "note": "estabilidad mensual frente al final",
                "tone": "",
            },
            {
                "label": "Persistencia",
                "value": f"{summary['ge3']} / {summary['deficit_total']}",
                "note": f"≥ 3 meses en déficit · {summary['six']} los 6",
                "tone": "",
            },
        ]
    }

    for index, month in enumerate(months):
        month_quality = quality["rows"][month]
        clean_rows = as_int(month_quality["clean_rows"])
        previous = months[index - 1] if index > 0 else None
        if previous:
            previous_rows = as_int(quality["rows"][previous]["clean_rows"])
            delta = (clean_rows - previous_rows) / previous_rows if previous_rows else 0.0
            delta_note = f"{fmt_pct(delta, 1, signed=True)} frente a {month_short(previous)}"
        else:
            delta_note = "primer mes del semestre"
        info = monthly_info.get(month, {})
        silhouette = info.get("silhouette")
        best_k = info.get("best_k")
        best_silhouette = info.get("best_silhouette")
        if silhouette is None:
            silhouette_note = "sin métricas mensuales"
        elif best_k is not None and best_silhouette is not None:
            silhouette_note = f"mejor k = {best_k} ({best_silhouette:.4f})"
        else:
            silhouette_note = "k = 6 fijado"
        stability_row = next(
            (row for row in stability["rows"] if row["month"] == month), None
        )
        cluster_deficit = net_flow["cluster_month"][month].get(
            deficit_profile["cluster"] if deficit_profile else 3
        )
        if cluster_deficit:
            cluster_total = (
                cluster_deficit["departures"] + cluster_deficit["arrivals"]
            )
            cluster_ratio = (
                cluster_deficit["net_flow"] / cluster_total if cluster_total else 0.0
            )
            cluster_stations = len(cluster_deficit["stations"])
        else:
            cluster_ratio = 0.0
            cluster_stations = 0
        station_deficit = (
            stability_row["station_deficit_stations_month"] if stability_row else 0
        )
        persistence = (
            stability_row["station_deficit_persistence"] if stability_row else 0.0
        )
        active = len(net_flow["active_by_month"][month])
        monthly_stations = info.get("stations") or 0
        kpis[month] = [
            {
                "label": "Viajes limpios",
                "value": fmt_int(clean_rows),
                "note": delta_note,
                "tone": "",
            },
            {
                "label": "Estaciones activas",
                "value": fmt_int(active),
                "note": f"{fmt_int(monthly_stations)} en el clustering mensual",
                "tone": "",
            },
            {
                "label": "Silueta k = 6",
                "value": f"{silhouette:.4f}" if silhouette is not None else "—",
                "note": silhouette_note,
                "tone": "",
            },
            {
                "label": "Déficit C3",
                "value": fmt_pct(cluster_ratio, 2, signed=True),
                "note": f"{fmt_int(cluster_stations)} estaciones activas del clúster",
                "tone": "is-deficit",
            },
            {
                "label": "Estaciones en déficit",
                "value": fmt_int(station_deficit),
                "note": f"ratio ≤ −2 % · de {fmt_int(active)} activas",
                "tone": "",
            },
            {
                "label": "Persistencia",
                "value": fmt_pct(persistence, 1),
                "note": f"de las {summary['deficit_total']} del déficit final",
                "tone": "",
            },
        ]
    return kpis


def build_insights(
    quality: dict,
    demand: dict,
    top: dict,
    profiles: dict[int, dict],
    net_flow: dict,
    stability: dict,
    perf_rows: list[dict],
    clustering: dict,
    experiments: dict,
    months: list[str],
) -> dict:
    totals = quality["totals"]
    values = [as_int(quality["rows"][month]["clean_rows"]) for month in months]
    busiest_index = max(range(len(values)), key=lambda index: values[index])
    growth = values[-1] / values[0] if values and values[0] else 0.0
    deficit_profile = next(
        (profile for profile in profiles.values() if profile["net_flow_ratio"] <= -0.02),
        None,
    )
    deficit_total = deficit_profile["net_flow"] if deficit_profile else 0
    deficit_ratio = deficit_profile["net_flow_ratio"] if deficit_profile else 0.0
    deficit_stations = deficit_profile["stations"] if deficit_profile else 0
    summary = stability["summary"]

    spark_seconds = sum(row["seconds"] for row in perf_rows if row["engine"] == "spark")
    duck_seconds = sum(row["seconds"] for row in perf_rows if row["engine"] == "duckdb")
    shuffle_total = sum(
        row["shuffle_bytes_written"] for row in perf_rows if row["engine"] == "spark"
    ) / MIB
    peak_execution = max(
        (row["spark_peak_execution_mb"] for row in perf_rows if row["engine"] == "spark"),
        default=0.0,
    )
    max_rss = max(
        [row["java_peak_rss_mb"] for row in perf_rows if row["engine"] == "spark"]
        + [as_float(clustering["perf"].get("java_peak_rss_mb"))]
    )

    chosen = clustering["chosen"]
    best = clustering["best"]
    elbow = clustering["elbow"]
    pca2 = (
        clustering["pca"][1]["cumulative_ratio"] if len(clustering["pca"]) >= 2 else 0.0
    )

    insights = {
        "panorama": (
            f"<strong>{month_label(months[busiest_index]).capitalize()}</strong> concentra "
            f"{fmt_int(values[busiest_index])} viajes, {growth:.2f}× los de "
            f"{month_label(months[0]).lower()}. La demanda crece todos los meses, de "
            f"{fmt_int(values[0])} en {month_label(months[0]).lower()} a "
            f"{fmt_int(values[-1])} en {month_label(months[-1]).lower()}. "
            f"El clúster de déficit acumula {fmt_signed_int(deficit_total)} viajes netos "
            f"en el semestre ({fmt_pct(deficit_ratio, 2, signed=True)})."
        ),
        "map": (
            f"El <strong>clúster C3</strong> reúne {fmt_int(deficit_stations)} estaciones "
            f"y concentra el déficit: {fmt_signed_int(deficit_total)} viajes netos "
            f"({fmt_pct(deficit_ratio, 2, signed=True)}). "
            f"{summary['ge3']} de esas {summary['deficit_total']} estaciones pasan al menos "
            f"3 meses en déficit; {summary['six']} pasan los 6."
        ),
        "performance": (
            f"DuckDB resolvió las tres consultas en {fmt_seconds(duck_seconds)}; "
            f"Spark, en {fmt_seconds(spark_seconds)}. La diferencia es esperable con "
            f"18.75 M de filas en una sola máquina. Spark se justifica por el pipeline "
            f"de 6 meses y la escala. El shuffle escrito suma {fmt_mb(shuffle_total)} y "
            f"el pico de ejecución llega a {fmt_mb(peak_execution)}; el RSS JVM máximo "
            f"es {fmt_mb(max_rss)}."
        ),
        "stability": (
            f"El ARI medio es <strong>{summary['ari_mean']:.3f}</strong>. El clúster de "
            f"déficit se aísla en enero, febrero y junio; en marzo–mayo k-means lo diluye. "
            f"A nivel de estación, {summary['ge3']} de las {summary['deficit_total']} "
            f"estaciones del déficit final pasan al menos 3 meses en déficit y "
            f"{summary['six']} pasan los 6. La persistencia media es "
            f"{fmt_pct(summary['share_mean'], 1)} de los meses activos."
        ),
        "kselection": (
            f"La silueta máxima es k = {best['k']} ({best['silhouette']:.4f}), pero solo "
            f"separa demanda. <strong>k = {chosen['k']}</strong> "
            f"({chosen['silhouette']:.4f}) es el menor k que aísla el déficit"
            + (
                f"; el codo está en k = {elbow['k']}."
                if elbow is not None and elbow["k"] != chosen["k"]
                else "."
            )
            + f" PCA 2D conserva {fmt_pct(pca2, 2)} de la varianza."
        ),
    }

    demand_insights = {}
    top_insights = {}
    for state in ["all"] + months:
        hours = demand["peak_hours"][state]
        hours_text = join_es([f"{hour}:00" for hour in hours])
        if state == "all":
            cluster_data = net_flow["cluster_month"][months[0]].get(
                deficit_profile["cluster"] if deficit_profile else 3
            )
            cluster_ratio = (
                cluster_data["net_flow"]
                / (cluster_data["departures"] + cluster_data["arrivals"])
                if cluster_data and cluster_data["departures"] + cluster_data["arrivals"]
                else 0.0
            )
            demand_insights[state] = (
                f"Las horas con más salidas son {hours_text}. El clúster C3 pierde "
                f"bicicletas todos los meses; en {month_label(months[0]).lower()} su "
                f"flujo neto es {fmt_pct(cluster_ratio, 2, signed=True)}."
            )
        else:
            cluster_data = net_flow["cluster_month"][state].get(
                deficit_profile["cluster"] if deficit_profile else 3
            )
            cluster_ratio = (
                cluster_data["net_flow"]
                / (cluster_data["departures"] + cluster_data["arrivals"])
                if cluster_data and cluster_data["departures"] + cluster_data["arrivals"]
                else 0.0
            )
            demand_insights[state] = (
                f"En {month_label(state).lower()}, las horas con más salidas son "
                f"{hours_text}. El clúster C3 registra un flujo neto de "
                f"{fmt_pct(cluster_ratio, 2, signed=True)}."
            )

        departures = top[state]["departures"]
        net = top[state]["net"]
        if departures["y"]:
            top_dep_name = departures["y"][-1]
            top_dep_value = departures["x"][-1]
            top_insights[state] = (
                f"La estación con más salidas es <strong>{esc(top_dep_name)}</strong> "
                f"({fmt_int(top_dep_value)})."
            )
            if net["x"]:
                most_negative_index = min(
                    range(len(net["x"])), key=lambda index: net["x"][index]
                )
                most_positive_index = max(
                    range(len(net["x"])), key=lambda index: net["x"][index]
                )
                top_insights[state] += (
                    f" El mayor déficit neto es "
                    f"<strong>{esc(net['y'][most_negative_index])}</strong> "
                    f"({fmt_signed_int(net['x'][most_negative_index])})."
                )
                if net["x"][most_positive_index] > 0:
                    top_insights[state] += (
                        f" El mayor superávit es "
                        f"<strong>{esc(net['y'][most_positive_index])}</strong> "
                        f"({fmt_signed_int(net['x'][most_positive_index])})."
                    )
        else:
            top_insights[state] = ""

    insights["demand"] = demand_insights
    insights["top"] = top_insights
    return insights


def build_facts(
    quality: dict,
    stations: list[dict],
    profiles: dict[int, dict],
    net_flow: dict,
    demand: dict,
) -> str:
    totals = quality["totals"]
    coverage = (
        sum(profile["departures"] for profile in profiles.values())
        / totals["clean_rows"]
        if totals["clean_rows"]
        else 0.0
    )
    peak_hours = demand["peak_hours"]["all"]
    clean_pct = totals["clean_pct"]
    rows = [
        ("Periodo", "ene – jun 2024"),
        ("Viajes brutos", fmt_int(totals["raw_rows"])),
        ("Descartados", f"{fmt_int(totals['discarded_rows'])} ({fmt_pct(totals['discarded_pct'], 2)})"),
        ("Parquet", f"{fmt_mb(totals['parquet_mb'], 2)} · {fmt_int(totals['parquet_files'])} archivos"),
        ("Estaciones activas", fmt_int(len(net_flow["semester_active"]))),
        ("Clusterizadas", f"{fmt_int(len(stations))} ({fmt_pct(coverage, 2)} de salidas)"),
        ("Horas punta", join_es([f"{hour}:00" for hour in peak_hours])),
        ("Ingesta", fmt_seconds(totals["total_sec"])),
    ]
    fact_html = "".join(
        f'<div class="fact"><span class="fact-label">{esc(label)}</span>'
        f'<span class="fact-value">{esc(value)}</span></div>'
        for label, value in rows
    )
    return (
        '<div class="fact hero-fact">'
        '<div><span class="fact-label">Viajes limpios</span>'
        f'<span class="fact-value">{fmt_int(totals["clean_rows"])}</span></div>'
        f'<div class="quality-bar" role="img" aria-label="'
        f'{fmt_pct(clean_pct, 2)} de los viajes brutos son limpios">'
        f'<span style="width:{clean_pct * 100:.3f}%"></span></div>'
        f'<p class="caption">{fmt_pct(clean_pct, 2)} de los viajes brutos pasó la limpieza.</p>'
        "</div>"
        f"{fact_html}"
    )


# ---------------------------------------------------------------------------
# Figuras Plotly
# ---------------------------------------------------------------------------


def base_layout(height: int = 420, legend: bool = False) -> dict:
    return {
        "height": height,
        "paper_bgcolor": BRAND["surface"],
        "plot_bgcolor": BRAND["surface"],
        "font": {"family": PLOTLY_FONT, "size": 12, "color": BRAND["fg"]},
        "hoverlabel": {
            "bgcolor": BRAND["fg"],
            "bordercolor": BRAND["fg"],
            "font": {"family": PLOTLY_FONT, "size": 12, "color": "#F7F2F2"},
        },
        "showlegend": legend,
    }


def style_axes(fig: go.Figure, *, x_title: str | None = None, y_title: str | None = None) -> None:
    fig.update_xaxes(
        showgrid=True,
        gridcolor=BRAND["line"],
        zeroline=False,
        linecolor=BRAND["line"],
        tickfont={"family": PLOTLY_FONT, "size": 11, "color": BRAND["muted"]},
        title_font={"family": PLOTLY_FONT, "size": 12, "color": BRAND["muted"]},
    )
    fig.update_yaxes(
        showgrid=True,
        gridcolor=BRAND["line"],
        zeroline=False,
        linecolor=BRAND["line"],
        tickfont={"family": PLOTLY_FONT, "size": 11, "color": BRAND["muted"]},
        title_font={"family": PLOTLY_FONT, "size": 12, "color": BRAND["muted"]},
    )
    if x_title:
        fig.update_xaxes(title_text=x_title)
    if y_title:
        fig.update_yaxes(title_text=y_title)


def build_trend_figure(trend: dict, state: str) -> go.Figure:
    fig = go.Figure(
        go.Bar(
            x=trend["labels"],
            y=trend["values"],
            text=trend["text"],
            textposition="outside",
            cliponaxis=False,
            marker={"color": trend["colors"].get(state, trend["colors"]["all"])},
            customdata=[
                [fmt_int(daily), fmt_pct(share, 1)]
                for daily, share in zip(trend["daily"], trend["share"])
            ],
            hovertemplate=(
                "%{x} · %{y:,} viajes<br>"
                "Media diaria %{customdata[0]}<br>"
                "%{customdata[1]} del semestre<extra></extra>"
            ),
        )
    )
    fig.add_hline(
        y=trend["average"],
        line_dash="dot",
        line_color=BRAND["muted"],
        line_width=1,
        annotation_text="media mensual",
        annotation_position="top left",
        annotation_font={"family": PLOTLY_FONT, "size": 10, "color": BRAND["muted"]},
    )
    fig.update_layout(**base_layout(height=350), bargap=0.45)
    style_axes(fig, x_title="Mes", y_title="Viajes limpios")
    max_value = max(trend["values"]) if trend["values"] else 1
    fig.update_yaxes(
        range=[0, max_value * 1.14],
        autorange=False,
        tickformat="~s",
    )
    fig.update_xaxes(showgrid=False)
    return fig


def build_map_figure(
    map_data: dict, stations: list[dict], state: str
) -> go.Figure:
    fig = go.Figure()
    state_data = map_data["states"][state]
    for index, trace in enumerate(map_data["traces"]):
        cluster = trace["cluster"]
        fig.add_trace(
            go.Scatter(
                x=trace["x"],
                y=trace["y"],
                text=trace["text"],
                customdata=state_data["customdata"][index],
                mode="markers",
                name=trace["name"],
                marker={
                    "size": state_data["sizes"][index],
                    "color": cluster_color(cluster),
                    "symbol": cluster_symbol(cluster),
                    "line": {"color": "rgba(255,255,255,0.9)", "width": 0.7},
                    "opacity": state_data["opacity"][index],
                },
                hovertemplate=state_data["hovertemplate"],
            )
        )

    lngs = [station["lng"] for station in stations]
    lats = [station["lat"] for station in stations]
    fig.update_layout(
        **base_layout(height=580, legend=True),
        margin={"l": 4, "r": 4, "t": 8, "b": 24},
        hovermode="closest",
        legend={
            "orientation": "h",
            "yanchor": "top",
            "y": -0.02,
            "x": 0,
            "xanchor": "left",
            "font": {"family": PLOTLY_FONT, "size": 10},
            "itemwidth": 30,
        },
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
            font={"family": PLOTLY_FONT, "size": 10, "color": BRAND["muted"]},
            bgcolor="rgba(251,248,248,0.78)",
            bordercolor=BRAND["line"],
            borderpad=2,
            opacity=0.96,
        )
    fig.add_annotation(
        x=-73.929,
        y=40.748,
        text="<b>C3 · déficit</b>",
        showarrow=False,
        font={"family": PLOTLY_FONT, "size": 10, "color": BRAND["red_text"]},
        bgcolor="rgba(255,255,255,0.9)",
        bordercolor="#E8B4BA",
        borderpad=3,
    )
    return fig


def build_heatmap_figure(demand: dict, state: str, cluster: str = "all") -> go.Figure:
    data = demand["states"][state]
    matrix = data["z"][cluster]
    zmax = data["zmax"][cluster]
    fig = go.Figure(
        go.Heatmap(
            z=matrix,
            x=list(range(24)),
            y=data["rows"],
            colorscale=HEATMAP_SCALE,
            zmin=0,
            zmax=zmax,
            colorbar={
                "title": {"text": "Salidas", "side": "right"},
                "thickness": 12,
                "outlinewidth": 0,
                "tickformat": "~s",
                "tickfont": {"family": PLOTLY_FONT, "size": 10, "color": BRAND["muted"]},
                "titlefont": {"family": PLOTLY_FONT, "size": 11, "color": BRAND["muted"]},
            },
            hovertemplate=data["hovertemplate"],
        )
    )
    fig.update_layout(**base_layout(height=520), margin={"l": 10, "r": 10, "t": 10, "b": 10})
    fig.update_xaxes(
        title_text="Hora local (America/New_York)",
        dtick=2,
        showgrid=False,
        ticks="outside",
        tickcolor=BRAND["line"],
        tickfont={"family": PLOTLY_FONT, "size": 11, "color": BRAND["muted"]},
        title_font={"family": PLOTLY_FONT, "size": 12, "color": BRAND["muted"]},
    )
    fig.update_yaxes(
        title_text=data["row_title"],
        autorange="reversed",
        dtick=1,
        tickfont={"family": PLOTLY_FONT, "size": 10, "color": BRAND["muted"]},
        showgrid=False,
        title_font={"family": PLOTLY_FONT, "size": 12, "color": BRAND["muted"]},
    )
    return fig


def build_top_departures_figure(top_state: dict) -> go.Figure:
    data = top_state["departures"]
    fig = go.Figure(
        go.Bar(
            x=data["x"],
            y=data["y"],
            orientation="h",
            marker={"color": data["colors"]},
            text=data["text"],
            textposition="outside",
            cliponaxis=False,
            customdata=data["customdata"],
            hovertemplate="<b>%{y}</b><br>ID %{customdata[0]}<br>%{x:,} salidas<extra></extra>",
        )
    )
    fig.update_layout(**base_layout(height=430), bargap=0.28)
    fig.update_layout(margin={"l": 10, "r": 56, "t": 10, "b": 10})
    style_axes(fig, x_title="Salidas")
    fig.update_xaxes(
        range=data.get("range", [0, max(data["x"], default=1) * 1.12]),
        autorange=False,
        tickformat="~s",
    )
    fig.update_yaxes(showgrid=False, tickfont={"family": PLOTLY_FONT, "size": 10})
    return fig


def build_top_net_figure(top_state: dict) -> go.Figure:
    data = top_state["net"]
    fig = go.Figure(
        go.Bar(
            x=data["x"],
            y=data["y"],
            orientation="h",
            marker={"color": data["colors"]},
            text=data["text"],
            textposition="inside",
            insidetextanchor="middle",
            textfont={"family": PLOTLY_FONT, "size": 10, "color": "#FFFFFF"},
            cliponaxis=False,
            customdata=data["customdata"],
            hovertemplate=(
                "<b>%{y}</b><br>ID %{customdata[0]}<br>"
                "Flujo neto %{x:+,}<br>Salidas %{customdata[1]} · Llegadas %{customdata[2]}"
                "<extra></extra>"
            ),
        )
    )
    fig.update_layout(**base_layout(height=430), bargap=0.28)
    fig.update_layout(margin={"l": 10, "r": 56, "t": 10, "b": 10})
    style_axes(fig, x_title="Llegadas − salidas")
    values = data["x"]
    if values:
        low, high = min(values), max(values)
        span = high - low if high > low else 1
        axis_range = [low - span * 0.18, high + span * 0.18]
    else:
        axis_range = [-1, 1]
    fig.update_xaxes(
        range=data.get("range", axis_range),
        autorange=False,
        tickformat="~s",
    )
    fig.update_yaxes(showgrid=False, tickfont={"family": PLOTLY_FONT, "size": 10})
    fig.add_vline(x=0, line_color=BRAND["mid"], line_width=1)
    return fig


def build_perf_times_figure(perf_rows: list[dict]) -> go.Figure:
    queries = ["demand", "net_flow", "od_matrix"]
    spark = {
        row["query"]: row["seconds"] for row in perf_rows if row["engine"] == "spark"
    }
    duck = {
        row["query"]: row["seconds"] for row in perf_rows if row["engine"] == "duckdb"
    }
    labels = [QUERY_NAMES[query] for query in queries]
    fig = go.Figure()
    fig.add_trace(
        go.Bar(
            name="Spark",
            x=labels,
            y=[spark.get(query, 0) for query in queries],
            text=[f"{spark.get(query, 0):.1f} s" for query in queries],
            textposition="outside",
            cliponaxis=False,
            marker={"color": BRAND["red_action"]},
            hovertemplate="Spark · %{x}<br>%{y:.3f} s<extra></extra>",
        )
    )
    fig.add_trace(
        go.Bar(
            name="DuckDB",
            x=labels,
            y=[duck.get(query, 0) for query in queries],
            text=[f"{duck.get(query, 0):.2f} s" for query in queries],
            textposition="outside",
            cliponaxis=False,
            marker={"color": BRAND["mid"]},
            hovertemplate="DuckDB · %{x}<br>%{y:.3f} s<extra></extra>",
        )
    )
    fig.update_layout(
        **base_layout(height=350, legend=True),
        barmode="group",
        bargap=0.35,
        bargroupgap=0.08,
        margin={"l": 10, "r": 10, "t": 36, "b": 10},
        legend={
            "orientation": "h",
            "yanchor": "bottom",
            "y": 1.02,
            "x": 0,
            "xanchor": "left",
            "font": {"family": PLOTLY_FONT, "size": 11},
        },
    )
    style_axes(fig, y_title="Segundos")
    fig.update_yaxes(rangemode="tozero")
    fig.update_xaxes(showgrid=False)
    return fig


def build_gains_figure(groups: list[dict]) -> go.Figure:
    ordered = sorted(groups, key=lambda group: group["gain"] or 0)
    names = [group["name"] for group in ordered]
    gains = [group["gain"] or 0 for group in ordered]
    colors = [
        BRAND["red_action"] if gain >= 1.5 else BRAND["mid"] for gain in gains
    ]
    fig = go.Figure(
        go.Bar(
            x=gains,
            y=names,
            orientation="h",
            marker={"color": colors},
            text=[f"{gain:.1f}×" for gain in gains],
            textposition="outside",
            cliponaxis=False,
            hovertemplate="%{y}<br>%{x:.2f}× más rápido<extra></extra>",
        )
    )
    fig.add_vline(
        x=1,
        line_dash="dash",
        line_color=BRAND["muted"],
        line_width=1,
        annotation_text="sin cambio",
        annotation_position="top",
        annotation_font={"family": PLOTLY_FONT, "size": 10, "color": BRAND["muted"]},
    )
    fig.update_layout(**base_layout(height=330), margin={"l": 10, "r": 64, "t": 28, "b": 10})
    style_axes(fig, x_title="Veces más rápido (×)")
    fig.update_xaxes(rangemode="tozero")
    fig.update_yaxes(showgrid=False, tickfont={"family": PLOTLY_FONT, "size": 10})
    return fig


def build_ari_figure(stability_data: dict, state: str) -> go.Figure:
    colors = stability_data["colors"].get(state, stability_data["colors"]["all"])
    fig = go.Figure(
        go.Bar(
            x=stability_data["labels"],
            y=stability_data["ari"],
            marker={"color": colors["ari"]},
            text=[f"{value:.3f}" for value in stability_data["ari"]],
            textposition="outside",
            cliponaxis=False,
            customdata=[[month] for month in stability_data["months"]],
            hovertemplate="%{customdata[0]} · ARI %{y:.4f}<extra></extra>",
        )
    )
    fig.add_hline(
        y=stability_data["ari_mean"],
        line_dash="dot",
        line_color=BRAND["muted"],
        line_width=1,
        annotation_text=f"media {stability_data['ari_mean']:.3f}",
        annotation_position="top left",
        annotation_font={"family": PLOTLY_FONT, "size": 10, "color": BRAND["muted"]},
    )
    fig.update_layout(**base_layout(height=320), bargap=0.45)
    style_axes(fig, y_title="ARI frente al clúster final")
    fig.update_yaxes(range=[0, max(0.75, max(stability_data["ari"]) + 0.08)])
    fig.update_xaxes(showgrid=False)
    return fig


def build_persistence_figure(stability_data: dict, state: str) -> go.Figure:
    colors = stability_data["colors"].get(state, stability_data["colors"]["all"])
    fig = go.Figure(
        go.Bar(
            x=stability_data["labels"],
            y=stability_data["persistence"],
            marker={"color": colors["persistence"]},
            text=[f"{value:.1%}" for value in stability_data["persistence"]],
            textposition="outside",
            cliponaxis=False,
            customdata=[[month] for month in stability_data["months"]],
            hovertemplate="%{customdata[0]} · %{y:.1%} de las 104<extra></extra>",
        )
    )
    fig.add_hline(
        y=stability_data["persistence_mean"],
        line_dash="dot",
        line_color=BRAND["muted"],
        line_width=1,
        annotation_text=f"media {stability_data['persistence_mean']:.1%}",
        annotation_position="top left",
        annotation_font={"family": PLOTLY_FONT, "size": 10, "color": BRAND["muted"]},
    )
    fig.update_layout(**base_layout(height=320), bargap=0.45)
    style_axes(fig, y_title="Estaciones del déficit final")
    fig.update_yaxes(range=[0, 1.08], tickformat=".0%")
    fig.update_xaxes(showgrid=False)
    return fig


def build_histogram_figure(histogram: dict[int, int]) -> go.Figure:
    months = list(range(1, 7))
    counts = [histogram.get(month, 0) for month in months]
    colors = [BRAND["red_action"] if month >= 3 else BRAND["soft"] for month in months]
    fig = go.Figure(
        go.Bar(
            x=months,
            y=counts,
            marker={"color": colors},
            text=[str(count) for count in counts],
            textposition="outside",
            cliponaxis=False,
            hovertemplate="%{x} meses en déficit<br>%{y} estaciones<extra></extra>",
        )
    )
    fig.update_layout(**base_layout(height=320), bargap=0.42)
    style_axes(fig, x_title="Meses en déficit (de 6)", y_title="Estaciones")
    fig.update_yaxes(rangemode="tozero")
    fig.update_xaxes(dtick=1, showgrid=False)
    return fig


def build_kselection_figure(clustering: dict) -> go.Figure:
    metrics = clustering["metrics"]
    ks = [row["k"] for row in metrics]
    silhouettes = [row["silhouette"] for row in metrics]
    sse = [row["sse"] for row in metrics]
    chosen = clustering["chosen"]
    best = clustering["best"]
    elbow = clustering["elbow"]

    fig = make_subplots(specs=[[{"secondary_y": True}]])
    fig.add_trace(
        go.Scatter(
            x=ks,
            y=silhouettes,
            mode="lines+markers",
            name="Silueta",
            line={"color": BRAND["red_action"], "width": 2.5},
            marker={"size": 7},
            hovertemplate="k = %{x}<br>Silueta %{y:.4f}<extra></extra>",
        ),
        secondary_y=False,
    )
    fig.add_trace(
        go.Scatter(
            x=ks,
            y=sse,
            mode="lines+markers",
            name="SSE",
            line={"color": BRAND["mid"], "width": 2, "dash": "dot"},
            marker={"size": 6},
            hovertemplate="k = %{x}<br>SSE %{y:,.2f}<extra></extra>",
        ),
        secondary_y=True,
    )
    fig.add_trace(
        go.Scatter(
            x=[chosen["k"]],
            y=[chosen["silhouette"]],
            mode="markers",
            name=f"k = {chosen['k']} elegido",
            marker={
                "size": 15,
                "color": BRAND["red_action"],
                "symbol": "circle-open",
                "line": {"width": 3},
            },
            hovertemplate=f"k = {chosen['k']}<br>Silueta {chosen['silhouette']:.4f}<extra></extra>",
            showlegend=False,
        ),
        secondary_y=False,
    )
    if best["k"] != chosen["k"]:
        fig.add_trace(
            go.Scatter(
                x=[best["k"]],
                y=[best["silhouette"]],
                mode="markers",
                name=f"máx. k = {best['k']}",
                marker={"size": 9, "color": BRAND["fg"]},
                hovertemplate=f"k = {best['k']}<br>Silueta {best['silhouette']:.4f}<extra></extra>",
                showlegend=False,
            ),
            secondary_y=False,
        )
    fig.update_layout(
        **base_layout(height=360, legend=True),
        margin={"l": 10, "r": 10, "t": 48, "b": 10},
        hovermode="x unified",
        legend={
            "orientation": "h",
            "yanchor": "bottom",
            "y": 1.02,
            "x": 0,
            "xanchor": "left",
            "font": {"family": PLOTLY_FONT, "size": 11},
        },
    )
    fig.update_xaxes(title_text="Número de clústeres k", dtick=1)
    fig.update_yaxes(title_text="Silueta", range=[0.24, 0.38], secondary_y=False)
    fig.update_yaxes(title_text="SSE", secondary_y=True)
    fig.add_vline(
        x=chosen["k"],
        line_dash="dash",
        line_color=BRAND["red_action"],
        line_width=1,
        annotation_text=f"k = {chosen['k']} elegido",
        annotation_position="top",
        annotation_font={"family": PLOTLY_FONT, "size": 10, "color": BRAND["red_text"]},
    )
    if elbow is not None and elbow["k"] != chosen["k"]:
        fig.add_vline(
            x=elbow["k"],
            line_dash="dot",
            line_color=BRAND["mid"],
            line_width=1,
            annotation_text=f"codo k = {elbow['k']}",
            annotation_position="bottom right",
            annotation_font={"family": PLOTLY_FONT, "size": 10, "color": BRAND["muted"]},
        )
    if len(clustering["pca"]) >= 2:
        pca = clustering["pca"]
        fig.add_annotation(
            text=(
                f"PCA 2D: {pca[1]['cumulative_ratio']:.2%} de la varianza "
                f"(PC1 {pca[0]['variance_ratio']:.2%}, PC2 {pca[1]['variance_ratio']:.2%})"
            ),
            xref="paper",
            yref="paper",
            x=1,
            y=1.16,
            xanchor="right",
            showarrow=False,
            font={"family": PLOTLY_FONT, "size": 10, "color": BRAND["muted"]},
        )
    return fig


def build_pca_figure(stations: list[dict], clustering: dict) -> go.Figure:
    fig = go.Figure()
    by_cluster: dict[int, list[dict]] = defaultdict(list)
    for station in stations:
        by_cluster[station["cluster"]].append(station)
    for cluster in sorted(by_cluster):
        points = by_cluster[cluster]
        fig.add_trace(
            go.Scatter(
                x=[point["pc1"] for point in points],
                y=[point["pc2"] for point in points],
                mode="markers",
                name=f"{cluster_short(cluster)} · {len(points)}",
                marker={
                    "size": 4.5,
                    "color": cluster_color(cluster),
                    "symbol": cluster_symbol(cluster),
                    "opacity": 0.62,
                },
                text=[point["station_name"] for point in points],
                customdata=[[point["station_id"]] for point in points],
                hovertemplate="<b>%{text}</b><br>ID %{customdata[0]}<extra></extra>",
            )
        )
    fig.update_layout(
        **base_layout(height=360),
        margin={"l": 10, "r": 10, "t": 10, "b": 10},
    )
    pca = clustering["pca"]
    pc1 = pca[0]["variance_ratio"] if len(pca) >= 1 else 0.0
    pc2 = pca[1]["variance_ratio"] if len(pca) >= 2 else 0.0
    style_axes(
        fig,
        x_title=f"PC1 ({pc1:.2%})",
        y_title=f"PC2 ({pc2:.2%})",
    )
    fig.add_hline(y=0, line_color=BRAND["line"], line_width=1)
    fig.add_vline(x=0, line_color=BRAND["line"], line_width=1)
    return fig


# ---------------------------------------------------------------------------
# HTML
# ---------------------------------------------------------------------------


def kpi_card(label: str, value: str, note: str, tone: str = "") -> str:
    classes = "kpi" + (f" {tone}" if tone else "")
    return (
        f'<article class="{classes}">'
        f'<span class="kpi-label">{esc(label)}</span>'
        f'<span class="kpi-value">{esc(value)}</span>'
        f'<span class="kpi-note">{esc(note)}</span>'
        "</article>"
    )


def render_state_group(content: str, state: str, initial: str, css_class: str) -> str:
    hidden = "" if state == initial else " hidden"
    return (
        f'<div class="{css_class}" data-state-group="{esc(state)}"{hidden}>'
        f"{content}</div>"
    )


def render_kpi_groups(kpis: dict[str, list[dict]], initial: str) -> str:
    groups = []
    for state, cards in kpis.items():
        content = "".join(
            kpi_card(card["label"], card["value"], card["note"], card.get("tone", ""))
            for card in cards
        )
        groups.append(render_state_group(content, state, initial, "kpis state-group"))
    return "\n".join(groups)


def render_cluster_card(card: dict, state: str) -> str:
    classes = "cluster-card" + (" is-deficit" if card["is_deficit"] else "")
    ratio_class = "neg" if card["net_flow_ratio"] < 0 else ""
    return (
        f'<article class="{classes}">'
        '<div class="cluster-head">'
        f'<span class="cluster-badge" style="background:{cluster_color(card["cluster"])}">'
        f'{cluster_short(card["cluster"])}</span>'
        f'<strong>{esc(card["label"])}</strong>'
        f'<span class="stations">{fmt_int(card["stations_final"])} est.</span>'
        "</div>"
        '<div class="cluster-metrics">'
        f'<span><b>{fmt_int(card["departures"])}</b>salidas</span>'
        f'<span><b class="{ratio_class}">{fmt_pct(card["net_flow_ratio"], 2, signed=True)}</b>flujo neto</span>'
        f'<span><b>{esc(card["metric_value"])}</b>{esc(card["metric_label"])}</span>'
        "</div>"
        f'<p class="cluster-rec">{esc(card["recommendation"])}</p>'
        "</article>"
    )


def render_cluster_groups(
    cluster_month: dict[str, list[dict]], initial: str
) -> str:
    groups = []
    for state, cards in cluster_month.items():
        content = "".join(render_cluster_card(card, state) for card in cards)
        groups.append(render_state_group(content, state, initial, "cluster-grid state-group"))
    return "\n".join(groups)


def render_state_insights(insights: dict[str, str], initial: str, css_class: str = "insight state-group") -> str:
    return "\n".join(
        render_state_group(f"<strong>Lectura:</strong> {text}", state, initial, css_class)
        for state, text in insights.items()
    )


def render_perf_table(perf_rows: list[dict]) -> str:
    rows = []
    for row in perf_rows:
        if row["engine"] == "spark":
            partitions = f'{row["shuffle_partitions_config"]} → {row["result_partitions"]}'
            shuffle = fmt_mb(row["shuffle_bytes_written"] / MIB)
            exchanges = str(row["shuffle_exchanges"])
            peak = fmt_mb(row["spark_peak_execution_mb"])
            rss = fmt_mb(row["java_peak_rss_mb"])
        else:
            partitions = "—"
            shuffle = "—"
            exchanges = "—"
            peak = "—"
            rss = fmt_mb(row["python_peak_rss_mb"])
        rows.append(
            "<tr>"
            f'<td>{esc(QUERY_NAMES.get(row["query"], row["query"]))}</td>'
            f'<td>{esc(ENGINE_NAMES.get(row["engine"], row["engine"]))}</td>'
            f'<td class="num">{row["seconds"]:.3f}</td>'
            f'<td class="num">{fmt_int(row["output_rows"])}</td>'
            f'<td class="num">{partitions}</td>'
            f'<td class="num">{shuffle}</td>'
            f'<td class="num">{exchanges}</td>'
            f'<td class="num">{peak}</td>'
            f'<td class="num">{rss}</td>'
            "</tr>"
        )
    return (
        '<div class="table-wrap">'
        "<table>"
        "<caption>Tiempos de la corrida final del semestre. Incluyen la escritura del CSV de resultados; DuckDB usa una tabla temporal y no escribe el CSV final.</caption>"
        "<thead><tr>"
        "<th>Consulta</th><th>Motor</th><th class=\"num\">Tiempo (s)</th>"
        "<th class=\"num\">Salida (filas)</th><th class=\"num\">Particiones</th>"
        "<th class=\"num\">Shuffle</th><th class=\"num\">Intercambios</th>"
        "<th class=\"num\">Pico ejecución</th><th class=\"num\">RSS (JVM/Py)</th>"
        "</tr></thead><tbody>"
        + "".join(rows)
        + "</tbody></table></div>"
        '<p class="table-note">Tamaños en MB binarios (1 MB = 1 048 576 bytes). RSS es la memoria máxima del JVM de Spark o del proceso Python de DuckDB.</p>'
    )


def render_experiment_table(groups: list[dict], aqe: dict | None) -> str:
    rows = []
    for group in groups:
        gain = group["gain"]
        gain_text = f"{gain:.2f}×" if gain is not None else "—"
        reference_bytes = group.get("reference_bytes")
        best_bytes = group.get("best_bytes")
        if reference_bytes is not None and best_bytes is not None:
            byte_gain = group.get("byte_gain")
            byte_gain_text = (
                f" · {byte_gain:.1f}×"
                if byte_gain is not None and byte_gain >= 1.05
                else ""
            )
            bytes_text = (
                f"{fmt_mb(reference_bytes / MIB, 2)} → "
                f"{fmt_mb(best_bytes / MIB, 2)} {group.get('byte_label', '')}"
                f"{byte_gain_text}"
            )
        else:
            bytes_text = "—"
        rows.append(
            "<tr>"
            f'<td>{esc(group["name"])}</td>'
            f'<td>{esc(group["reference"])}<br><span class="muted">{fmt_seconds(group["reference_seconds"], 3)}</span></td>'
            f'<td>{esc(group["best"])}<br><span class="muted">{fmt_seconds(group["best_seconds"], 3)}</span></td>'
            f'<td class="num">{gain_text}</td>'
            f'<td>{bytes_text}</td>'
            f'<td>{esc(group["note"])}</td>'
            "</tr>"
        )
    aqe_note = ""
    if aqe:
        aqe_note = (
            f'AQE on + 16: {fmt_seconds(aqe["on_seconds"], 3)} · '
            f'{fmt_int(aqe["on_partitions"])} particiones · '
            f'{fmt_mb(aqe["on_peak"])} de pico. '
            f'AQE off + 16: {fmt_seconds(aqe["off_seconds"], 3)} · '
            f'{fmt_int(aqe["off_partitions"])} particiones · '
            f'{fmt_mb(aqe["off_peak"])} de pico. '
            "Se mantiene AQE on + 16 por la coalescencia de particiones y la memoria, "
            "no por una mejora grande de tiempo."
        )
    note_html = (
        f'<p class="table-note">{esc(aqe_note)}</p>'
        if aqe_note
        else '<p class="table-note">Sin datos de AQE.</p>'
    )
    return (
        '<div class="table-wrap">'
        "<table>"
        "<caption>Mediciones de F3-02. Cuando hay repeticiones se reporta la mediana. La ganancia es el tiempo de referencia dividido entre el tiempo de la mejor variante.</caption>"
        "<thead><tr><th>Experimento</th><th>Referencia</th><th>Mejor variante</th>"
        '<th class="num">Ganancia</th><th class="num">Bytes</th><th>Nota</th>'
        "</tr></thead><tbody>"
        + "".join(rows)
        + "</tbody></table></div>"
        + note_html
    )


def render_stability_summary(stability: dict) -> str:
    summary = stability["summary"]
    ari_values = [row["ari"] for row in stability["rows"]]
    monthly_silhouettes = [row["silhouette"] for row in stability["rows"]]
    deficit_months = [
        month_short(row["month"])
        for row in stability["rows"]
        if row["deficit_clusters_month"]
    ]
    rows = [
        ("ARI medio", f"{summary['ari_mean']:.3f} · rango {min(ari_values):.3f}–{max(ari_values):.3f}"),
        ("Persistencia mensual media", fmt_pct(summary["persistence_mean"], 1)),
        ("Media por estación (meses activos)", fmt_pct(summary["share_mean"], 1)),
        ("Mediana por estación", fmt_pct(summary["share_median"], 1)),
        ("≥ 3 meses en déficit", f"{summary['ge3']} / {summary['deficit_total']}"),
        ("Los 6 meses en déficit", f"{summary['six']} / {summary['deficit_total']}"),
        ("Todos sus meses activos", f"{summary['all_active']} / {summary['deficit_total']}"),
        ("Al menos la mitad", f"{summary['half_active']} / {summary['deficit_total']}"),
        ("Silueta mensual k = 6", f"{min(monthly_silhouettes):.4f}–{max(monthly_silhouettes):.4f}"),
        ("C3 aislado", join_es(deficit_months) if deficit_months else "—"),
    ]
    facts = "".join(
        f'<div class="fact"><span class="fact-label">{esc(label)}</span>'
        f'<span class="fact-value">{esc(value)}</span></div>'
        for label, value in rows
    )
    return (
        f"{facts}"
        '<p class="table-note" style="padding:10px 0 0;">'
        f"{summary['ge3']} estaciones pasan al menos 3 meses calendario en déficit; "
        f"{summary['half_active']} pasan al menos la mitad de sus meses activos y "
        f"{summary['all_active']}, todos sus meses activos. La diferencia depende de "
        "si se cuentan meses calendario o meses con actividad."
        "</p>"
    )


def render_stability_table(
    stability: dict,
    quality: dict,
    monthly_info: dict[str, dict],
    initial: str,
) -> str:
    rows = []
    for row in stability["rows"]:
        month = row["month"]
        info = monthly_info.get(month, {})
        best = (
            f"k {row['best_k']} · {row['best_silhouette']:.4f}"
            if row["best_k"] is not None
            else "—"
        )
        recall = (
            fmt_pct(row["deficit_recall"], 1)
            if row["deficit_clusters_month"]
            else "—"
        )
        selected = " class=\"is-selected\"" if month == initial else ""
        rows.append(
            f"<tr data-month=\"{esc(month)}\"{selected}>"
            f'<td>{esc(month_label(month))}</td>'
            f'<td class="num">{fmt_int(quality["rows"][month]["clean_rows"])}</td>'
            f'<td class="num">{fmt_int(info.get("stations") or row["stations_month"])}</td>'
            f'<td class="num">{row["silhouette"]:.4f}</td>'
            f'<td>{best}</td>'
            f'<td class="num">{row["ari"]:.3f}</td>'
            f'<td class="num">{fmt_pct(row["station_deficit_persistence"], 1)}</td>'
            f'<td class="num">{recall}</td>'
            "</tr>"
        )
    return (
        '<div class="table-wrap">'
        "<table id=\"stability-table\">"
        "<caption>Estabilidad de la agrupación mensual frente al clúster final. El recall mide cuántas estaciones del déficit mensual caen en el clúster de déficit final; en marzo–mayo k-means no aísla un clúster de déficit.</caption>"
        "<thead><tr><th>Mes</th><th class=\"num\">Viajes</th>"
        "<th class=\"num\">Estaciones</th><th class=\"num\">Silueta k=6</th>"
        "<th>Mejor k del mes</th><th class=\"num\">ARI</th>"
        "<th class=\"num\">Persistencia</th><th class=\"num\">Recall C3</th>"
        "</tr></thead><tbody>"
        + "".join(rows)
        + "</tbody></table></div>"
        '<p class="table-note">Persistencia: proporción de las 104 estaciones del déficit final que están en déficit (flujo neto ≤ −2 %) ese mes. Recalls sin clúster mensual de déficit se muestran como —.</p>'
    )


def render_figure(fig: go.Figure, div_id: str) -> str:
    return fig.to_html(
        full_html=False,
        include_plotlyjs=False,
        div_id=div_id,
        config=CHART_CONFIG,
    )


def render_month_options(months: list[str], initial: str) -> str:
    options = [
        (
            '<option value="all"{selected}>Semestre completo · ene–jun 2024</option>'
        ).format(selected=" selected" if initial == "all" else "")
    ]
    for month in months:
        selected = " selected" if initial == month else ""
        options.append(
            f'<option value="{esc(month)}"{selected}>{esc(month_label(month))}</option>'
        )
    return "\n".join(options)


def render_period_notes(months: list[str], quality: dict) -> dict[str, str]:
    notes = {
        "all": (
            f"{len(months)} meses · {fmt_int(quality['totals']['clean_rows'])} viajes limpios"
        )
    }
    for month in months:
        notes[month] = (
            f"{month_label(month)} · "
            f"{fmt_int(quality['rows'][month]['clean_rows'])} viajes limpios"
        )
    return notes


def render_perf_kpis(perf_rows: list[dict], clustering: dict, experiments: dict) -> str:
    spark_seconds = sum(row["seconds"] for row in perf_rows if row["engine"] == "spark")
    duck_seconds = sum(row["seconds"] for row in perf_rows if row["engine"] == "duckdb")
    shuffle_total = sum(
        row["shuffle_bytes_written"] for row in perf_rows if row["engine"] == "spark"
    ) / MIB
    peak = max(
        (row["spark_peak_execution_mb"] for row in perf_rows if row["engine"] == "spark"),
        default=0.0,
    )
    max_rss = max(
        [row["java_peak_rss_mb"] for row in perf_rows if row["engine"] == "spark"]
        + [as_float(clustering["perf"].get("java_peak_rss_mb"))]
    )
    experiment_count = experiments.get("count", 0)
    cards = [
        kpi_card("Spark · 3 consultas", fmt_seconds(spark_seconds), "motor principal"),
        kpi_card("DuckDB · baseline", fmt_seconds(duck_seconds), "tabla temporal"),
        kpi_card("Shuffle escrito", fmt_mb(shuffle_total), "suma de las 3 consultas"),
        kpi_card("Pico de ejecución", fmt_mb(peak, 0), "máximo Spark"),
        kpi_card("RSS JVM máximo", fmt_mb(max_rss, 0), "incluye clustering"),
        kpi_card("Mediciones F3-02", fmt_int(experiment_count), "optimización"),
    ]
    return "".join(cards)


# ---------------------------------------------------------------------------
# Plantilla HTML
# ---------------------------------------------------------------------------

HTML_TEMPLATE = """<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="light">
<title>{{TITLE}}</title>
<style>
{{FONT_CSS}}
:root {
  color-scheme: light;
  --red: #F50314;
  --red-action: #D1000F;
  --red-text: #D1000F;
  --err: #B3122B;
  --bg: #FBF8F8;
  --surface: #FFFFFF;
  --line: #E5DCDD;
  --fg: #141414;
  --muted: #625759;
  --soft: #D9C7C9;
  --pale: #EFE7E8;
  --max: 1120px;
  --radius-card: 16px;
  --radius-control: 10px;
  --shadow: 0 1px 0 rgba(20,20,20,.04);
  --font-body: 'DM Sans', ui-sans-serif, system-ui, -apple-system, 'Segoe UI', sans-serif;
  --font-display: 'Outfit', 'DM Sans', ui-sans-serif, system-ui, sans-serif;
  --font-mono: 'JetBrains Mono', ui-monospace, SFMono-Regular, Menlo, monospace;
}
* { box-sizing: border-box; }
html { scroll-behavior: smooth; }
body {
  margin: 0;
  background: var(--bg);
  color: var(--fg);
  font-family: var(--font-body);
  font-size: 16px;
  line-height: 1.55;
  -webkit-font-smoothing: antialiased;
  text-rendering: optimizeLegibility;
}
::selection { background: #F8D7DA; color: var(--fg); }
[hidden] { display: none !important; }
a { color: var(--red-text); text-underline-offset: 3px; }
a:hover { color: var(--err); }
:focus-visible { outline: 2px solid var(--red-text); outline-offset: 2px; }
.skip {
  position: absolute;
  left: 16px;
  top: -60px;
  z-index: 100;
  background: var(--fg);
  color: #fff;
  padding: 10px 14px;
  border-radius: var(--radius-control);
  text-decoration: none;
  font-size: 14px;
}
.skip:focus { top: 12px; }
.top-rule { height: 4px; background: var(--red); }
.wrap { width: min(var(--max), 100% - 32px); margin-inline: auto; }
.hero { padding: 24px 0 40px; border-bottom: 1px solid var(--line); }
.topbar { display: flex; justify-content: space-between; align-items: center; gap: 16px; padding: 8px 0 34px; }
.brand { display: flex; align-items: center; gap: 10px; font-family: var(--font-display); font-weight: 600; font-size: 17px; letter-spacing: -.01em; }
.brand-dot { width: 10px; height: 10px; border-radius: 50%; background: var(--red); display: inline-block; flex: 0 0 auto; }
.topbar-meta { font-family: var(--font-mono); font-size: 10px; text-transform: uppercase; letter-spacing: .12em; color: var(--muted); white-space: nowrap; }
.hero-grid { display: grid; grid-template-columns: minmax(0, 1.55fr) minmax(260px, .7fr); gap: 40px; align-items: end; }
.eyebrow { font-family: var(--font-mono); font-size: 11px; font-weight: 500; text-transform: uppercase; letter-spacing: .14em; color: var(--red-text); margin: 0 0 12px; }
h1 { font-family: var(--font-display); font-weight: 600; font-size: clamp(36px, 5.2vw, 56px); line-height: 1.02; letter-spacing: -.025em; margin: 0; max-width: 820px; }
.hero .lead { font-size: 16px; line-height: 1.6; color: var(--muted); max-width: 680px; margin: 20px 0 0; }
.period { background: var(--surface); border: 1px solid var(--line); border-radius: var(--radius-card); padding: 16px; box-shadow: var(--shadow); }
.period label { font-family: var(--font-mono); font-size: 10px; text-transform: uppercase; letter-spacing: .12em; color: var(--muted); display: block; margin-bottom: 8px; }
.select-wrap { position: relative; }
select {
  appearance: none;
  width: 100%;
  min-height: 44px;
  border: 1px solid var(--line);
  border-radius: var(--radius-control);
  background: var(--bg);
  color: var(--fg);
  font-family: var(--font-body);
  font-size: 15px;
  font-weight: 500;
  padding: 10px 40px 10px 12px;
  cursor: pointer;
}
select:hover { border-color: var(--muted); }
select:focus-visible { border-color: var(--red-text); }
.select-wrap::after { content: ""; position: absolute; right: 14px; top: 50%; width: 8px; height: 8px; border-right: 2px solid var(--muted); border-bottom: 2px solid var(--muted); transform: translateY(-70%) rotate(45deg); pointer-events: none; }
.period-note { margin: 10px 0 0; font-size: 12px; color: var(--muted); line-height: 1.4; }
.kpis { display: grid; grid-template-columns: repeat(auto-fit, minmax(160px, 1fr)); gap: 12px; margin-top: 32px; }
.kpi { background: var(--surface); border: 1px solid var(--line); border-radius: var(--radius-card); padding: 14px 16px; box-shadow: var(--shadow); display: flex; flex-direction: column; gap: 2px; min-width: 0; }
.kpi-label { font-family: var(--font-mono); font-size: 9.5px; text-transform: uppercase; letter-spacing: .1em; color: var(--muted); }
.kpi-value { font-family: var(--font-display); font-weight: 600; font-size: clamp(22px, 2.4vw, 30px); line-height: 1.1; letter-spacing: -.02em; overflow-wrap: anywhere; }
.kpi-note { font-size: 11.5px; color: var(--muted); line-height: 1.35; }
.kpi.is-deficit { border-color: #E8B4BA; background: #FFF7F7; }
.kpi.is-deficit .kpi-value { color: var(--err); }
.toc { position: sticky; top: 0; z-index: 20; background: rgba(251,248,248,.94); backdrop-filter: blur(8px); border-bottom: 1px solid var(--line); }
.toc .wrap { display: flex; gap: 4px; overflow-x: auto; padding: 8px 0; scrollbar-width: none; }
.toc .wrap::-webkit-scrollbar { display: none; }
.toc a { font-family: var(--font-body); font-size: 12.5px; font-weight: 500; color: var(--muted); text-decoration: none; padding: 8px 10px; border-radius: 8px; white-space: nowrap; }
.toc a:hover { color: var(--fg); background: var(--pale); }
.toc a.active { color: var(--red-text); background: #F9E9EA; }
main { padding-bottom: 32px; }
section { padding: 64px 0 0; scroll-margin-top: 64px; }
section + section { border-top: 1px solid var(--line); }
.section-head { max-width: 860px; margin-bottom: 24px; }
.section-head h2 { font-family: var(--font-display); font-weight: 600; font-size: clamp(28px, 3.6vw, 32px); line-height: 1.1; letter-spacing: -.02em; margin: 0 0 12px; }
.section-head .lead { margin: 0; color: var(--muted); font-size: 16px; max-width: 800px; }
.grid-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }
.grid-trend { grid-template-columns: minmax(0, 1.55fr) minmax(280px, .75fr); }
.card { background: var(--surface); border: 1px solid var(--line); border-radius: var(--radius-card); padding: 18px; box-shadow: var(--shadow); min-width: 0; }
.card h3 { font-family: var(--font-display); font-weight: 500; font-size: 20px; line-height: 1.2; letter-spacing: -.01em; margin: 0 0 4px; }
.card .caption { font-size: 13px; color: var(--muted); margin: 0 0 12px; line-height: 1.45; }
.card.chart { padding: 16px 12px 8px; }
.card.table-card { padding: 0; overflow: hidden; }
.chart-head { display: flex; justify-content: space-between; align-items: flex-start; gap: 12px; flex-wrap: wrap; margin-bottom: 8px; padding: 0 4px; }
.chart-head h3 { margin: 0; }
.chart-head .caption { margin: 2px 0 0; }
.plot { width: 100%; min-width: 0; }
.map-note { display: flex; justify-content: space-between; gap: 12px; flex-wrap: wrap; font-size: 12px; color: var(--muted); padding: 8px 4px 0; }
.cluster-grid { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 16px; margin-top: 16px; }
.cluster-card { background: var(--surface); border: 1px solid var(--line); border-left: 4px solid var(--line); border-radius: var(--radius-card); padding: 16px; box-shadow: var(--shadow); }
.cluster-card.is-deficit { border-color: #E8B4BA; border-left-color: var(--err); background: #FFF8F8; }
.cluster-head { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
.cluster-badge { font-family: var(--font-mono); font-size: 10px; font-weight: 500; color: #fff; border-radius: 999px; padding: 3px 8px; }
.cluster-head strong { font-family: var(--font-display); font-weight: 500; font-size: 15px; }
.cluster-head .stations { margin-left: auto; font-size: 11.5px; color: var(--muted); white-space: nowrap; }
.cluster-metrics { display: grid; grid-template-columns: repeat(3, 1fr); gap: 8px; margin-top: 12px; padding-top: 12px; border-top: 1px solid var(--line); }
.cluster-metrics span { font-size: 11px; color: var(--muted); line-height: 1.3; }
.cluster-metrics b { display: block; font-family: var(--font-display); font-weight: 600; font-size: 16px; color: var(--fg); letter-spacing: -.01em; }
.cluster-metrics b.neg { color: var(--err); }
.cluster-rec { font-size: 12.5px; color: var(--muted); margin: 12px 0 0; line-height: 1.45; }
.cluster-toolbar { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; margin: 4px 0 12px; }
.cluster-toolbar .label { font-family: var(--font-mono); font-size: 10px; text-transform: uppercase; letter-spacing: .1em; color: var(--muted); margin-right: 4px; }
.chip { min-height: 44px; border: 1px solid var(--line); border-radius: var(--radius-control); background: var(--surface); color: var(--muted); font-family: var(--font-body); font-size: 13px; font-weight: 500; padding: 8px 12px; cursor: pointer; }
.chip:hover { border-color: var(--muted); color: var(--fg); }
.chip[aria-pressed="true"] { background: var(--fg); color: #fff; border-color: var(--fg); }
.cluster-note { font-size: 12.5px; color: var(--muted); }
.insight { border: 1px solid var(--line); border-left: 3px solid var(--red-text); background: var(--surface); border-radius: 0 var(--radius-card) var(--radius-card) 0; padding: 14px 16px; font-size: 14px; color: var(--muted); margin-top: 16px; line-height: 1.55; }
.insight strong { color: var(--fg); font-weight: 700; }
.facts { display: flex; flex-direction: column; gap: 0; }
.fact { display: flex; justify-content: space-between; gap: 16px; border-bottom: 1px solid var(--line); padding: 9px 0; font-size: 13px; }
.fact:last-child { border-bottom: 0; }
.fact-label { color: var(--muted); }
.fact-value { font-weight: 500; text-align: right; font-variant-numeric: tabular-nums; }
.hero-fact { display: flex; flex-direction: column; gap: 2px; padding-bottom: 12px; margin-bottom: 6px; border-bottom: 1px solid var(--line); }
.hero-fact > div:first-child { display: flex; justify-content: space-between; align-items: baseline; gap: 12px; }
.hero-fact .fact-label { color: var(--muted); font-size: 13px; }
.hero-fact .fact-value { margin: 0; font-family: var(--font-display); font-weight: 600; font-size: 26px; letter-spacing: -.02em; }
.quality-bar { height: 8px; border-radius: 999px; background: var(--pale); overflow: hidden; margin: 6px 0 4px; }
.quality-bar span { display: block; height: 100%; background: var(--red-text); }
.table-wrap { overflow-x: auto; }
table { width: 100%; border-collapse: collapse; font-size: 13px; }
caption { text-align: left; padding: 14px 16px 0; font-size: 12px; color: var(--muted); line-height: 1.45; }
thead th { font-family: var(--font-mono); font-size: 9.5px; text-transform: uppercase; letter-spacing: .08em; color: var(--muted); font-weight: 500; text-align: left; padding: 10px 12px; border-bottom: 1px solid var(--line); white-space: nowrap; background: var(--surface); }
tbody td { padding: 10px 12px; border-bottom: 1px solid var(--line); vertical-align: top; }
tbody tr:nth-child(even) { background: var(--bg); }
tbody tr.is-selected { background: #F9E9EA; }
.num { text-align: right; font-variant-numeric: tabular-nums; white-space: nowrap; }
.muted { color: var(--muted); }
.table-note { padding: 10px 16px 14px; font-size: 12px; color: var(--muted); margin: 0; line-height: 1.45; }
.perf-kpis { margin: 0 0 16px; }
.plotly-graph-div { width: 100% !important; }
.modebar { opacity: .55; transition: opacity .15s ease; }
.card:hover .modebar { opacity: 1; }
footer { border-top: 1px solid var(--line); background: var(--surface); padding: 32px 0 40px; margin-top: 64px; }
.footer-grid { display: grid; grid-template-columns: 1.2fr .8fr; gap: 24px; }
footer p { margin: 0 0 8px; font-size: 12.5px; color: var(--muted); line-height: 1.5; }
footer strong { color: var(--fg); }
.footer-meta { font-family: var(--font-mono); font-size: 10px; text-transform: uppercase; letter-spacing: .08em; }
.sr-only { position: absolute; width: 1px; height: 1px; padding: 0; margin: -1px; overflow: hidden; clip: rect(0,0,0,0); white-space: nowrap; border: 0; }
@media (max-width: 1000px) {
  .kpis { grid-template-columns: repeat(3, minmax(0, 1fr)); }
  .cluster-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }
}
@media (max-width: 860px) {
  .hero-grid { grid-template-columns: 1fr; gap: 24px; }
  .grid-2, .grid-trend { grid-template-columns: 1fr; }
  .footer-grid { grid-template-columns: 1fr; }
}
@media (max-width: 760px) {
  .wrap { width: calc(100% - 32px); }
  .hero { padding-bottom: 32px; }
  .topbar { padding-bottom: 24px; }
  .topbar-meta { display: none; }
  h1 { font-size: clamp(34px, 10vw, 44px); }
  section { padding-top: 48px; }
  .kpis { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  .cluster-grid { grid-template-columns: 1fr; }
  .cluster-metrics { grid-template-columns: repeat(3, minmax(0, 1fr)); }
  .toc a { font-size: 12px; }
  .card { padding: 14px; }
  .card.chart { padding: 12px 6px 6px; }
  .modebar { display: none !important; }
}
@media (max-width: 420px) {
  .kpis { grid-template-columns: 1fr; }
}
@media (prefers-reduced-motion: reduce) {
  html { scroll-behavior: auto; }
  *, *::before, *::after { transition: none !important; animation: none !important; }
}
@media print {
  .toc, .period, .modebar, .skip { display: none !important; }
  body { background: #fff; }
  .card, .kpi, .cluster-card { break-inside: avoid; box-shadow: none; }
  section { break-inside: avoid; }
}
code { font-family: var(--font-mono); font-size: .92em; background: var(--pale); border-radius: 4px; padding: 1px 5px; }
</style>
<script>{{PLOTLYJS}}</script>
</head>
<body>
<a class="skip" href="#main">Saltar al contenido</a>
<div class="top-rule"></div>
<header class="hero">
  <div class="wrap">
    <div class="topbar">
      <div class="brand"><span class="brand-dot" aria-hidden="true"></span>Citi Bike · Movilidad urbana</div>
      <div class="topbar-meta">PGVD · Hito 3 · 2024</div>
    </div>
    <div class="hero-grid">
      <div>
        <p class="eyebrow">Demanda · flujo neto · clústeres</p>
        <h1>Dónde se mueve la bici y dónde falta.</h1>
        <p class="lead">{{SUBTITLE}}</p>
      </div>
      <div class="period">
        <label for="month-select">Periodo</label>
        <div class="select-wrap">
          <select id="month-select" aria-describedby="period-note">
            {{MONTH_OPTIONS}}
          </select>
        </div>
        <p class="period-note" id="period-note" aria-live="polite">{{PERIOD_NOTE}}</p>
      </div>
    </div>
    <div id="kpi-groups">
      {{KPI_GROUPS}}
    </div>
  </div>
</header>
<nav class="toc" aria-label="Secciones del panel">
  <div class="wrap">
    <a href="#panorama" class="active">Panorama</a>
    <a href="#mapa">Mapa</a>
    <a href="#demanda">Demanda</a>
    <a href="#estaciones">Estaciones</a>
    <a href="#rendimiento">Rendimiento y estabilidad</a>
  </div>
</nav>
<main id="main">
  <div class="wrap">
    <section id="panorama">
      <div class="section-head">
        <p class="eyebrow">01 · Panorama</p>
        <h2>El semestre, mes a mes</h2>
        <p class="lead">Dieciocho millones de viajes no se leen igual en enero que en junio. La serie muestra cuánto crece la demanda y la ficha resume la calidad del dato que alimenta todo el panel.</p>
      </div>
      <div class="grid-2 grid-trend">
        <div class="card chart">
          <div class="chart-head">
            <div>
              <h3>Viajes limpios por mes</h3>
              <p class="caption">Una barra por mes; la línea punteada es la media mensual.</p>
            </div>
          </div>
          <div class="plot">{{FIG_TREND}}</div>
        </div>
        <aside class="card">
          <h3>Ficha del periodo</h3>
          <p class="caption">Cifras verificadas de la ingesta y del clustering final.</p>
          <div class="facts">
            {{FACTS}}
          </div>
        </aside>
      </div>
      <div class="insight">{{INSIGHT_PANORAMA}}</div>
    </section>

    <section id="mapa">
      <div class="section-head">
        <p class="eyebrow">02 · Mapa</p>
        <h2>Dónde se concentra la actividad</h2>
        <p class="lead">Cada punto es una estación en su posición real. El color indica el clúster final del semestre y el tamaño, las salidas del periodo elegido. Pasa el cursor para ver el flujo neto; haz clic en la leyenda para aislar un grupo.</p>
      </div>
      <div class="card chart">
        <div class="chart-head">
          <div>
            <h3>Estaciones por clúster</h3>
            <p class="caption" id="map-period-note">{{MAP_NOTE}}</p>
          </div>
        </div>
        <div class="plot">{{FIG_MAP}}</div>
        <div class="map-note">
          <span>Sin teselas externas: las etiquetas de distrito son aproximadas y solo orientan.</span>
          <span>C3 es el clúster de déficit.</span>
        </div>
      </div>
      <h3 style="font-family:var(--font-display);font-weight:500;font-size:24px;letter-spacing:-.01em;margin:28px 0 4px;">Los seis grupos</h3>
      <p class="caption" style="margin:0 0 0;color:var(--muted);font-size:13px;">La agrupación es la final del semestre. Al cambiar el mes, las tarjetas muestran la actividad de ese mes dentro de cada grupo, no una nueva agrupación.</p>
      <div id="cluster-groups">
        {{CLUSTER_GROUPS}}
      </div>
      <div class="insight">{{INSIGHT_MAP}}</div>
    </section>

    <section id="demanda">
      <div class="section-head">
        <p class="eyebrow">03 · Demanda</p>
        <h2>La ciudad tiene dos relojes</h2>
        <p class="lead">Con el semestre elegido, cada fila es un mes; al elegir un mes, cada fila es un día. El selector de clúster ajusta la escala de color al grupo seleccionado para leer su perfil horario.</p>
      </div>
      <div class="card chart">
        <div class="chart-head">
          <div>
            <h3>Salidas por hora</h3>
            <p class="caption" id="demand-period-note">{{DEMAND_NOTE}}</p>
          </div>
        </div>
        <div class="cluster-toolbar" role="group" aria-label="Filtrar el heatmap por clúster">
          <span class="label">Clúster</span>
          <button type="button" class="chip" data-cluster="all" aria-pressed="true">Todas</button>
          {{CLUSTER_BUTTONS}}
        </div>
        <div class="plot">{{FIG_HEATMAP}}</div>
        <div class="map-note">
          <span id="cluster-note">{{CLUSTER_NOTE}}</span>
          <span>Hora local de Nueva York.</span>
        </div>
      </div>
      {{DEMAND_INSIGHTS}}
    </section>

    <section id="estaciones">
      <div class="section-head">
        <p class="eyebrow">04 · Estaciones</p>
        <h2>Quién empuja y quién recibe</h2>
        <p class="lead">Las estaciones con más salidas y los extremos de flujo neto. Las barras rojas pierden bicicletas; las oscuras acumulan llegadas. La vista cambia con el mes seleccionado.</p>
      </div>
      <div class="grid-2">
        <div class="card chart">
          <div class="chart-head">
            <div>
              <h3>Más salidas</h3>
              <p class="caption" id="top-dep-note">Top 12 del periodo.</p>
            </div>
          </div>
          <div class="plot">{{FIG_TOP_DEP}}</div>
        </div>
        <div class="card chart">
          <div class="chart-head">
            <div>
              <h3>Flujo neto extremo</h3>
              <p class="caption" id="top-net-note">Llegadas − salidas. Seis extremos por lado.</p>
            </div>
          </div>
          <div class="plot">{{FIG_TOP_NET}}</div>
        </div>
      </div>
      {{TOP_INSIGHTS}}
    </section>

    <section id="rendimiento">
      <div class="section-head">
        <p class="eyebrow">05 · Rendimiento y estabilidad</p>
        <h2>Qué costó y cuánto aguanta</h2>
        <p class="lead">Vista del semestre: el selector de mes no cambia estas mediciones, pero sí resalta el mes en las series de estabilidad. Los tiempos se midieron en una laptop con <code>local[2]</code> y driver de 2 GB.</p>
      </div>
      <div class="kpis perf-kpis">
        {{PERF_KPIS}}
      </div>
      <div class="grid-2">
        <div class="card chart">
          <div class="chart-head">
            <div>
              <h3>Tiempo por consulta</h3>
              <p class="caption">Spark es el motor principal; DuckDB es el baseline sobre los mismos datos.</p>
            </div>
          </div>
          <div class="plot">{{FIG_PERF_TIMES}}</div>
        </div>
        <div class="card chart">
          <div class="chart-head">
            <div>
              <h3>Optimización medida</h3>
              <p class="caption">Ganancia de tiempo de las variantes de F3-02. La barra gris de AQE queda cerca de 1×.</p>
            </div>
          </div>
          <div class="plot">{{FIG_GAINS}}</div>
        </div>
      </div>
      <div class="card table-card" style="margin-top:16px;">{{PERF_TABLE}}</div>
      <div class="insight">{{INSIGHT_PERFORMANCE}}</div>

      <h3 style="font-family:var(--font-display);font-weight:500;font-size:24px;letter-spacing:-.01em;margin:32px 0 4px;">Estabilidad del clustering</h3>
      <p class="caption" style="margin:0 0 16px;color:var(--muted);font-size:13px;">ARI mide cuánto se parece la agrupación mensual a la final. La persistencia mide cuántas de las 104 estaciones del déficit final vuelven a estar en déficit cada mes.</p>
      <div class="grid-2">
        <div class="card chart">
          <div class="chart-head">
            <div>
              <h3>ARI por mes</h3>
              <p class="caption">0 = azar; 1 = misma partición. La línea punteada es la media.</p>
            </div>
          </div>
          <div class="plot">{{FIG_ARI}}</div>
        </div>
        <div class="card chart">
          <div class="chart-head">
            <div>
              <h3>Persistencia del déficit</h3>
              <p class="caption">Estaciones del déficit final que siguen en déficit cada mes.</p>
            </div>
          </div>
          <div class="plot">{{FIG_PERSIST}}</div>
        </div>
      </div>
      <div class="grid-2" style="margin-top:16px;">
        <div class="card chart">
          <div class="chart-head">
            <div>
              <h3>Meses en déficit</h3>
              <p class="caption">Distribución de las 104 estaciones del déficit final, de 1 a 6 meses.</p>
            </div>
          </div>
          <div class="plot">{{FIG_HIST}}</div>
        </div>
        <div class="card">
          <h3>Resumen de estabilidad</h3>
          <p class="caption">Lectura conjunta de las seis corridas mensuales.</p>
          <div class="facts">{{STABILITY_SUMMARY}}</div>
        </div>
      </div>
      <div class="card table-card" style="margin-top:16px;">{{STABILITY_TABLE}}</div>
      <div class="insight">{{INSIGHT_STABILITY}}</div>

      <h3 style="font-family:var(--font-display);font-weight:500;font-size:24px;letter-spacing:-.01em;margin:32px 0 4px;">Elección de k y PCA</h3>
      <p class="caption" style="margin:0 0 16px;color:var(--muted);font-size:13px;">La silueta máxima no siempre es la mejor partición para rebalanceo. PCA se usa solo para visualización, no para entrenar.</p>
      <div class="grid-2">
        <div class="card chart">
          <div class="chart-head">
            <div>
              <h3>Silueta y SSE</h3>
              <p class="caption">Barrido k = 3..10. k = 6 es el menor que aísla el déficit.</p>
            </div>
          </div>
          <div class="plot">{{FIG_KSEL}}</div>
        </div>
        <div class="card chart">
          <div class="chart-head">
            <div>
              <h3>PCA 2D de estaciones</h3>
              <p class="caption">Cada punto es una estación; el color y el símbolo son el clúster final.</p>
            </div>
          </div>
          <div class="plot">{{FIG_PCA}}</div>
        </div>
      </div>
      <div class="insight">{{INSIGHT_KSELECTION}}</div>

      <div class="card table-card" style="margin-top:16px;">{{EXP_TABLE}}</div>
    </section>
  </div>
</main>
<footer>
  <div class="wrap">
    <div class="footer-grid">
      <div>
        <p><strong>Citi Bike · Movilidad urbana</strong> · Procesamiento de Grandes Volúmenes de Datos.</p>
        <p>Datos: Citi Bike Trip Data, enero–junio de 2024. Uso académico; no se redistribuye el dataset crudo. Un viaje de junio no tiene estación de llegada y queda fuera de los agregados por estación.</p>
        <p>Procesado con Spark 3.5.1 y DuckDB 1.1.3. Dashboard generado con Plotly {{PLOTLY_VERSION}}.</p>
      </div>
      <div>
        <p class="footer-meta">HTML autocontenido</p>
        <p>Fuentes, estilos, Plotly y datos van embebidos. No hay CDN, teselas ni peticiones de red.</p>
        <p class="footer-meta">Generado</p>
        <p>{{GENERATED}} desde <code>results/</code>.</p>
      </div>
    </div>
  </div>
</footer>
<script>const DASH = {{DASH_JSON}};</script>
<script>
(function () {
  "use strict";

  var state = { month: DASH.initialMonth || "all", cluster: "all" };
  var select = document.getElementById("month-select");
  var periodNote = document.getElementById("period-note");
  var mapPeriodNote = document.getElementById("map-period-note");
  var demandPeriodNote = document.getElementById("demand-period-note");
  var topDepNote = document.getElementById("top-dep-note");
  var topNetNote = document.getElementById("top-net-note");
  var clusterNote = document.getElementById("cluster-note");
  var clusterButtons = Array.prototype.slice.call(
    document.querySelectorAll("[data-cluster]")
  );

  function plotReady(id) {
    var element = document.getElementById(id);
    return !!(element && element.data && window.Plotly);
  }

  function colorForClusterLabels() {
    return DASH.clusterLabels || {};
  }

  function setStateGroups() {
    var groups = document.querySelectorAll(".state-group");
    for (var i = 0; i < groups.length; i += 1) {
      groups[i].hidden = groups[i].getAttribute("data-state-group") !== state.month;
    }
  }

  function setClusterButtons() {
    for (var i = 0; i < clusterButtons.length; i += 1) {
      var button = clusterButtons[i];
      button.setAttribute(
        "aria-pressed",
        button.getAttribute("data-cluster") === state.cluster ? "true" : "false"
      );
    }
  }

  function updateHeatmap() {
    if (!plotReady("fig-heatmap")) return;
    var data = DASH.demand[state.month];
    var key = state.cluster;
    var z = data.z[key] || data.z.all;
    var zmax = data.zmax[key] || data.zmax.all;
    Plotly.restyle(
      "fig-heatmap",
      { z: [z], zmax: zmax, y: [data.rows], hovertemplate: data.hovertemplate },
      [0]
    );
    Plotly.relayout("fig-heatmap", {
      "yaxis.title.text": data.rowTitle,
      "yaxis.autorange": "reversed",
      "yaxis.dtick": 1
    });
    var clusterLabel = DASH.clusterLabels[String(state.cluster)];
    if (state.cluster === "all") {
      clusterNote.textContent = "Todas las estaciones · " + data.caption;
    } else {
      clusterNote.textContent =
        "C" + state.cluster + " · " + clusterLabel + " · " + data.caption;
    }
  }

  function updateMap() {
    if (!plotReady("fig-map")) return;
    var data = DASH.map.states[state.month];
    Plotly.restyle(
      "fig-map",
      {
        "marker.size": data.sizes,
        "marker.opacity": data.opacity,
        customdata: data.customdata,
        hovertemplate: data.hovertemplate
      },
      DASH.map.traceIndices
    );
    mapPeriodNote.textContent = data.note;
  }

  function updateTopCharts() {
    var data = DASH.top[state.month];
    if (plotReady("fig-top-dep")) {
      Plotly.restyle(
        "fig-top-dep",
        {
          x: [data.departures.x],
          y: [data.departures.y],
          text: [data.departures.text],
          "marker.color": [data.departures.colors],
          customdata: [data.departures.customdata]
        },
        [0]
      );
      Plotly.relayout("fig-top-dep", {
        "xaxis.range": data.departures.range,
        "xaxis.autorange": false,
        "yaxis.autorange": true
      });
    }
    if (plotReady("fig-top-net")) {
      Plotly.restyle(
        "fig-top-net",
        {
          x: [data.net.x],
          y: [data.net.y],
          text: [data.net.text],
          "marker.color": [data.net.colors],
          customdata: [data.net.customdata]
        },
        [0]
      );
      Plotly.relayout("fig-top-net", {
        "xaxis.range": data.net.range,
        "xaxis.autorange": false,
        "yaxis.autorange": true
      });
    }
    topDepNote.textContent = "Top 12 de " + DASH.periodLabels[state.month] + ".";
    topNetNote.textContent =
      "Llegadas − salidas de " + DASH.periodLabels[state.month] + ". Seis extremos por lado.";
  }

  function updateTrend() {
    if (!plotReady("fig-trend")) return;
    Plotly.restyle(
      "fig-trend",
      { "marker.color": [DASH.trend.colors[state.month]] },
      [0]
    );
  }

  function updateStability() {
    var colors = DASH.stability.colors[state.month] || DASH.stability.colors.all;
    if (plotReady("fig-ari")) {
      Plotly.restyle("fig-ari", { "marker.color": [colors.ari] }, [0]);
    }
    if (plotReady("fig-persist")) {
      Plotly.restyle("fig-persist", { "marker.color": [colors.persistence] }, [0]);
    }
    var rows = document.querySelectorAll("#stability-table tbody tr");
    for (var i = 0; i < rows.length; i += 1) {
      rows[i].classList.toggle(
        "is-selected",
        rows[i].getAttribute("data-month") === state.month
      );
    }
  }

  function updateText() {
    periodNote.textContent = DASH.periodNotes[state.month];
    demandPeriodNote.textContent = DASH.demand[state.month].caption;
  }

  function applyMonth(month) {
    state.month = month;
    select.value = month;
    setStateGroups();
    updateText();
    updateHeatmap();
    updateMap();
    updateTopCharts();
    updateTrend();
    updateStability();
  }

  function applyCluster(cluster) {
    state.cluster = cluster;
    setClusterButtons();
    updateHeatmap();
  }

  select.addEventListener("change", function (event) {
    applyMonth(event.target.value);
  });

  for (var i = 0; i < clusterButtons.length; i += 1) {
    clusterButtons[i].addEventListener("click", function (event) {
      applyCluster(event.currentTarget.getAttribute("data-cluster"));
    });
  }

  var sections = Array.prototype.slice.call(document.querySelectorAll("main section"));
  var navLinks = Array.prototype.slice.call(document.querySelectorAll(".toc a"));
  if ("IntersectionObserver" in window) {
    var observer = new IntersectionObserver(
      function (entries) {
        entries.forEach(function (entry) {
          if (!entry.isIntersecting) return;
          var id = entry.target.getAttribute("id");
          navLinks.forEach(function (link) {
            link.classList.toggle(
              "active",
              link.getAttribute("href") === "#" + id
            );
          });
        });
      },
      { rootMargin: "-40% 0px -55% 0px", threshold: 0 }
    );
    sections.forEach(function (section) {
      observer.observe(section);
    });
  }

  window.addEventListener("load", function () {
    applyMonth(DASH.initialMonth || "all");
    setClusterButtons();
  });
})();
</script>
</body>
</html>
"""


def render_html(
    *,
    title: str,
    subtitle: str,
    month_options: str,
    period_note: str,
    kpi_groups: str,
    cluster_groups: str,
    demand_insights: str,
    top_insights: str,
    facts: str,
    perf_kpis: str,
    figures: dict[str, str],
    perf_table: str,
    experiment_table: str,
    stability_table: str,
    stability_summary: str,
    insights: dict[str, str],
    map_note: str,
    demand_note: str,
    cluster_note: str,
    cluster_buttons: str,
    plotly_version: str,
    plotlyjs: str,
    generated: str,
    dash_json: str,
    font_css: str,
) -> str:
    replacements = {
        "TITLE": title,
        "SUBTITLE": subtitle,
        "MONTH_OPTIONS": month_options,
        "PERIOD_NOTE": period_note,
        "KPI_GROUPS": kpi_groups,
        "CLUSTER_GROUPS": cluster_groups,
        "DEMAND_INSIGHTS": demand_insights,
        "TOP_INSIGHTS": top_insights,
        "FACTS": facts,
        "PERF_KPIS": perf_kpis,
        "FIG_TREND": figures["trend"],
        "FIG_MAP": figures["map"],
        "FIG_HEATMAP": figures["heatmap"],
        "FIG_TOP_DEP": figures["top_dep"],
        "FIG_TOP_NET": figures["top_net"],
        "FIG_PERF_TIMES": figures["perf_times"],
        "FIG_GAINS": figures["gains"],
        "FIG_ARI": figures["ari"],
        "FIG_PERSIST": figures["persist"],
        "FIG_HIST": figures["hist"],
        "FIG_KSEL": figures["ksel"],
        "FIG_PCA": figures["pca"],
        "PERF_TABLE": perf_table,
        "EXP_TABLE": experiment_table,
        "STABILITY_TABLE": stability_table,
        "STABILITY_SUMMARY": stability_summary,
        "INSIGHT_PANORAMA": insights["panorama"],
        "INSIGHT_MAP": insights["map"],
        "INSIGHT_PERFORMANCE": insights["performance"],
        "INSIGHT_STABILITY": insights["stability"],
        "INSIGHT_KSELECTION": insights["kselection"],
        "MAP_NOTE": map_note,
        "DEMAND_NOTE": demand_note,
        "CLUSTER_NOTE": cluster_note,
        "CLUSTER_BUTTONS": cluster_buttons,
        "PLOTLY_VERSION": plotly_version,
        "PLOTLYJS": plotlyjs,
        "GENERATED": generated,
        "DASH_JSON": dash_json,
        "FONT_CSS": font_css,
    }
    html = HTML_TEMPLATE
    for key, value in replacements.items():
        html = html.replace("{{" + key + "}}", value)
    leftovers = sorted(set(re.findall(r"\{\{[A-Z0-9_]+\}\}", html)))
    if leftovers:
        raise SystemExit(
            "Quedaron marcadores sin sustituir en la plantilla HTML: "
            + ", ".join(leftovers)
        )
    return html


def validate_html(html: str) -> None:
    lowered = html.lower()
    forbidden = ("pimiento", "pimiento labs")
    for word in forbidden:
        if word in lowered:
            raise SystemExit(f"El HTML contiene una referencia de marca no permitida: {word!r}")
    # El bundle de Plotly contiene URLs en cadenas internas; se excluyen los
    # bloques <script> para revisar solo recursos que el navegador cargaría.
    markup = re.sub(r"<script\b.*?</script>", "", html, flags=re.IGNORECASE | re.DOTALL)
    if re.search(r"<link[^>]*>", markup, re.IGNORECASE):
        raise SystemExit("El HTML contiene una etiqueta <link> externa.")
    if re.search(r"url\(\s*['\"]?https?://", markup, re.IGNORECASE):
        raise SystemExit("El HTML contiene una URL http en CSS.")
    if re.search(r"@import\s+(?:url\()?['\"]?https?://", markup, re.IGNORECASE):
        raise SystemExit("El HTML contiene un @import externo.")
    if re.search(r"(?:src|href)\s*=\s*['\"]https?://", markup, re.IGNORECASE):
        raise SystemExit("El HTML contiene un recurso externo en src/href.")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Genera el dashboard final del semestre a partir de results/."
    )
    parser.add_argument(
        "--results",
        type=Path,
        default=DEFAULT_RESULTS_DIR,
        help="Directorio de la corrida final del semestre.",
    )
    parser.add_argument(
        "--months-dir",
        type=Path,
        default=None,
        help="Directorio con las corridas mensuales; por defecto <results>/months.",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=DEFAULT_OUTPUT,
        help="Ruta del HTML de salida.",
    )
    parser.add_argument(
        "--month",
        default="all",
        help="Periodo inicial: 'all' o un mes AAAA-MM. El selector siempre incluye todo el semestre.",
    )
    parser.add_argument(
        "--quality",
        type=Path,
        default=None,
        help="CSV de calidad; por defecto <results>/quality.csv.",
    )
    return parser.parse_args()


def main() -> None:
    started = time.perf_counter()
    args = parse_args()
    results_dir = args.results.resolve()
    months_dir = (
        args.months_dir.resolve()
        if args.months_dir
        else (results_dir / "months").resolve()
    )
    output = args.out.resolve()
    quality_path = (
        args.quality.resolve() if args.quality else results_dir / "quality.csv"
    )

    for path in (
        quality_path,
        results_dir / "station_clusters.csv",
        results_dir / "cluster_profile.csv",
        results_dir / "clustering_metrics.csv",
        results_dir / "clustering_stability.csv",
        results_dir / "cluster_persistence.csv",
        results_dir / "demand_station_hour.csv",
        results_dir / "net_flow_station.csv",
        results_dir / "perf" / "initial.csv",
        results_dir / "perf" / "clustering.csv",
    ):
        if not path.is_file():
            raise SystemExit(
                f"Falta {path}. Ejecuta primero la corrida final del semestre: "
                "MONTH=all STAGES=queries,clustering,stability bash run.sh"
            )

    quality = load_quality(quality_path)
    months = quality["months"]
    initial = args.month or "all"
    if initial != "all" and initial not in months:
        raise SystemExit(
            f"El mes inicial {initial!r} no está en quality.csv. "
            f"Meses disponibles: {', '.join(months)}"
        )

    stations = load_final_stations(results_dir)
    profiles = load_profiles(results_dir)
    clusters = sorted(profiles)
    final_map = {station["station_id"]: station["cluster"] for station in stations}
    final_names = {
        station["station_id"]: station["station_name"] for station in stations
    }
    if len(final_map) != len(stations):
        raise SystemExit("station_clusters.csv tiene station_id duplicados.")
    if set(final_map.values()) != set(clusters):
        raise SystemExit("Los clústeres de las estaciones no coinciden con cluster_profile.csv.")

    stability = load_stability(results_dir)
    if [row["month"] for row in stability["rows"]] != months:
        raise SystemExit("clustering_stability.csv no cubre exactamente los meses de quality.csv.")
    monthly_info = load_monthly_info(months_dir, months)

    net_flow = load_net_flow(
        results_dir, final_map, final_names, clusters, months
    )
    demand = load_demand(
        results_dir, final_map, final_names, clusters, months, quality
    )
    perf_rows = load_perf(results_dir)
    clustering = load_clustering(results_dir)
    experiments = load_experiments(results_dir)

    trend = build_trend(quality)
    stability_data = build_stability_data(stability)
    map_data = build_map_data(
        stations, demand, net_flow, final_map, clusters, months
    )
    cluster_month = build_cluster_month_data(profiles, net_flow, months)
    kpis = build_kpis(
        quality,
        stations,
        profiles,
        demand,
        net_flow,
        stability,
        monthly_info,
        months,
    )
    top_combined = {}
    for state in ["all"] + months:
        top_combined[state] = {
            "departures": demand["top"][state]["departures"],
            "net": net_flow["top"][state],
        }
    insights = build_insights(
        quality,
        demand,
        top_combined,
        profiles,
        net_flow,
        stability,
        perf_rows,
        clustering,
        experiments,
        months,
    )

    period_notes = render_period_notes(months, quality)
    kpi_groups = render_kpi_groups(kpis, initial)
    cluster_groups = render_cluster_groups(cluster_month, initial)
    demand_insights = render_state_insights(insights["demand"], initial)
    top_insights = render_state_insights(insights["top"], initial)
    facts = build_facts(quality, stations, profiles, net_flow, demand)
    perf_kpis = render_perf_kpis(perf_rows, clustering, experiments)
    perf_table = render_perf_table(perf_rows)
    experiment_table = render_experiment_table(
        experiments["groups"], experiments.get("aqe")
    )
    stability_table = render_stability_table(
        stability, quality, monthly_info, initial
    )
    stability_summary = render_stability_summary(stability)

    cluster_buttons = "\n".join(
        f'<button type="button" class="chip" data-cluster="{cluster}" '
        f'aria-pressed="false">{cluster_short(cluster)}</button>'
        for cluster in clusters
    )

    figures = {
        "trend": render_figure(build_trend_figure(trend, initial), "fig-trend"),
        "map": render_figure(
            build_map_figure(map_data, stations, initial), "fig-map"
        ),
        "heatmap": render_figure(
            build_heatmap_figure(demand, initial, "all"), "fig-heatmap"
        ),
        "top_dep": render_figure(
            build_top_departures_figure(
                {"departures": demand["top"][initial]["departures"]}
            ),
            "fig-top-dep",
        ),
        "top_net": render_figure(
            build_top_net_figure({"net": net_flow["top"][initial]}), "fig-top-net"
        ),
        "perf_times": render_figure(
            build_perf_times_figure(perf_rows), "fig-perf-times"
        ),
        "gains": render_figure(
            build_gains_figure(experiments["groups"]), "fig-gains"
        ),
        "ari": render_figure(
            build_ari_figure(stability_data, initial), "fig-ari"
        ),
        "persist": render_figure(
            build_persistence_figure(stability_data, initial), "fig-persist"
        ),
        "hist": render_figure(
            build_histogram_figure(stability["summary"]["histogram"]), "fig-hist"
        ),
        "ksel": render_figure(build_kselection_figure(clustering), "fig-ksel"),
        "pca": render_figure(build_pca_figure(stations, clustering), "fig-pca"),
    }

    dash_json = json.dumps(
        {
            "initialMonth": initial,
            "months": months,
            "periodNotes": period_notes,
            "periodLabels": {
                "all": "todo el semestre",
                **{month: month_label(month).lower() for month in months},
            },
            "clusterLabels": {
                str(cluster): profile["label"] for cluster, profile in profiles.items()
            },
            "trend": {
                "colors": trend["colors"],
            },
            "demand": demand["states"],
            "top": {
                state: {
                    "departures": demand["top"][state]["departures"],
                    "net": net_flow["top"][state],
                }
                for state in ["all"] + months
            },
            "map": map_data,
            "stability": stability_data,
        },
        ensure_ascii=False,
        separators=(",", ":"),
    ).replace("</", "<\\/")

    subtitle = (
        f"{fmt_int(quality['totals']['clean_rows'])} viajes limpios entre enero y junio "
        f"de 2024. El panel cruza demanda, flujo neto y clústeres de estaciones para "
        f"decidir dónde reponer bicicletas y dónde retirarlas. El selector de periodo "
        f"actualiza las cuatro primeras vistas; el rendimiento y la estabilidad se "
        f"miden sobre el semestre."
    )

    html = render_html(
        title="Citi Bike · Demanda y rebalanceo · 2024",
        subtitle=subtitle,
        month_options=render_month_options(months, initial),
        period_note=period_notes[initial],
        kpi_groups=kpi_groups,
        cluster_groups=cluster_groups,
        demand_insights=demand_insights,
        top_insights=top_insights,
        facts=facts,
        perf_kpis=perf_kpis,
        figures=figures,
        perf_table=perf_table,
        experiment_table=experiment_table,
        stability_table=stability_table,
        stability_summary=stability_summary,
        insights=insights,
        map_note=map_data["states"][initial]["note"],
        demand_note=demand["states"][initial]["caption"],
        cluster_note=(
            "Todas las estaciones · " + demand["states"][initial]["caption"]
            if initial == "all"
            else "Todas · " + demand["states"][initial]["caption"]
        ),
        cluster_buttons=cluster_buttons,
        plotly_version=plotly.__version__,
        plotlyjs=po.get_plotlyjs(),
        generated=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        dash_json=dash_json,
        font_css=encode_fonts(),
    )
    validate_html(html)

    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(html, encoding="utf-8")

    elapsed = time.perf_counter() - started
    size_mb = output.stat().st_size / MIB
    print(f"{JOB_PREFIX}: dashboard generado en {output}")
    print(
        f"  {size_mb:.2f} MB · {fmt_int(demand['total'])} salidas · "
        f"{fmt_int(len(stations))} estaciones · {len(profiles)} clústeres"
    )
    print(
        f"  selector: semestre + {len(months)} meses · estado inicial: {initial} · "
        f"lectura de demanda: {demand['elapsed']:.2f} s · total: {elapsed:.2f} s"
    )
    print(
        f"  fuentes embebidas: Outfit, DM Sans, JetBrains Mono · "
        f"Plotly {plotly.__version__}"
    )
    print(
        f"  verificación: clean_rows={fmt_int(quality['totals']['clean_rows'])} · "
        f"flujo neto mensual=0 · ARI medio={stability['summary']['ari_mean']:.4f}"
    )


if __name__ == "__main__":
    main()
