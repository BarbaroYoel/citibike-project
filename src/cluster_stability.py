#!/usr/bin/env python3
"""F3-01.3: estabilidad del clustering final frente a las corridas mensuales.

Lee la corrida final (``results/``) y las corridas mensuales
(``results/months/AAAA-MM/``), todas con el mismo ``k``. Calcula:

- Silueta del k final y mejor k de cada mes (``clustering_metrics.csv``).
- ARI (adjusted Rand index) entre las etiquetas mensuales y las finales sobre
  las estaciones presentes en ambos conjuntos.
- Persistencia del clúster de déficit: Jaccard, persistencia (intersección /
  déficit final) y recall (intersección / déficit mensual) de las estaciones
  que caen en un clúster con flujo neto <= -umbral.
- Persistencia por estación en ``cluster_persistence.csv``.

Salidas:
    results/clustering_stability.csv
    results/cluster_persistence.csv

Uso:
    python3 src/cluster_stability.py
    python3 src/cluster_stability.py --results-dir results --months-dir results/months
"""

from __future__ import annotations

import argparse
import csv
import math
import re
import statistics
from collections import Counter
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_RESULTS_DIR = PROJECT_ROOT / "results"
DEFAULT_MONTHS_DIR = DEFAULT_RESULTS_DIR / "months"
BALANCE_THRESHOLD = 0.02
MONTH_RE = re.compile(r"^\d{4}-\d{2}$")

STABILITY_FIELDS = [
    "month",
    "stations_final",
    "stations_month",
    "matched_stations",
    "matched_share_final",
    "matched_share_month",
    "final_k",
    "silhouette_final_k",
    "best_k_month",
    "best_silhouette_month",
    "ari_final_vs_month",
    "deficit_stations_final",
    "deficit_stations_month",
    "deficit_intersection",
    "deficit_union",
    "deficit_jaccard",
    "deficit_persistence",
    "deficit_recall",
    "deficit_clusters_final",
    "deficit_clusters_month",
    "station_deficit_stations_final",
    "station_deficit_stations_month",
    "station_deficit_intersection",
    "station_deficit_union",
    "station_deficit_jaccard",
    "station_deficit_persistence",
    "station_deficit_recall",
]

PERSISTENCE_FIELDS = [
    "station_id",
    "station_name",
    "final_cluster",
    "final_label",
    "is_deficit_final",
    "months_present",
    "months_cluster_deficit",
    "cluster_deficit_share",
    "months_station_deficit",
    "station_deficit_share",
    "final_net_flow_ratio",
    "mean_month_net_flow_ratio",
]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Estabilidad del clustering final frente a los meses."
    )
    parser.add_argument(
        "--results-dir",
        type=Path,
        default=DEFAULT_RESULTS_DIR,
        help="Directorio de la corrida final (station_clusters.csv, etc.).",
    )
    parser.add_argument(
        "--months-dir",
        type=Path,
        default=DEFAULT_MONTHS_DIR,
        help="Directorio con las corridas mensuales AAAA-MM/.",
    )
    parser.add_argument(
        "--balance-threshold",
        type=float,
        default=BALANCE_THRESHOLD,
        help="Umbral de |flujo neto| para marcar déficit/superávit.",
    )
    return parser.parse_args(argv)


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def write_csv(path: Path, fieldnames: list[str], rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=fieldnames,
            extrasaction="ignore",
            lineterminator="\n",
        )
        writer.writeheader()
        for row in rows:
            writer.writerow({field: row.get(field, "") for field in fieldnames})


def read_stations(path: Path) -> dict[str, dict[str, str]]:
    stations: dict[str, dict[str, str]] = {}
    for row in read_csv(path):
        station_id = row.get("station_id", "").strip()
        if not station_id:
            continue
        if station_id in stations:
            raise SystemExit(f"[error] station_id duplicado en {path}: {station_id}")
        stations[station_id] = row
    return stations


def read_profiles(path: Path) -> dict[int, dict[str, str]]:
    return {int(row["cluster"]): row for row in read_csv(path)}


def read_metrics(path: Path) -> dict[int, dict[str, str]]:
    return {int(row["k"]): row for row in read_csv(path)}


def deficit_clusters(
    profiles: dict[int, dict[str, str]], threshold: float
) -> set[int]:
    return {
        cluster
        for cluster, row in profiles.items()
        if float(row["net_flow_ratio"]) <= -threshold
    }


def adjusted_rand_index(
    labels_a: list[int], labels_b: list[int]
) -> float | None:
    """ARI sin dependencias: permutación-invariante y corregido por azar."""
    n = len(labels_a)
    if n != len(labels_b):
        raise ValueError("Las listas de etiquetas deben tener igual longitud")
    if n < 2:
        return None

    contingency = Counter(zip(labels_a, labels_b))
    rows = Counter(labels_a)
    cols = Counter(labels_b)

    sum_cells = sum(math.comb(count, 2) for count in contingency.values())
    sum_rows = sum(math.comb(count, 2) for count in rows.values())
    sum_cols = sum(math.comb(count, 2) for count in cols.values())
    total = math.comb(n, 2)

    expected = sum_rows * sum_cols / total
    max_index = (sum_rows + sum_cols) / 2
    if max_index == expected:
        return 1.0
    return (sum_cells - expected) / (max_index - expected)


def ratio(numerator: int, denominator: int) -> float:
    return numerator / denominator if denominator else 0.0


def pct(value: float | None) -> str:
    return "—" if value is None else f"{value:.1%}"


def month_dirs(months_dir: Path) -> list[Path]:
    if not months_dir.is_dir():
        raise SystemExit(f"[error] No existe {months_dir}")
    return sorted(
        path
        for path in months_dir.iterdir()
        if path.is_dir()
        and MONTH_RE.match(path.name)
        and (path / "station_clusters.csv").is_file()
    )


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    results_dir = args.results_dir.resolve()
    months_dir = args.months_dir.resolve()

    final_stations_path = results_dir / "station_clusters.csv"
    final_profiles_path = results_dir / "cluster_profile.csv"
    final_metrics_path = results_dir / "clustering_metrics.csv"
    for path in (final_stations_path, final_profiles_path, final_metrics_path):
        if not path.is_file():
            raise SystemExit(f"[error] Falta {path}")

    final_stations = read_stations(final_stations_path)
    final_profiles = read_profiles(final_profiles_path)
    final_metrics = read_metrics(final_metrics_path)
    final_k = max(int(row["cluster"]) for row in final_stations.values()) + 1
    chosen = next(
        (row for row in final_metrics.values() if row.get("chosen") == "True"),
        None,
    )
    if chosen is not None and int(chosen["k"]) != final_k:
        print(
            f"[aviso] chosen={chosen['k']} en métricas pero hay {final_k} "
            "clústeres en station_clusters.csv",
            flush=True,
        )
    final_deficit = deficit_clusters(final_profiles, args.balance_threshold)
    final_deficit_ids = {
        station_id
        for station_id, row in final_stations.items()
        if int(row["cluster"]) in final_deficit
    }

    print(
        f"[info] final: estaciones={len(final_stations):,} k={final_k} "
        f"déficit={len(final_deficit_ids):,} "
        f"clústeres={sorted(final_deficit)}",
        flush=True,
    )

    months = month_dirs(months_dir)
    if not months:
        raise SystemExit(f"[error] No hay corridas mensuales en {months_dir}")

    stability_rows: list[dict] = []
    month_stations: dict[str, dict[str, dict[str, str]]] = {}
    month_deficit_ids: dict[str, set[str]] = {}
    month_station_deficit_ids: dict[str, set[str]] = {}

    for path in months:
        month = path.name
        stations = read_stations(path / "station_clusters.csv")
        profiles = read_profiles(path / "cluster_profile.csv")
        metrics = read_metrics(path / "clustering_metrics.csv")
        month_stations[month] = stations

        matched = sorted(set(final_stations) & set(stations))
        ari = None
        if matched:
            ari = adjusted_rand_index(
                [int(final_stations[sid]["cluster"]) for sid in matched],
                [int(stations[sid]["cluster"]) for sid in matched],
            )

        month_deficit = deficit_clusters(profiles, args.balance_threshold)
        deficit_ids = {
            station_id
            for station_id, row in stations.items()
            if int(row["cluster"]) in month_deficit
        }
        month_deficit_ids[month] = deficit_ids

        station_deficit_ids = {
            station_id
            for station_id, row in stations.items()
            if float(row["net_flow_ratio"]) <= -args.balance_threshold
        }
        month_station_deficit_ids[month] = station_deficit_ids

        intersection = final_deficit_ids & deficit_ids
        union = final_deficit_ids | deficit_ids
        station_intersection = final_deficit_ids & station_deficit_ids
        station_union = final_deficit_ids | station_deficit_ids

        metric_k = metrics.get(final_k)
        if metrics:
            best_metric = max(
                metrics.values(), key=lambda row: float(row["silhouette"])
            )
            best_k = int(best_metric["k"])
            best_silhouette = float(best_metric["silhouette"])
        else:
            best_k = None
            best_silhouette = None

        stability_rows.append(
            {
                "month": month,
                "stations_final": len(final_stations),
                "stations_month": len(stations),
                "matched_stations": len(matched),
                "matched_share_final": round(
                    ratio(len(matched), len(final_stations)), 6
                ),
                "matched_share_month": round(
                    ratio(len(matched), len(stations)), 6
                ),
                "final_k": final_k,
                "silhouette_final_k": (
                    round(float(metric_k["silhouette"]), 6)
                    if metric_k
                    else ""
                ),
                "best_k_month": best_k if best_k is not None else "",
                "best_silhouette_month": (
                    round(best_silhouette, 6)
                    if best_silhouette is not None
                    else ""
                ),
                "ari_final_vs_month": "" if ari is None else round(ari, 6),
                "deficit_stations_final": len(final_deficit_ids),
                "deficit_stations_month": len(deficit_ids),
                "deficit_intersection": len(intersection),
                "deficit_union": len(union),
                "deficit_jaccard": round(
                    ratio(len(intersection), len(union)), 6
                ),
                "deficit_persistence": round(
                    ratio(len(intersection), len(final_deficit_ids)), 6
                ),
                "deficit_recall": round(
                    ratio(len(intersection), len(deficit_ids)), 6
                ),
                "deficit_clusters_final": ";".join(
                    str(cluster) for cluster in sorted(final_deficit)
                ),
                "deficit_clusters_month": ";".join(
                    str(cluster) for cluster in sorted(month_deficit)
                ),
                "station_deficit_stations_final": len(final_deficit_ids),
                "station_deficit_stations_month": len(station_deficit_ids),
                "station_deficit_intersection": len(station_intersection),
                "station_deficit_union": len(station_union),
                "station_deficit_jaccard": round(
                    ratio(len(station_intersection), len(station_union)), 6
                ),
                "station_deficit_persistence": round(
                    ratio(len(station_intersection), len(final_deficit_ids)), 6
                ),
                "station_deficit_recall": round(
                    ratio(len(station_intersection), len(station_deficit_ids)), 6
                ),
            }
        )
        print(
            f"[mes {month}] estaciones={len(stations):,} "
            f"silueta(k={final_k})={pct(float(metric_k['silhouette']) if metric_k else None)} "
            f"mejor_k={best_k} ARI={ari:.4f} "
            f"clúster_déficit={len(deficit_ids):,} "
            f"jaccard={ratio(len(intersection), len(union)):.4f} "
            f"persistencia={ratio(len(intersection), len(final_deficit_ids)):.4f} "
            f"recall={ratio(len(intersection), len(deficit_ids)):.4f} | "
            f"estación_déficit={len(station_deficit_ids):,} "
            f"jaccard={ratio(len(station_intersection), len(station_union)):.4f} "
            f"persistencia={ratio(len(station_intersection), len(final_deficit_ids)):.4f} "
            f"recall={ratio(len(station_intersection), len(station_deficit_ids)):.4f}",
            flush=True,
        )

    stability_path = results_dir / "clustering_stability.csv"
    write_csv(stability_path, STABILITY_FIELDS, stability_rows)

    persistence_rows: list[dict] = []
    for station_id, final_row in final_stations.items():
        months_present = 0
        months_cluster_deficit = 0
        months_station_deficit = 0
        monthly_ratios: list[float] = []
        for month in sorted(month_stations):
            monthly_row = month_stations[month].get(station_id)
            if monthly_row is None:
                continue
            months_present += 1
            monthly_ratio = float(monthly_row["net_flow_ratio"])
            monthly_ratios.append(monthly_ratio)
            if station_id in month_deficit_ids.get(month, set()):
                months_cluster_deficit += 1
            if monthly_ratio <= -args.balance_threshold:
                months_station_deficit += 1

        persistence_rows.append(
            {
                "station_id": station_id,
                "station_name": final_row["station_name"],
                "final_cluster": int(final_row["cluster"]),
                "final_label": final_row["cluster_label"],
                "is_deficit_final": int(
                    int(final_row["cluster"]) in final_deficit
                ),
                "months_present": months_present,
                "months_cluster_deficit": months_cluster_deficit,
                "cluster_deficit_share": round(
                    ratio(months_cluster_deficit, months_present), 6
                ),
                "months_station_deficit": months_station_deficit,
                "station_deficit_share": round(
                    ratio(months_station_deficit, months_present), 6
                ),
                "final_net_flow_ratio": final_row["net_flow_ratio"],
                "mean_month_net_flow_ratio": (
                    round(statistics.fmean(monthly_ratios), 6)
                    if monthly_ratios
                    else ""
                ),
            }
        )

    persistence_rows.sort(
        key=lambda row: (
            -int(row["is_deficit_final"]),
            -float(row["station_deficit_share"]),
            -float(row["cluster_deficit_share"]),
            int(row["final_cluster"]),
            -int(row["months_present"]),
            row["station_id"],
        )
    )
    persistence_path = results_dir / "cluster_persistence.csv"
    write_csv(persistence_path, PERSISTENCE_FIELDS, persistence_rows)

    aris = [
        float(row["ari_final_vs_month"])
        for row in stability_rows
        if row["ari_final_vs_month"] != ""
    ]
    jaccards = [float(row["deficit_jaccard"]) for row in stability_rows]
    persistences = [float(row["deficit_persistence"]) for row in stability_rows]
    recalls = [float(row["deficit_recall"]) for row in stability_rows]
    station_jaccards = [
        float(row["station_deficit_jaccard"]) for row in stability_rows
    ]
    station_persistences = [
        float(row["station_deficit_persistence"]) for row in stability_rows
    ]
    station_recalls = [
        float(row["station_deficit_recall"]) for row in stability_rows
    ]
    print(
        f"[ok] ARI medio={statistics.fmean(aris):.4f} "
        f"(mín={min(aris):.4f}) · clúster: Jaccard medio="
        f"{statistics.fmean(jaccards):.4f}, persistencia media="
        f"{statistics.fmean(persistences):.4f}, recall medio="
        f"{statistics.fmean(recalls):.4f} · estación: Jaccard medio="
        f"{statistics.fmean(station_jaccards):.4f}, persistencia media="
        f"{statistics.fmean(station_persistences):.4f}, recall medio="
        f"{statistics.fmean(station_recalls):.4f}",
        flush=True,
    )
    station_shares = [
        float(row["station_deficit_share"])
        for row in persistence_rows
        if int(row["is_deficit_final"]) == 1 and row["months_present"] > 0
    ]
    if station_shares:
        print(
            f"[ok] {len(station_shares)} estaciones del déficit final: "
            f"persistencia individual media="
            f"{statistics.fmean(station_shares):.1%}, mediana="
            f"{statistics.median(station_shares):.1%}, "
            f"≥50% de meses={sum(share >= 0.5 for share in station_shares)}, "
            f"todos los meses={sum(share == 1.0 for share in station_shares)}",
            flush=True,
        )
    print(f"[ok] estabilidad -> {stability_path}", flush=True)
    print(f"[ok] persistencia -> {persistence_path}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
