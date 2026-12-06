#!/usr/bin/env python3
"""F3-01.3: k-means sobre estaciones y proyección PCA 2D.

Construye una tabla de estaciones a partir del Parquet limpio con estas
features:

    lat, lng, log1p(departures), net_flow_ratio, peak_share,
    weekend_share, ebike_share, mean_duration_min

Hay dos granularidades:

- ``--month AAAA-MM``: una fila por estación y mes (la de F2-04).
- ``--month all``: una fila por estación promediada en el semestre. Los
  conteos se dividen entre los meses activos de cada estación y las cuotas
  se calculan sobre los totales del periodo. Es la corrida final, más
  interpretable para rebalanceo. Los totales del perfil sí usan los totales
  reales del semestre.

En ambos casos se filtra por ``--min-trips`` viajes totales (salidas +
llegadas) y al menos una salida en la ventana; con ``--month all`` el umbral
se aplica al promedio mensual para que sea comparable con las corridas de un
mes. El requisito de salidas excluye depósitos operativos como ``SHOP MORGAN``
(0 salidas y 164 llegadas en junio), cuyas cuotas de salida no están definidas.
Luego se estandariza con
``StandardScaler`` y se prueba ``k`` en ``--k-min`` .. ``--k-max`` con KMeans
de MLlib. Para cada ``k`` calcula la SSE (codo) y la silueta. El ``k`` se elige
por defecto con la silueta máxima; ``--k N`` lo fija manualmente. Después
proyecta las features con PCA 2D y reporta la varianza explicada. PCA se usa
solo para visualización: el clustering se entrena sobre las features
estandarizadas completas.

Salidas:
    results/station_clusters.csv
    results/cluster_profile.csv
    results/clustering_metrics.csv
    results/clustering_pca.csv
    results/perf/clustering.csv

Uso:
    python src/clustering.py
    python src/clustering.py --month 2024-01
    python src/clustering.py --month 2024-01 --k 4
    python src/clustering.py --month all --k 6
    python src/clustering.py --month all --k-min 3 --k-max 10
"""

from __future__ import annotations

import argparse
import csv
import subprocess
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_INPUT_DIR = PROJECT_ROOT / "data" / "parquet" / "trips"
DEFAULT_RESULTS_DIR = PROJECT_ROOT / "results"

TIMEZONE = "America/New_York"
JOB_PREFIX = "F3-01.3"
MIB = 1024 * 1024

# Horas punta de un día laborable: mañana (7-9) y tarde (16-19). Nueva York.
PEAK_HOURS = (7, 8, 9, 16, 17, 18, 19)
BALANCE_THRESHOLD = 0.02
STRONG_BALANCE_THRESHOLD = 0.05

FEATURE_COLUMNS = [
    "lat",
    "lng",
    "log_departures",
    "net_flow_ratio",
    "peak_share",
    "weekend_share",
    "ebike_share",
    "mean_duration_min",
]

STATION_FIELDS = [
    "month",
    "station_id",
    "station_name",
    "months_active",
    "lat",
    "lng",
    "departures",
    "arrivals",
    "net_flow",
    "net_flow_ratio",
    "peak_share",
    "weekend_share",
    "ebike_share",
    "mean_duration_min",
    "cluster",
    "cluster_label",
    "recommendation",
    "pc1",
    "pc2",
]

PROFILE_FIELDS = [
    "cluster",
    "cluster_label",
    "stations",
    "departures",
    "arrivals",
    "net_flow",
    "net_flow_ratio",
    "departures_mean",
    "peak_share_mean",
    "weekend_share_mean",
    "ebike_share_mean",
    "mean_duration_min",
    "lat_mean",
    "lng_mean",
    "recommendation",
]

METRIC_FIELDS = [
    "k",
    "sse",
    "silhouette",
    "elbow_distance",
    "is_elbow",
    "is_best_silhouette",
    "chosen",
]

PCA_FIELDS = [
    "component",
    "explained_variance",
    "variance_ratio",
    "cumulative_ratio",
]

PERF_FIELDS = [
    "run_at_utc",
    "engine",
    "month",
    "station_grain",
    "window_months",
    "input_files",
    "input_rows",
    "input_mb",
    "input_partitions",
    "input_stations",
    "stations_kept",
    "stations_filtered",
    "departures_kept",
    "arrivals_kept",
    "departures_coverage",
    "min_trips",
    "feature_columns",
    "k_min",
    "k_max",
    "chosen_k",
    "selection_rule",
    "elbow_k",
    "silhouette_best_k",
    "sse",
    "silhouette",
    "pca_pc1_ratio",
    "pca_pc2_ratio",
    "pca_pc12_cumulative",
    "balance_threshold",
    "strong_balance_threshold",
    "seconds_features",
    "seconds_selection",
    "seconds_final",
    "seconds_total",
    "java_peak_rss_mb",
    "python_peak_rss_mb",
    "output_rows",
    "outputs",
    "notes",
]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="K-means y PCA de estaciones de Citi Bike."
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=DEFAULT_INPUT_DIR,
        help="Directorio raíz del Parquet particionado por start_month.",
    )
    parser.add_argument(
        "--results-dir",
        type=Path,
        default=DEFAULT_RESULTS_DIR,
        help="Directorio de resultados agregados.",
    )
    parser.add_argument(
        "--month",
        default="2024-01",
        help="Mes YYYY-MM a procesar, o 'all' para todas las particiones.",
    )
    parser.add_argument(
        "--min-trips",
        type=int,
        default=100,
        help=(
            "Mínimo de viajes totales (salidas + llegadas) por estación. "
            "Con --month all se aplica al promedio mensual."
        ),
    )
    parser.add_argument("--k-min", type=int, default=3)
    parser.add_argument("--k-max", type=int, default=10)
    parser.add_argument(
        "--k",
        default="auto",
        help="Número de clústeres o 'auto' para usar la silueta máxima.",
    )
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--driver-memory", default="2g")
    parser.add_argument("--shuffle-partitions", type=int, default=16)
    return parser.parse_args(argv)


def validate_month(value: str) -> str:
    value = value.strip()
    if value.lower() == "all":
        return "all"
    if (
        len(value) == 7
        and value[4] == "-"
        and value[:4].isdigit()
        and value[5:].isdigit()
    ):
        return value
    raise SystemExit(f"[error] Mes inválido: {value!r}. Usa YYYY-MM o 'all'.")


def validate_k(value: str, k_min: int, k_max: int) -> str | int:
    value = str(value).strip().lower()
    if value == "auto":
        return "auto"
    try:
        k = int(value)
    except ValueError as exc:
        raise SystemExit(
            f"[error] --k debe ser un entero o 'auto': {value!r}"
        ) from exc
    if k < 2:
        raise SystemExit("[error] --k debe ser >= 2")
    if not k_min <= k <= k_max:
        raise SystemExit(
            f"[error] --k={k} fuera del rango de búsqueda {k_min}..{k_max}"
        )
    return k


def input_files(input_dir: Path, month: str) -> list[Path]:
    if month == "all":
        files = sorted(input_dir.rglob("*.parquet"))
    else:
        files = sorted((input_dir / f"start_month={month}").rglob("*.parquet"))
    return [path for path in files if path.is_file()]


def count_parquet_rows(files: list[Path]) -> int:
    import pyarrow.parquet as pq

    return sum(pq.ParquetFile(str(path)).metadata.num_rows for path in files)


def java_rss_mb() -> float | None:
    """RSS de los procesos Java de Spark, leído con ``ps``."""
    try:
        output = subprocess.check_output(
            ["ps", "-eo", "rss,args"], text=True, stderr=subprocess.DEVNULL
        )
        total_kb = 0
        for line in output.splitlines()[1:]:
            parts = line.strip().split(None, 1)
            if len(parts) != 2:
                continue
            rss_kb, command = parts
            lowered = command.lower()
            if "java" in lowered and "spark" in lowered:
                total_kb += int(rss_kb)
        return round(total_kb / 1024, 1) if total_kb else None
    except (OSError, ValueError, subprocess.SubprocessError):
        return None


def self_rss_mb() -> float | None:
    """RSS del proceso Python actual, leído de /proc."""
    try:
        status = Path("/proc/self/status").read_text(encoding="utf-8")
        for line in status.splitlines():
            if line.startswith("VmRSS:"):
                return round(int(line.split()[1]) / 1024, 1)
    except (OSError, ValueError, IndexError):
        return None
    return None


class PeakSampler(threading.Thread):
    """Muestrea una función de memoria en segundo plano y guarda el máximo."""

    def __init__(self, sampler, interval: float = 0.2):
        super().__init__(daemon=True)
        self._sampler = sampler
        self._interval = interval
        self._stop_event = threading.Event()
        self.peak: float = 0.0

    def run(self) -> None:
        while not self._stop_event.wait(self._interval):
            value = self._sampler()
            if value:
                self.peak = max(self.peak, float(value))

    def stop(self) -> float:
        self._stop_event.set()
        self.join(timeout=2)
        value = self._sampler()
        if value:
            self.peak = max(self.peak, float(value))
        return round(self.peak, 1)


def build_spark(args: argparse.Namespace):
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("citibike-clustering-f3-01-3")
        .master(args.master)
        .config("spark.driver.memory", args.driver_memory)
        .config("spark.sql.session.timeZone", TIMEZONE)
        .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MILLIS")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_trips(spark, args: argparse.Namespace) -> "DataFrame":
    from pyspark.sql import functions as F

    trips = spark.read.parquet(str(args.input))
    if args.month != "all":
        trips = trips.filter(F.col("start_month") == args.month)
    # Poda explícita: solo las columnas que alimentan las features.
    return trips.select(
        "start_month",
        "started_at",
        "duration_sec",
        "rideable_type",
        "start_station_id",
        "start_station_name",
        "start_lat",
        "start_lng",
        "end_station_id",
        "end_station_name",
        "end_lat",
        "end_lng",
    )


def build_station_table(trips: "DataFrame") -> "DataFrame":
    """Una fila por estación con las features en unidades originales."""
    from pyspark.sql import functions as F

    hour = F.hour("started_at")
    dow = F.dayofweek("started_at")
    is_weekend = dow.isin(1, 7)
    is_peak = dow.between(2, 6) & hour.isin(*PEAK_HOURS)
    is_ebike = F.lower(F.col("rideable_type")) == "electric_bike"

    departures = (
        trips.select(
            F.col("start_month").alias("month"),
            F.coalesce(
                F.col("start_station_id"), F.col("start_station_name")
            ).alias("station_key"),
            F.col("start_station_id").alias("station_id"),
            F.col("start_station_name").alias("station_name"),
            F.col("start_lat").alias("lat"),
            F.col("start_lng").alias("lng"),
            is_peak.cast("int").alias("is_peak"),
            is_weekend.cast("int").alias("is_weekend"),
            is_ebike.cast("int").alias("is_ebike"),
            F.col("duration_sec"),
        )
        .groupBy("month", "station_key")
        .agg(
            F.first("station_id", ignorenulls=True).alias("dep_station_id"),
            F.first("station_name", ignorenulls=True).alias(
                "dep_station_name"
            ),
            F.avg("lat").alias("dep_lat"),
            F.avg("lng").alias("dep_lng"),
            F.count("*").alias("departures"),
            F.sum("is_peak").alias("peak_departures"),
            F.sum("is_weekend").alias("weekend_departures"),
            F.sum("is_ebike").alias("ebike_departures"),
            F.avg("duration_sec").alias("mean_duration_sec"),
        )
    )

    arrivals = (
        trips.select(
            F.col("start_month").alias("month"),
            F.coalesce(
                F.col("end_station_id"), F.col("end_station_name")
            ).alias("station_key"),
            F.col("end_station_id").alias("station_id"),
            F.col("end_station_name").alias("station_name"),
            F.col("end_lat").alias("lat"),
            F.col("end_lng").alias("lng"),
        )
        .groupBy("month", "station_key")
        .agg(
            F.first("station_id", ignorenulls=True).alias("arr_station_id"),
            F.first("station_name", ignorenulls=True).alias(
                "arr_station_name"
            ),
            F.avg("lat").alias("arr_lat"),
            F.avg("lng").alias("arr_lng"),
            F.count("*").alias("arrivals"),
        )
    )

    joined = departures.join(arrivals, ["month", "station_key"], "full_outer")
    joined = (
        joined.select(
            "month",
            "station_key",
            F.coalesce("dep_station_id", "arr_station_id").alias("station_id"),
            F.coalesce("dep_station_name", "arr_station_name").alias(
                "station_name"
            ),
            F.coalesce("dep_lat", "arr_lat").alias("lat"),
            F.coalesce("dep_lng", "arr_lng").alias("lng"),
            F.coalesce("departures", F.lit(0)).alias("departures"),
            F.coalesce("arrivals", F.lit(0)).alias("arrivals"),
            F.coalesce("peak_departures", F.lit(0)).alias("peak_departures"),
            F.coalesce("weekend_departures", F.lit(0)).alias(
                "weekend_departures"
            ),
            F.coalesce("ebike_departures", F.lit(0)).alias("ebike_departures"),
            F.coalesce("mean_duration_sec", F.lit(0.0)).alias(
                "mean_duration_sec"
            ),
        )
        .withColumn("total_trips", F.col("departures") + F.col("arrivals"))
        .withColumn("net_flow", F.col("arrivals") - F.col("departures"))
        .withColumn(
            "net_flow_ratio",
            F.when(
                F.col("total_trips") > 0,
                F.col("net_flow") / F.col("total_trips"),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "peak_share",
            F.when(
                F.col("departures") > 0,
                F.col("peak_departures") / F.col("departures"),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "weekend_share",
            F.when(
                F.col("departures") > 0,
                F.col("weekend_departures") / F.col("departures"),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "ebike_share",
            F.when(
                F.col("departures") > 0,
                F.col("ebike_departures") / F.col("departures"),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "mean_duration_min", F.col("mean_duration_sec") / 60.0
        )
        .withColumn("log_departures", F.log1p(F.col("departures")))
        .withColumn("departures_total", F.col("departures"))
        .withColumn("arrivals_total", F.col("arrivals"))
    )
    return joined


def aggregate_semester(table: "DataFrame") -> "DataFrame":
    """Colapsa estación-mes a una fila por estación con la media mensual.

    Los conteos de las features se dividen entre los meses activos de la
    estación (no entre 6) y las cuotas se calculan sobre los totales del
    periodo (media ponderada por viajes), no como promedio simple de las
    cuotas mensuales. Así una estación estacional no queda infravalorada.
    ``departures_total`` y ``arrivals_total`` conservan los totales reales
    para que el perfil del clúster cuadre con el semestre.
    """
    from pyspark.sql import functions as F

    monthly = table.groupBy("station_key").agg(
        F.first("station_id", ignorenulls=True).alias("station_id"),
        F.first("station_name", ignorenulls=True).alias("station_name"),
        F.avg("lat").alias("lat"),
        F.avg("lng").alias("lng"),
        F.count("*").alias("months_active"),
        F.sum("departures").alias("departures_total"),
        F.sum("arrivals").alias("arrivals_total"),
        F.sum("peak_departures").alias("peak_departures_total"),
        F.sum("weekend_departures").alias("weekend_departures_total"),
        F.sum("ebike_departures").alias("ebike_departures_total"),
        F.sum(
            F.when(
                F.col("departures") > 0,
                F.col("mean_duration_sec") * F.col("departures"),
            ).otherwise(F.lit(0.0))
        ).alias("duration_weighted_sec"),
    )

    months = F.col("months_active")
    departures = F.col("departures_total") / months
    arrivals = F.col("arrivals_total") / months
    total_trips = departures + arrivals
    duration_sec = F.when(
        F.col("departures_total") > 0,
        F.col("duration_weighted_sec") / F.col("departures_total"),
    ).otherwise(F.lit(0.0))

    return (
        monthly.withColumn("month", F.lit(None).cast("string"))
        .withColumn("departures", departures)
        .withColumn("arrivals", arrivals)
        .withColumn("peak_departures", F.col("peak_departures_total") / months)
        .withColumn(
            "weekend_departures", F.col("weekend_departures_total") / months
        )
        .withColumn("ebike_departures", F.col("ebike_departures_total") / months)
        .withColumn("mean_duration_sec", duration_sec)
        .withColumn("total_trips", total_trips)
        .withColumn("net_flow", arrivals - departures)
        .withColumn("net_flow_ratio", (arrivals - departures) / total_trips)
        .withColumn(
            "peak_share",
            F.when(
                F.col("departures_total") > 0,
                F.col("peak_departures_total") / F.col("departures_total"),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "weekend_share",
            F.when(
                F.col("departures_total") > 0,
                F.col("weekend_departures_total") / F.col("departures_total"),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "ebike_share",
            F.when(
                F.col("departures_total") > 0,
                F.col("ebike_departures_total") / F.col("departures_total"),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn("mean_duration_min", F.col("mean_duration_sec") / 60.0)
        .withColumn("log_departures", F.log1p(F.col("departures")))
        .select(
            "month",
            "station_key",
            "station_id",
            "station_name",
            "months_active",
            "lat",
            "lng",
            "departures",
            "arrivals",
            "peak_departures",
            "weekend_departures",
            "ebike_departures",
            "mean_duration_sec",
            "departures_total",
            "arrivals_total",
            "total_trips",
            "net_flow",
            "net_flow_ratio",
            "peak_share",
            "weekend_share",
            "ebike_share",
            "mean_duration_min",
            "log_departures",
        )
    )


def add_features(table: "DataFrame") -> "DataFrame":
    from pyspark.ml.feature import StandardScaler, VectorAssembler

    assembler = VectorAssembler(inputCols=FEATURE_COLUMNS, outputCol="raw_features")
    assembled = assembler.transform(table)
    scaler = StandardScaler(
        inputCol="raw_features",
        outputCol="features",
        withMean=True,
        withStd=True,
    )
    return scaler.fit(assembled).transform(assembled)


def elbow_metrics(metric_rows: list[dict]) -> None:
    """Marca el codo con la distancia máxima a la cuerda de la curva SSE."""
    if len(metric_rows) < 3:
        for row in metric_rows:
            row["elbow_distance"] = 0.0
            row["is_elbow"] = False
        return
    ks = [row["k"] for row in metric_rows]
    sses = [row["sse"] for row in metric_rows]
    k_span = ks[-1] - ks[0]
    sse_span = max(sses) - min(sses)
    if k_span == 0 or sse_span == 0:
        for row in metric_rows:
            row["elbow_distance"] = 0.0
            row["is_elbow"] = False
        return

    normalized = [
        ((k - ks[0]) / k_span, (sse - min(sses)) / sse_span)
        for k, sse in zip(ks, sses)
    ]
    x0, y0 = normalized[0]
    x1, y1 = normalized[-1]
    slope = (y1 - y0) / (x1 - x0)
    # La distancia perpendicular y la vertical difieren por el mismo factor
    # sqrt(1 + slope^2), así que el argmax es el mismo.
    distances = [
        abs(y - (y0 + slope * (x - x0))) for x, y in normalized
    ]
    best = max(range(len(distances)), key=distances.__getitem__)
    for index, row in enumerate(metric_rows):
        row["elbow_distance"] = round(distances[index], 6)
        row["is_elbow"] = index == best


def choose_k(metric_rows: list[dict], requested: str | int) -> tuple[int, str]:
    if requested != "auto":
        return int(requested), "manual"
    best = max(metric_rows, key=lambda row: (row["silhouette"], -row["k"]))
    return int(best["k"]), "auto-silueta"


def describe_cluster(
    departures_mean: float,
    net_flow_ratio: float,
    median_departures: float,
    balance_threshold: float,
) -> tuple[str, str]:
    demand = (
        "Alta demanda"
        if departures_mean >= median_departures
        else "Baja demanda"
    )
    strong = abs(net_flow_ratio) >= STRONG_BALANCE_THRESHOLD
    if net_flow_ratio <= -balance_threshold:
        balance = "déficit"
        if strong or departures_mean >= median_departures:
            action = "Prioridad alta: reponer bicicletas antes de la hora punta"
        else:
            action = "Reposición programada antes de la hora punta"
    elif net_flow_ratio >= balance_threshold:
        balance = "superávit"
        if strong or departures_mean >= median_departures:
            action = (
                "Prioridad alta: retirar bicicletas y liberar anclajes "
                "tras la hora punta"
            )
        else:
            action = "Retirada programada tras la hora punta"
    else:
        balance = "equilibrado"
        if departures_mean >= median_departures:
            action = "Vigilar en hora punta; sin acción estructural"
        else:
            action = "Sin acción prioritaria"
    return f"{demand} / {balance}", action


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


def relative_path(path: Path) -> str:
    try:
        return str(Path(path).resolve().relative_to(PROJECT_ROOT))
    except ValueError:
        return str(path)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    args.month = validate_month(args.month)
    if args.min_trips < 1:
        raise SystemExit("[error] --min-trips debe ser >= 1")
    if args.k_min < 2 or args.k_max < args.k_min:
        raise SystemExit("[error] Rango de k inválido")
    requested_k = validate_k(args.k, args.k_min, args.k_max)
    args.input = args.input.resolve()
    args.results_dir = args.results_dir.resolve()

    files = input_files(args.input, args.month)
    if not files:
        raise SystemExit(
            f"[error] No hay Parquet en {args.input} para month={args.month}"
        )
    input_rows = count_parquet_rows(files)
    input_bytes = sum(path.stat().st_size for path in files)
    print(
        f"[info] input={args.input} month={args.month} "
        f"files={len(files)} rows={input_rows:,}",
        flush=True,
    )

    run_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    run_started = time.perf_counter()
    java_sampler = PeakSampler(java_rss_mb)
    python_sampler = PeakSampler(self_rss_mb)
    java_sampler.start()
    python_sampler.start()

    spark = build_spark(args)
    try:
        from pyspark.ml.clustering import KMeans
        from pyspark.ml.evaluation import ClusteringEvaluator
        from pyspark.ml.feature import PCA
        from pyspark.ml.functions import vector_to_array
        from pyspark.sql import functions as F

        trips = read_trips(spark, args)
        input_partitions = trips.rdd.getNumPartitions()

        month_values = sorted(
            row["start_month"]
            for row in trips.select("start_month").distinct().collect()
        )
        window_months = len(month_values)
        if args.month == "all":
            period_label = (
                month_values[0]
                if window_months == 1
                else f"{month_values[0]}..{month_values[-1]}"
            )
            station_grain = "station-semester-mean-monthly"
        else:
            period_label = args.month
            station_grain = "station-month"

        features_started = time.perf_counter()
        table = build_station_table(trips)
        if args.month == "all":
            table = aggregate_semester(table).withColumn(
                "month", F.lit(period_label)
            )
        else:
            table = table.withColumn("months_active", F.lit(1))
        table.cache()
        input_stations = table.count()
        filtered = table.filter(
            (F.col("total_trips") >= args.min_trips)
            & (F.col("departures") > 0)
        )
        features = add_features(filtered)
        features.cache()
        stations_kept = features.count()
        # ``departures_total`` conserva el total real de la ventana, también
        # en la corrida de semestre donde ``departures`` es la media mensual.
        kept_totals = features.agg(
            F.sum("departures_total").alias("departures"),
            F.sum("arrivals_total").alias("arrivals"),
        ).first()
        departures_kept = int(kept_totals["departures"] or 0)
        arrivals_kept = int(kept_totals["arrivals"] or 0)
        seconds_features = time.perf_counter() - features_started
        print(
            f"[info] estaciones: {stations_kept:,} de {input_stations:,} "
            f"({station_grain}; filtro total_trips >= {args.min_trips}"
            f"{' viajes/mes' if args.month == 'all' else ' viajes'} "
            "y salidas > 0)",
            flush=True,
        )

        evaluator = ClusteringEvaluator(
            featuresCol="features",
            predictionCol="cluster",
            metricName="silhouette",
            distanceMeasure="squaredEuclidean",
        )

        selection_started = time.perf_counter()
        metric_rows: list[dict] = []
        models: dict[int, object] = {}
        for k in range(args.k_min, args.k_max + 1):
            spark.sparkContext.setJobDescription(f"{JOB_PREFIX}|kmeans-k{k}")
            started = time.perf_counter()
            model = KMeans(
                featuresCol="features",
                predictionCol="cluster",
                k=k,
                seed=args.seed,
                initMode="k-means||",
                maxIter=50,
                tol=1e-4,
            ).fit(features)
            predictions = model.transform(features)
            silhouette = float(evaluator.evaluate(predictions))
            sse = float(model.summary.trainingCost)
            models[k] = model
            metric_rows.append(
                {
                    "k": k,
                    "sse": sse,
                    "silhouette": silhouette,
                }
            )
            print(
                f"[k] k={k:2d}  sse={sse:12.2f}  "
                f"silueta={silhouette:.4f}  "
                f"({time.perf_counter() - started:.2f} s)",
                flush=True,
            )
        spark.sparkContext.setJobDescription("")
        seconds_selection = time.perf_counter() - selection_started

        elbow_metrics(metric_rows)
        elbow_k = next(
            (row["k"] for row in metric_rows if row["is_elbow"]),
            metric_rows[0]["k"],
        )
        silhouette_k = max(
            metric_rows, key=lambda row: (row["silhouette"], -row["k"])
        )["k"]
        chosen_k, selection_rule = choose_k(metric_rows, requested_k)
        for row in metric_rows:
            row["is_best_silhouette"] = row["k"] == silhouette_k
            row["chosen"] = row["k"] == chosen_k

        # PCA sobre las features estandarizadas completas: 2 componentes para
        # el mapa y todas para medir la varianza explicada.
        final_started = time.perf_counter()
        pca = PCA(
            k=len(FEATURE_COLUMNS),
            inputCol="features",
            outputCol="pca_features",
        ).fit(features)
        explained = pca.explainedVariance.toArray().tolist()
        total_variance = sum(explained)
        pca_rows: list[dict] = []
        cumulative = 0.0
        for index, variance in enumerate(explained, start=1):
            ratio = variance / total_variance if total_variance else 0.0
            cumulative += ratio
            pca_rows.append(
                {
                    "component": index,
                    "explained_variance": round(variance, 6),
                    "variance_ratio": round(ratio, 6),
                    "cumulative_ratio": round(cumulative, 6),
                }
            )

        final_model = models[chosen_k]
        predictions = final_model.transform(features)
        pca_predictions = pca.transform(predictions)
        pca_array = vector_to_array("pca_features")
        pca_predictions = (
            pca_predictions.withColumn("pca_array", pca_array)
            .withColumn("pc1", F.col("pca_array")[0])
            .withColumn("pc2", F.col("pca_array")[1])
            .drop("pca_array", "pca_features")
        )

        # Reetiqueta los clústeres por demanda media ascendente para que los
        # IDs sean estables entre ejecuciones.
        cluster_order = [
            row["cluster"]
            for row in pca_predictions.groupBy("cluster")
            .agg(F.avg("departures").alias("mean_departures"))
            .orderBy("mean_departures")
            .collect()
        ]
        relabel = None
        for new_id, old_id in enumerate(cluster_order):
            condition = F.col("cluster") == old_id
            relabel = (
                F.when(condition, new_id)
                if relabel is None
                else relabel.when(condition, new_id)
            )
        pca_predictions = pca_predictions.withColumn(
            "cluster", relabel.cast("int")
        )

        median_departures = float(
            features.stat.approxQuantile("departures", [0.5], 0.0)[0]
        )
        profile = (
            pca_predictions.groupBy("cluster")
            .agg(
                F.count("*").alias("stations"),
                F.sum("departures_total").alias("departures"),
                F.sum("arrivals_total").alias("arrivals"),
                F.sum(
                    F.col("arrivals_total") - F.col("departures_total")
                ).alias("net_flow"),
                F.avg("departures").alias("departures_mean"),
                F.avg("peak_share").alias("peak_share_mean"),
                F.avg("weekend_share").alias("weekend_share_mean"),
                F.avg("ebike_share").alias("ebike_share_mean"),
                F.avg("mean_duration_min").alias("mean_duration_min"),
                F.avg("lat").alias("lat_mean"),
                F.avg("lng").alias("lng_mean"),
            )
            .withColumn(
                "net_flow_ratio",
                F.col("net_flow")
                / (F.col("departures") + F.col("arrivals")),
            )
            .orderBy("cluster")
            .collect()
        )

        recommendations: dict[int, tuple[str, str]] = {}
        profile_rows: list[dict] = []
        for row in profile:
            cluster = int(row["cluster"])
            label, action = describe_cluster(
                float(row["departures_mean"]),
                float(row["net_flow_ratio"]),
                median_departures,
                BALANCE_THRESHOLD,
            )
            recommendations[cluster] = (label, action)
            profile_rows.append(
                {
                    "cluster": cluster,
                    "cluster_label": label,
                    "stations": int(row["stations"]),
                    "departures": int(row["departures"]),
                    "arrivals": int(row["arrivals"]),
                    "net_flow": int(row["net_flow"]),
                    "net_flow_ratio": round(float(row["net_flow_ratio"]), 6),
                    "departures_mean": round(float(row["departures_mean"]), 3),
                    "peak_share_mean": round(float(row["peak_share_mean"]), 6),
                    "weekend_share_mean": round(
                        float(row["weekend_share_mean"]), 6
                    ),
                    "ebike_share_mean": round(
                        float(row["ebike_share_mean"]), 6
                    ),
                    "mean_duration_min": round(
                        float(row["mean_duration_min"]), 3
                    ),
                    "lat_mean": round(float(row["lat_mean"]), 6),
                    "lng_mean": round(float(row["lng_mean"]), 6),
                    "recommendation": action,
                }
            )

        station_rows = []
        for row in (
            pca_predictions.select(
                "month",
                "station_id",
                "station_name",
                "months_active",
                F.round("lat", 6).alias("lat"),
                F.round("lng", 6).alias("lng"),
                "departures",
                "arrivals",
                "net_flow",
                F.round("net_flow_ratio", 6).alias("net_flow_ratio"),
                F.round("peak_share", 6).alias("peak_share"),
                F.round("weekend_share", 6).alias("weekend_share"),
                F.round("ebike_share", 6).alias("ebike_share"),
                F.round("mean_duration_min", 3).alias("mean_duration_min"),
                "cluster",
                F.round("pc1", 6).alias("pc1"),
                F.round("pc2", 6).alias("pc2"),
            )
            .orderBy(F.col("cluster"), F.col("departures").desc())
            .collect()
        ):
            values = row.asDict()
            cluster = int(values["cluster"])
            label, action = recommendations[cluster]
            values["cluster_label"] = label
            values["recommendation"] = action
            station_rows.append(values)
        seconds_final = time.perf_counter() - final_started
    finally:
        spark.stop()
        java_peak = java_sampler.stop()
        python_peak = python_sampler.stop()
        seconds_total = time.perf_counter() - run_started

    chosen_metric = next(row for row in metric_rows if row["chosen"])
    pca_pc1 = pca_rows[0]["variance_ratio"]
    pca_pc2 = pca_rows[1]["variance_ratio"]

    cluster_path = args.results_dir / "station_clusters.csv"
    profile_path = args.results_dir / "cluster_profile.csv"
    metrics_path = args.results_dir / "clustering_metrics.csv"
    pca_path = args.results_dir / "clustering_pca.csv"
    perf_path = args.results_dir / "perf" / "clustering.csv"

    write_csv(cluster_path, STATION_FIELDS, station_rows)
    write_csv(profile_path, PROFILE_FIELDS, profile_rows)
    write_csv(metrics_path, METRIC_FIELDS, metric_rows)
    write_csv(pca_path, PCA_FIELDS, pca_rows)
    write_csv(
        perf_path,
        PERF_FIELDS,
        [
            {
                "run_at_utc": run_at,
                "engine": "spark-mllib",
                "month": args.month,
                "station_grain": station_grain,
                "window_months": window_months,
                "input_files": len(files),
                "input_rows": input_rows,
                "input_mb": round(input_bytes / MIB, 2),
                "input_partitions": input_partitions,
                "input_stations": input_stations,
                "stations_kept": stations_kept,
                "stations_filtered": input_stations - stations_kept,
                "departures_kept": departures_kept,
                "arrivals_kept": arrivals_kept,
                "departures_coverage": (
                    round(departures_kept / input_rows, 6) if input_rows else ""
                ),
                "min_trips": args.min_trips,
                "feature_columns": ";".join(FEATURE_COLUMNS),
                "k_min": args.k_min,
                "k_max": args.k_max,
                "chosen_k": chosen_k,
                "selection_rule": selection_rule,
                "elbow_k": elbow_k,
                "silhouette_best_k": silhouette_k,
                "sse": round(chosen_metric["sse"], 3),
                "silhouette": round(chosen_metric["silhouette"], 6),
                "pca_pc1_ratio": pca_pc1,
                "pca_pc2_ratio": pca_pc2,
                "pca_pc12_cumulative": round(pca_pc1 + pca_pc2, 6),
                "balance_threshold": BALANCE_THRESHOLD,
                "strong_balance_threshold": STRONG_BALANCE_THRESHOLD,
                "seconds_features": round(seconds_features, 3),
                "seconds_selection": round(seconds_selection, 3),
                "seconds_final": round(seconds_final, 3),
                "seconds_total": round(seconds_total, 3),
                "java_peak_rss_mb": java_peak,
                "python_peak_rss_mb": python_peak,
                "output_rows": len(station_rows),
                "outputs": ";".join(
                    relative_path(path)
                    for path in (
                        cluster_path,
                        profile_path,
                        metrics_path,
                        pca_path,
                        perf_path,
                    )
                ),
                "notes": (
                    "Clustering sobre features estandarizadas; PCA solo "
                    "para visualización; clústeres reetiquetados por demanda "
                    f"media; codo con distancia a la cuerda; umbral de "
                    f"balance ±{BALANCE_THRESHOLD} y marcado "
                    f"±{STRONG_BALANCE_THRESHOLD}; granularidad "
                    f"{station_grain}; en la corrida de semestre los conteos "
                    "de las features se dividen entre los meses activos y "
                    "las cuotas se calculan sobre los totales; el perfil usa "
                    "los totales reales del periodo; se excluyen estaciones "
                    "sin salidas (depósitos operativos)."
                ),
            }
        ],
    )

    print(
        f"[ok] periodo={period_label} ({station_grain}) k={chosen_k} "
        f"({selection_rule}; codo={elbow_k}, mejor silueta={silhouette_k}) "
        f"sse={chosen_metric['sse']:.2f} "
        f"silueta={chosen_metric['silhouette']:.4f}",
        flush=True,
    )
    print(
        f"[ok] PCA: PC1={pca_pc1:.2%}, PC2={pca_pc2:.2%}, "
        f"acumulada={pca_pc1 + pca_pc2:.2%}",
        flush=True,
    )
    for row in profile_rows:
        print(
            f"[perfil] cluster={row['cluster']} "
            f"n={row['stations']:,} dep_media={row['departures_mean']:,.0f} "
            f"flujo={row['net_flow_ratio']:+.4f} "
            f"{row['cluster_label']} -> {row['recommendation']}",
            flush=True,
        )
    print(
        f"[ok] estaciones={len(station_rows):,} -> {cluster_path}",
        flush=True,
    )
    print(
        f"[ok] perfiles, métricas y PCA -> {profile_path.parent}",
        flush=True,
    )
    print(f"[ok] perf -> {perf_path}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
