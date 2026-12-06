#!/usr/bin/env python3
"""F3-01.2: consultas Spark, baseline DuckDB y agregados de demanda, flujo y OD.

Consulta 1 — demanda por estación, día y hora:
    agrupa los viajes por estación de salida, fecha y hora local de Nueva York
    y añade una ventana por día/hora con el total, la cuota y el ranking.

Consulta 2 — flujo neto por estación:
    calcula salidas y llegadas por estación y las une con un ``full outer join``
    para obtener ``net_flow = arrivals - departures``.

Consulta 3 — matriz origen–destino:
    agrupa los viajes por mes, estación de salida y estación de llegada.

Spark es el motor principal. DuckDB ejecuta las mismas consultas lógicas sobre
el mismo Parquet en un subproceso aparte para que la medición de memoria no se
contamine con la JVM de Spark.

Salidas:
    results/demand_station_hour.csv
    results/net_flow_station.csv
    results/od_matrix.csv
    results/perf/initial.csv
    results/perf/plans/{demand,net_flow,od_matrix}_spark.txt

Uso:
    python src/queries.py
    python src/queries.py --month 2024-01
    python src/queries.py --month all
"""

from __future__ import annotations

import argparse
import csv
import json
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_INPUT_DIR = PROJECT_ROOT / "data" / "parquet" / "trips"
DEFAULT_RESULTS_DIR = PROJECT_ROOT / "results"

TIMEZONE = "America/New_York"
JOB_PREFIX = "F3-01"
MIB = 1024 * 1024

CHECKSUM_COLUMNS = {
    "demand": ("departures", "day_hour_total"),
    "net_flow": ("departures", "arrivals", "net_flow"),
    "od_matrix": ("trips",),
}

PERF_FIELDS = [
    "run_at_utc",
    "engine",
    "query",
    "seconds",
    "input_rows",
    "input_files",
    "input_mb",
    "input_partitions",
    "output",
    "output_rows",
    "output_mb",
    "output_partitions",
    "result_partitions",
    "shuffle_partitions_config",
    "shuffle_exchanges",
    "shuffle_bytes_written",
    "shuffle_records_written",
    "shuffle_bytes_read",
    "shuffle_records_read",
    "java_peak_rss_mb",
    "python_peak_rss_mb",
    "spark_peak_execution_mb",
    "spark_disk_spill_mb",
    "check_rows",
    "check_departures",
    "check_day_hour_total",
    "check_arrivals",
    "check_net_flow",
    "check_trips",
    "checksum_match",
    "notes",
]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Consultas de demanda y flujo neto con Spark y baseline DuckDB."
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
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--driver-memory", default="2g")
    parser.add_argument("--shuffle-partitions", type=int, default=16)
    parser.add_argument(
        "--duckdb-threads",
        type=int,
        default=2,
        help="Hilos de DuckDB; se iguala a local[2] por defecto.",
    )
    parser.add_argument(
        "--duckdb-only",
        action="store_true",
        help=argparse.SUPPRESS,
    )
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


def input_files(input_dir: Path, month: str) -> list[Path]:
    if month == "all":
        files = sorted(input_dir.rglob("*.parquet"))
    else:
        files = sorted((input_dir / f"start_month={month}").rglob("*.parquet"))
    return [path for path in files if path.is_file()]


def parquet_glob(input_dir: Path, month: str) -> str:
    if month == "all":
        return str(input_dir / "start_month=*" / "*.parquet")
    return str(input_dir / f"start_month={month}" / "*.parquet")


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


def build_spark(args: argparse.Namespace, event_log_dir: Path):
    from pyspark.sql import SparkSession

    event_log_dir.mkdir(parents=True, exist_ok=True)
    spark = (
        SparkSession.builder.appName("citibike-queries-f2-03")
        .master(args.master)
        .config("spark.driver.memory", args.driver_memory)
        .config("spark.sql.session.timeZone", TIMEZONE)
        .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MILLIS")
        .config("spark.ui.showConsoleProgress", "false")
        # El event log permite recuperar particiones y shuffle reales por
        # consulta sin depender de la UI ni de la API REST.
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", event_log_dir.as_uri())
        .config("spark.eventLog.compress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_trips(spark, args: argparse.Namespace) -> "DataFrame":
    from pyspark.sql import functions as F

    trips = spark.read.parquet(str(args.input))
    if args.month != "all":
        trips = trips.filter(F.col("start_month") == args.month)
    # Poda explícita de columnas: solo se leen las necesarias para las dos
    # consultas.
    return trips.select(
        "started_at",
        "start_station_id",
        "start_station_name",
        "start_lat",
        "start_lng",
        "end_station_id",
        "end_station_name",
        "end_lat",
        "end_lng",
        "start_month",
    )


def build_demand(trips: "DataFrame") -> "DataFrame":
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    base = trips.select(
        F.col("start_month").alias("month"),
        F.to_date("started_at").alias("day"),
        F.hour("started_at").alias("hour"),
        F.coalesce(
            F.col("start_station_id"), F.col("start_station_name")
        ).alias("station_key"),
        F.col("start_station_id").alias("station_id"),
        F.col("start_station_name").alias("station_name"),
        F.col("start_lat").alias("lat"),
        F.col("start_lng").alias("lng"),
    )
    grouped = base.groupBy("month", "day", "hour", "station_key").agg(
        F.first("station_id", ignorenulls=True).alias("station_id"),
        F.first("station_name", ignorenulls=True).alias("station_name"),
        F.avg("lat").alias("lat"),
        F.avg("lng").alias("lng"),
        F.count("*").alias("departures"),
    )
    by_day_hour = Window.partitionBy("month", "day", "hour")
    return (
        grouped.withColumn(
            "day_hour_total", F.sum("departures").over(by_day_hour)
        )
        .withColumn(
            "station_share",
            F.round(
                F.col("departures") / F.col("day_hour_total"),
                6,
            ),
        )
        .withColumn(
            "rank_day_hour",
            F.row_number().over(
                by_day_hour.orderBy(
                    F.col("departures").desc(),
                    F.col("station_key").asc(),
                )
            ),
        )
        .select(
            "month",
            "day",
            "hour",
            "station_key",
            "station_id",
            "station_name",
            "lat",
            "lng",
            "departures",
            "day_hour_total",
            "station_share",
            "rank_day_hour",
        )
    )


def _station_totals(trips: "DataFrame", side: str) -> "DataFrame":
    from pyspark.sql import functions as F

    id_col = f"{side}_station_id"
    name_col = f"{side}_station_name"
    lat_col = f"{side}_lat"
    lng_col = f"{side}_lng"
    base = trips.select(
        F.col("start_month").alias("month"),
        F.coalesce(F.col(id_col), F.col(name_col)).alias("station_key"),
        F.col(id_col).alias("station_id"),
        F.col(name_col).alias("station_name"),
        F.col(lat_col).alias("lat"),
        F.col(lng_col).alias("lng"),
    )
    return base.groupBy("month", "station_key").agg(
        F.first("station_id", ignorenulls=True).alias("station_id"),
        F.first("station_name", ignorenulls=True).alias("station_name"),
        F.avg("lat").alias("lat"),
        F.avg("lng").alias("lng"),
        F.count("*").alias("trips"),
    )


def build_net_flow(trips: "DataFrame") -> "DataFrame":
    from pyspark.sql import functions as F

    departures = _station_totals(trips, "start").select(
        "month",
        "station_key",
        F.col("station_id").alias("dep_station_id"),
        F.col("station_name").alias("dep_station_name"),
        F.col("lat").alias("dep_lat"),
        F.col("lng").alias("dep_lng"),
        F.col("trips").alias("departures"),
    )
    arrivals = _station_totals(trips, "end").select(
        "month",
        "station_key",
        F.col("station_id").alias("arr_station_id"),
        F.col("station_name").alias("arr_station_name"),
        F.col("lat").alias("arr_lat"),
        F.col("lng").alias("arr_lng"),
        F.col("trips").alias("arrivals"),
    )
    joined = departures.join(arrivals, ["month", "station_key"], "full_outer")
    return (
        joined.select(
            "month",
            "station_key",
            F.coalesce("dep_station_id", "arr_station_id").alias("station_id"),
            F.coalesce("dep_station_name", "arr_station_name").alias(
                "station_name"
            ),
            F.coalesce("dep_lat", "arr_lat").alias("lat"),
            F.coalesce("dep_lng", "arr_lng").alias("lng"),
            F.coalesce(F.col("departures"), F.lit(0)).alias("departures"),
            F.coalesce(F.col("arrivals"), F.lit(0)).alias("arrivals"),
        )
        .withColumn("net_flow", F.col("arrivals") - F.col("departures"))
        .withColumn("total_trips", F.col("arrivals") + F.col("departures"))
        .withColumn(
            "net_flow_ratio",
            F.when(
                F.col("total_trips") > 0,
                F.round(F.col("net_flow") / F.col("total_trips"), 6),
            ).otherwise(F.lit(0.0)),
        )
    )


def build_od(trips: "DataFrame") -> "DataFrame":
    """Matriz origen–destino por mes y par de estaciones."""
    from pyspark.sql import functions as F

    base = trips.select(
        F.col("start_month").alias("month"),
        F.coalesce(
            F.col("start_station_id"), F.col("start_station_name")
        ).alias("start_key"),
        F.col("start_station_id").alias("start_station_id"),
        F.col("start_station_name").alias("start_station_name"),
        F.coalesce(
            F.col("end_station_id"), F.col("end_station_name")
        ).alias("end_key"),
        F.col("end_station_id").alias("end_station_id"),
        F.col("end_station_name").alias("end_station_name"),
    )
    grouped = base.groupBy("month", "start_key", "end_key").agg(
        F.first("start_station_id", ignorenulls=True).alias("start_station_id"),
        F.first("start_station_name", ignorenulls=True).alias(
            "start_station_name"
        ),
        F.first("end_station_id", ignorenulls=True).alias("end_station_id"),
        F.first("end_station_name", ignorenulls=True).alias(
            "end_station_name"
        ),
        F.count("*").alias("trips"),
    )
    return grouped.select(
        "month",
        "start_station_id",
        "start_station_name",
        "end_station_id",
        "end_station_name",
        "trips",
    )


def count_csv_rows(path: Path) -> int:
    with path.open("rb") as handle:
        return max(sum(1 for _ in handle) - 1, 0)


def write_single_csv(
    spark,
    df: "DataFrame",
    label: str,
    output_path: Path,
) -> dict:
    """Ejecuta una consulta Spark y deja un único CSV con cabecera."""
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_dir = output_path.parent / f".tmp-{label}"
    if tmp_dir.exists():
        shutil.rmtree(tmp_dir)

    # getNumPartitions planifica el DataFrame; se hace antes de etiquetar el
    # job para que no se mezcle con las métricas de la escritura.
    result_partitions = df.rdd.getNumPartitions()
    spark.sparkContext.setJobDescription(f"{JOB_PREFIX}|{label}|spark")
    sampler = PeakSampler(java_rss_mb)
    sampler.start()
    started = time.perf_counter()
    try:
        (
            df.coalesce(1)
            .write.mode("overwrite")
            .option("header", "true")
            .option("emptyValue", "")
            .csv(str(tmp_dir))
        )
    finally:
        seconds = time.perf_counter() - started
        java_peak = sampler.stop()
        spark.sparkContext.setJobDescription("")

    part_files = sorted(tmp_dir.glob("part-*.csv"))
    if not part_files:
        raise RuntimeError(f"[error] Spark no escribió CSV para {label}")

    output_path.unlink(missing_ok=True)
    if len(part_files) == 1:
        shutil.move(str(part_files[0]), str(output_path))
    else:
        # coalesce(1) debería dejar un solo archivo; se concatenan por si
        # alguna partición vacía genera más de uno.
        with output_path.open("w", newline="", encoding="utf-8") as out:
            for index, part in enumerate(part_files):
                with part.open(newline="", encoding="utf-8") as handle:
                    header = handle.readline()
                    if index == 0:
                        out.write(header)
                    shutil.copyfileobj(handle, out)
    shutil.rmtree(tmp_dir, ignore_errors=True)

    return {
        "label": label,
        "seconds": seconds,
        "output_rows": count_csv_rows(output_path),
        "output_bytes": output_path.stat().st_size,
        "output_path": output_path,
        "result_partitions": result_partitions,
        "java_peak_rss_mb": java_peak,
    }


def _final_plan_section(plan: str) -> str:
    marker = "== Final Plan =="
    if marker not in plan:
        return plan.strip()
    section = plan.split(marker, 1)[1]
    if "== Initial Plan ==" in section:
        section = section.split("== Initial Plan ==", 1)[0]
    return section.strip()


def parse_spark_event_log(
    event_log_dir: Path, job_prefix: str = JOB_PREFIX
) -> dict[str, dict]:
    """Agrega shuffle, particiones y plan final por consulta del event log."""
    events: list[dict] = []
    for path in sorted(event_log_dir.glob("*")):
        if not path.is_file():
            continue
        with path.open(encoding="utf-8", errors="replace") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                try:
                    events.append(json.loads(line))
                except json.JSONDecodeError:
                    continue

    labels_by_sql: dict[str, set[str]] = defaultdict(set)
    stages_by_sql: dict[str, set[int]] = defaultdict(set)
    plans: dict[str, str] = {}

    for event in events:
        name = event.get("Event", "")
        if name == "SparkListenerJobStart":
            props = event.get("Properties") or {}
            sql_id = props.get("spark.sql.execution.id")
            if sql_id is None:
                continue
            sql_id = str(sql_id)
            stages_by_sql[sql_id].update(event.get("Stage IDs") or [])
            description = props.get("spark.job.description", "") or ""
            if description.startswith(f"{job_prefix}|"):
                parts = description.split("|")
                if len(parts) >= 2:
                    labels_by_sql[sql_id].add(parts[1])
        elif "SQLAdaptiveExecutionUpdate" in name:
            execution_id = event.get("executionId")
            plan = event.get("physicalPlanDescription")
            if execution_id is not None and plan:
                # El último update de AQE contiene el plan final.
                plans[str(execution_id)] = plan
        elif "SQLExecutionStart" in name:
            execution_id = event.get("executionId")
            plan = event.get("physicalPlanDescription")
            if execution_id is not None and plan:
                plans.setdefault(str(execution_id), plan)

    stage_accum: dict[int, dict[str, int]] = {}
    for event in events:
        if event.get("Event") != "SparkListenerStageCompleted":
            continue
        info = event.get("Stage Info") or {}
        stage_id = info.get("Stage ID")
        if stage_id is None:
            continue
        accum = {}
        for item in info.get("Accumulables") or []:
            metric = item.get("Name", "")
            if metric.startswith("internal.metrics."):
                accum[metric] = int(item.get("Value", 0) or 0)
        stage_accum[int(stage_id)] = accum

    sql_ids_by_label: dict[str, set[str]] = defaultdict(set)
    for sql_id, labels in labels_by_sql.items():
        for label in labels:
            sql_ids_by_label[label].add(sql_id)

    result: dict[str, dict] = {}
    for label, sql_ids in sql_ids_by_label.items():
        stage_ids: set[int] = set()
        for sql_id in sql_ids:
            stage_ids.update(stages_by_sql.get(sql_id, set()))

        totals: dict[str, int] = defaultdict(int)
        for stage_id in stage_ids:
            for metric, value in stage_accum.get(stage_id, {}).items():
                totals[metric] += value

        peak_execution_bytes = max(
            (
                stage_accum.get(stage_id, {}).get(
                    "internal.metrics.peakExecutionMemory", 0
                )
                for stage_id in stage_ids
            ),
            default=0,
        )
        final_plan = ""
        for sql_id in sorted(sql_ids, key=lambda value: int(value)):
            plan = plans.get(sql_id)
            if plan:
                final_plan += _final_plan_section(plan) + "\n"

        result[label] = {
            "sql_executions": sorted(int(value) for value in sql_ids),
            "stages": len(stage_ids),
            "shuffle_exchanges": final_plan.count("Exchange ("),
            "shuffle_bytes_written": totals.get(
                "internal.metrics.shuffle.write.bytesWritten", 0
            ),
            "shuffle_records_written": totals.get(
                "internal.metrics.shuffle.write.recordsWritten", 0
            ),
            "shuffle_bytes_read": totals.get(
                "internal.metrics.shuffle.read.localBytesRead", 0
            )
            + totals.get("internal.metrics.shuffle.read.remoteBytesRead", 0),
            "shuffle_records_read": totals.get(
                "internal.metrics.shuffle.read.recordsRead", 0
            ),
            "input_bytes_read": totals.get(
                "internal.metrics.input.bytesRead", 0
            ),
            "peak_execution_bytes": peak_execution_bytes,
            "disk_spill_bytes": totals.get(
                "internal.metrics.diskBytesSpilled", 0
            ),
            "final_plan": final_plan.strip(),
        }
    return result


def run_spark_pipeline(
    args: argparse.Namespace,
) -> tuple[list[dict], dict[str, dict], int]:
    event_log_dir = args.results_dir / "perf" / "_spark-events"
    if event_log_dir.exists():
        shutil.rmtree(event_log_dir)
    event_log_dir.mkdir(parents=True, exist_ok=True)

    spark = build_spark(args, event_log_dir)
    runs: list[dict] = []
    try:
        trips = read_trips(spark, args)
        input_partitions = trips.rdd.getNumPartitions()
        demand = build_demand(trips)
        net_flow = build_net_flow(trips)
        od_matrix = build_od(trips)
        runs.append(
            write_single_csv(
                spark,
                demand,
                "demand",
                args.results_dir / "demand_station_hour.csv",
            )
        )
        runs.append(
            write_single_csv(
                spark,
                net_flow,
                "net_flow",
                args.results_dir / "net_flow_station.csv",
            )
        )
        runs.append(
            write_single_csv(
                spark,
                od_matrix,
                "od_matrix",
                args.results_dir / "od_matrix.csv",
            )
        )
    finally:
        spark.stop()

    metrics = parse_spark_event_log(event_log_dir)
    plans_dir = args.results_dir / "perf" / "plans"
    plans_dir.mkdir(parents=True, exist_ok=True)
    for label, values in metrics.items():
        if values.get("final_plan"):
            (plans_dir / f"{label}_spark.txt").write_text(
                values["final_plan"] + "\n", encoding="utf-8"
            )
    shutil.rmtree(event_log_dir, ignore_errors=True)
    return runs, metrics, input_partitions


def demand_sql(glob: str) -> str:
    return f"""
WITH base AS (
    SELECT
        start_month AS month,
        CAST(started_at AS DATE) AS day,
        CAST(date_part('hour', started_at) AS INTEGER) AS hour,
        COALESCE(start_station_id, start_station_name) AS station_key,
        start_station_id AS station_id,
        start_station_name AS station_name,
        start_lat AS lat,
        start_lng AS lng
    FROM read_parquet('{glob}')
),
grouped AS (
    SELECT
        month, day, hour, station_key,
        any_value(station_id) AS station_id,
        any_value(station_name) AS station_name,
        avg(lat) AS lat,
        avg(lng) AS lng,
        count(*) AS departures
    FROM base
    GROUP BY month, day, hour, station_key
),
with_totals AS (
    SELECT *,
        sum(departures) OVER (PARTITION BY month, day, hour) AS day_hour_total
    FROM grouped
)
SELECT
    month, day, hour, station_key, station_id, station_name, lat, lng,
    departures,
    day_hour_total,
    round(CAST(departures AS DOUBLE) / day_hour_total, 6) AS station_share,
    row_number() OVER (
        PARTITION BY month, day, hour
        ORDER BY departures DESC, station_key
    ) AS rank_day_hour
FROM with_totals
""".strip()


def net_flow_sql(glob: str) -> str:
    return f"""
WITH base AS (
    SELECT
        start_month AS month,
        COALESCE(start_station_id, start_station_name) AS station_key,
        start_station_id AS station_id,
        start_station_name AS station_name,
        start_lat AS lat,
        start_lng AS lng,
        'departure' AS direction
    FROM read_parquet('{glob}')
    UNION ALL
    SELECT
        start_month AS month,
        COALESCE(end_station_id, end_station_name) AS station_key,
        end_station_id AS station_id,
        end_station_name AS station_name,
        end_lat AS lat,
        end_lng AS lng,
        'arrival' AS direction
    FROM read_parquet('{glob}')
),
grouped AS (
    SELECT
        month, station_key,
        any_value(CASE WHEN direction = 'departure' THEN station_id END) AS dep_station_id,
        any_value(CASE WHEN direction = 'arrival' THEN station_id END) AS arr_station_id,
        any_value(CASE WHEN direction = 'departure' THEN station_name END) AS dep_station_name,
        any_value(CASE WHEN direction = 'arrival' THEN station_name END) AS arr_station_name,
        avg(CASE WHEN direction = 'departure' THEN lat END) AS dep_lat,
        avg(CASE WHEN direction = 'arrival' THEN lat END) AS arr_lat,
        avg(CASE WHEN direction = 'departure' THEN lng END) AS dep_lng,
        avg(CASE WHEN direction = 'arrival' THEN lng END) AS arr_lng,
        count(*) FILTER (WHERE direction = 'departure') AS departures,
        count(*) FILTER (WHERE direction = 'arrival') AS arrivals
    FROM base
    GROUP BY month, station_key
)
SELECT
    month, station_key,
    COALESCE(dep_station_id, arr_station_id) AS station_id,
    COALESCE(dep_station_name, arr_station_name) AS station_name,
    COALESCE(dep_lat, arr_lat) AS lat,
    COALESCE(dep_lng, arr_lng) AS lng,
    departures, arrivals,
    arrivals - departures AS net_flow,
    arrivals + departures AS total_trips,
    CASE WHEN arrivals + departures > 0
         THEN round(CAST(arrivals - departures AS DOUBLE) / (arrivals + departures), 6)
         ELSE 0.0 END AS net_flow_ratio
FROM grouped
""".strip()


def od_matrix_sql(glob: str) -> str:
    return f"""
WITH base AS (
    SELECT
        start_month AS month,
        COALESCE(start_station_id, start_station_name) AS start_key,
        start_station_id,
        start_station_name,
        COALESCE(end_station_id, end_station_name) AS end_key,
        end_station_id,
        end_station_name
    FROM read_parquet('{glob}')
)
SELECT
    month,
    any_value(start_station_id) AS start_station_id,
    any_value(start_station_name) AS start_station_name,
    any_value(end_station_id) AS end_station_id,
    any_value(end_station_name) AS end_station_name,
    count(*) AS trips
FROM base
GROUP BY month, start_key, end_key
""".strip()


def duckdb_checksums(con, table: str, label: str) -> tuple[int, ...]:
    columns = CHECKSUM_COLUMNS[label]
    sums = ", ".join(f"coalesce(sum({column}), 0)" for column in columns)
    row = con.execute(
        f"SELECT count(*), {sums} FROM {table}"
    ).fetchone()
    return tuple(int(value) for value in row)


def _quote_sql_path(path: Path) -> str:
    return str(path).replace("'", "''")


def run_duckdb_baseline(args: argparse.Namespace) -> list[dict]:
    import duckdb

    glob = parquet_glob(args.input, args.month)
    con = duckdb.connect()
    con.execute("SET TimeZone='America/New_York'")
    con.execute(f"SET threads={args.duckdb_threads}")
    con.execute("SET memory_limit='2GB'")

    input_rows = int(
        con.execute(f"SELECT count(*) FROM read_parquet('{glob}')").fetchone()[0]
    )
    runs: list[dict] = []
    for label, sql in (
        ("demand", demand_sql(glob)),
        ("net_flow", net_flow_sql(glob)),
        ("od_matrix", od_matrix_sql(glob)),
    ):
        table = f"f3_01_{label}"
        tmp_dir = Path(tempfile.mkdtemp(prefix=f"citibike-{label}-"))
        tmp_path = tmp_dir / f"{label}.csv"
        sampler = PeakSampler(self_rss_mb)
        sampler.start()
        started = time.perf_counter()
        try:
            con.execute(f"DROP TABLE IF EXISTS {table}")
            con.execute(f"CREATE TEMP TABLE {table} AS {sql}")
            con.execute(
                f"COPY {table} TO '{_quote_sql_path(tmp_path)}' "
                f"(HEADER, DELIMITER ',')"
            )
            seconds = time.perf_counter() - started
        finally:
            peak = sampler.stop()

        output_rows = int(
            con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        )
        checksums = duckdb_checksums(con, table, label)
        output_bytes = tmp_path.stat().st_size
        shutil.rmtree(tmp_dir, ignore_errors=True)
        runs.append(
            {
                "label": label,
                "seconds": seconds,
                "input_rows": input_rows,
                "output_rows": output_rows,
                "output_bytes": output_bytes,
                "python_peak_rss_mb": peak,
                "checksums": list(checksums),
            }
        )
    con.close()
    return runs


def run_duckdb_child(args: argparse.Namespace) -> list[dict]:
    command = [
        sys.executable,
        str(Path(__file__).resolve()),
        "--duckdb-only",
        "--input",
        str(args.input),
        "--results-dir",
        str(args.results_dir),
        "--month",
        args.month,
        "--duckdb-threads",
        str(args.duckdb_threads),
    ]
    completed = subprocess.run(
        command,
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode != 0:
        if completed.stdout:
            print(completed.stdout, file=sys.stderr)
        if completed.stderr:
            print(completed.stderr, file=sys.stderr)
        raise SystemExit("[error] Falló el baseline DuckDB en el subproceso")
    marker = "DUCKDB_JSON:"
    for line in completed.stdout.splitlines():
        if line.startswith(marker):
            return json.loads(line[len(marker) :])
    raise SystemExit("[error] El subproceso DuckDB no devolvió métricas")


def csv_checksums(path: Path, label: str) -> tuple[int, ...]:
    columns = CHECKSUM_COLUMNS[label]
    totals = {column: 0 for column in columns}
    rows = 0
    with Path(path).open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            rows += 1
            for column in columns:
                raw = row.get(column) or "0"
                totals[column] += int(float(raw))
    return (rows, *(totals[column] for column in columns))


def relative_path(path: Path) -> str:
    try:
        return str(Path(path).resolve().relative_to(PROJECT_ROOT))
    except ValueError:
        return str(path)


def write_perf_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=PERF_FIELDS,
            extrasaction="ignore",
            lineterminator="\n",
        )
        writer.writeheader()
        for row in rows:
            writer.writerow({field: row.get(field, "") for field in PERF_FIELDS})


def build_perf_rows(
    args: argparse.Namespace,
    run_at: str,
    files: list[Path],
    input_rows: int,
    input_partitions: int,
    spark_runs: list[dict],
    spark_metrics: dict[str, dict],
    duck_runs: list[dict],
    checks: dict[str, tuple[tuple[int, ...], tuple[int, ...], bool]],
) -> list[dict]:
    input_bytes = sum(path.stat().st_size for path in files)
    rows: list[dict] = []

    for run in spark_runs:
        label = run["label"]
        metrics = spark_metrics.get(label, {})
        spark_checks = checks[label][0]
        checksum_values = {
            "check_rows": spark_checks[0],
            "check_departures": (
                spark_checks[1] if label in ("demand", "net_flow") else ""
            ),
            "check_day_hour_total": (
                spark_checks[2] if label == "demand" else ""
            ),
            "check_arrivals": (
                spark_checks[2] if label == "net_flow" else ""
            ),
            "check_net_flow": (
                spark_checks[3] if label == "net_flow" else ""
            ),
            "check_trips": (
                spark_checks[1] if label == "od_matrix" else ""
            ),
        }
        plan_path = args.results_dir / "perf" / "plans" / f"{label}_spark.txt"
        rows.append(
            {
                "run_at_utc": run_at,
                "engine": "spark",
                "query": label,
                "seconds": round(run["seconds"], 3),
                "input_rows": input_rows,
                "input_files": len(files),
                "input_mb": round(input_bytes / MIB, 2),
                "input_partitions": input_partitions,
                "output": relative_path(run["output_path"]),
                "output_rows": run["output_rows"],
                "output_mb": round(run["output_bytes"] / MIB, 2),
                "output_partitions": 1,
                "result_partitions": run["result_partitions"],
                "shuffle_partitions_config": args.shuffle_partitions,
                "shuffle_exchanges": metrics.get("shuffle_exchanges", ""),
                "shuffle_bytes_written": metrics.get(
                    "shuffle_bytes_written", ""
                ),
                "shuffle_records_written": metrics.get(
                    "shuffle_records_written", ""
                ),
                "shuffle_bytes_read": metrics.get("shuffle_bytes_read", ""),
                "shuffle_records_read": metrics.get(
                    "shuffle_records_read", ""
                ),
                "java_peak_rss_mb": run["java_peak_rss_mb"],
                "python_peak_rss_mb": "",
                "spark_peak_execution_mb": round(
                    metrics.get("peak_execution_bytes", 0) / MIB, 2
                ),
                "spark_disk_spill_mb": round(
                    metrics.get("disk_spill_bytes", 0) / MIB, 2
                ),
                **checksum_values,
                "checksum_match": str(checks[label][2]).lower(),
                "notes": (
                    "Motor principal; CSV y plan final en "
                    f"{relative_path(plan_path)}"
                ),
            }
        )

    for run in duck_runs:
        label = run["label"]
        checksum_values = {
            "check_rows": run["checksums"][0],
            "check_departures": (
                run["checksums"][1]
                if label in ("demand", "net_flow")
                else ""
            ),
            "check_day_hour_total": (
                run["checksums"][2] if label == "demand" else ""
            ),
            "check_arrivals": (
                run["checksums"][2] if label == "net_flow" else ""
            ),
            "check_net_flow": (
                run["checksums"][3] if label == "net_flow" else ""
            ),
            "check_trips": (
                run["checksums"][1] if label == "od_matrix" else ""
            ),
        }
        rows.append(
            {
                "run_at_utc": run_at,
                "engine": "duckdb",
                "query": label,
                "seconds": round(run["seconds"], 3),
                "input_rows": run["input_rows"],
                "input_files": len(files),
                "input_mb": round(input_bytes / MIB, 2),
                "input_partitions": "",
                "output": "(temporal)",
                "output_rows": run["output_rows"],
                "output_mb": round(run["output_bytes"] / MIB, 2),
                "output_partitions": 1,
                "result_partitions": "",
                "shuffle_partitions_config": "",
                "shuffle_exchanges": "",
                "shuffle_bytes_written": "",
                "shuffle_records_written": "",
                "shuffle_bytes_read": "",
                "shuffle_records_read": "",
                "java_peak_rss_mb": "",
                "python_peak_rss_mb": run["python_peak_rss_mb"],
                "spark_peak_execution_mb": "",
                "spark_disk_spill_mb": "",
                **checksum_values,
                "checksum_match": str(checks[label][2]).lower(),
                "notes": (
                    "Baseline en subproceso; CREATE TEMP TABLE + COPY; "
                    f"threads={args.duckdb_threads}"
                ),
            }
        )
    return rows


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    args.month = validate_month(args.month)
    args.input = args.input.resolve()
    args.results_dir = args.results_dir.resolve()

    if args.duckdb_only:
        runs = run_duckdb_baseline(args)
        print("DUCKDB_JSON:" + json.dumps(runs, ensure_ascii=False))
        return 0

    files = input_files(args.input, args.month)
    if not files:
        raise SystemExit(
            f"[error] No hay Parquet en {args.input} para month={args.month}"
        )
    input_rows = count_parquet_rows(files)
    print(
        f"[info] input={args.input} month={args.month} "
        f"files={len(files)} rows={input_rows:,}",
        flush=True,
    )

    run_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    spark_runs, spark_metrics, input_partitions = run_spark_pipeline(args)
    print("[info] Spark terminó; ejecutando baseline DuckDB", flush=True)
    duck_runs = run_duckdb_child(args)

    spark_by_label = {run["label"]: run for run in spark_runs}
    duck_by_label = {run["label"]: run for run in duck_runs}
    checks: dict[str, tuple[tuple[int, ...], tuple[int, ...], bool]] = {}
    for label in ("demand", "net_flow", "od_matrix"):
        spark_checks = csv_checksums(
            spark_by_label[label]["output_path"], label
        )
        duck_checks = tuple(duck_by_label[label]["checksums"])
        checks[label] = (
            spark_checks,
            duck_checks,
            spark_checks == duck_checks,
        )
        status = "ok" if spark_checks == duck_checks else "warn"
        print(
            f"[{status}] {label}: spark={spark_checks} duckdb={duck_checks}",
            flush=True,
        )

    rows = build_perf_rows(
        args,
        run_at,
        files,
        input_rows,
        input_partitions,
        spark_runs,
        spark_metrics,
        duck_runs,
        checks,
    )
    perf_csv = args.results_dir / "perf" / "initial.csv"
    write_perf_csv(perf_csv, rows)

    for row in rows:
        print(
            f"[ok] {row['engine']:6s} {row['query']:8s} "
            f"{row['seconds']:8.3f} s  filas={row['output_rows']:,}  "
            f"salida={row['output_mb']:.2f} MB",
            flush=True,
        )
    print(f"[ok] métricas -> {perf_csv}", flush=True)

    if not all(value[2] for value in checks.values()):
        print(
            "[warn] Los checksums de Spark y DuckDB no coinciden; "
            "revisar results/perf/initial.csv",
            flush=True,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
