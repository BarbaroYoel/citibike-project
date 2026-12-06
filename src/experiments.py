#!/usr/bin/env python3
"""F3-02: experimentos controlados de optimización sobre Citi Bike.

Grupos:

- ``csv_parquet``: misma consulta de flujo neto sobre CSV crudo y Parquet
  limpio, en enero y en los 6 meses.
- ``pruning``: poda de particiones (filtro por ``start_month`` frente a
  ``started_at``) y poda de columnas (1, 5 y 13 columnas).
- ``broadcast``: join de la dimensión de estaciones (~2 267 filas) con
  ``BroadcastHashJoin`` frente a ``SortMergeJoin``.
- ``aqe``: rejilla AQE on/off × ``spark.sql.shuffle.partitions`` 8/16/32/64
  sobre la consulta de demanda; se confirma el mejor ajuste en los 6 meses.
- ``ui``: ejecuta una consulta y mantiene la Spark UI viva para capturarla.

Salidas:
    results/perf/experiments.csv
    results/perf/plans/experiments/<label>_initial.txt
    results/perf/plans/experiments/<label>_final.txt
    results/perf/ui/<label>_{jobs,stages,sql}.html

Uso:
    python src/experiments.py --only all
    python src/experiments.py --only csv_parquet
    python src/experiments.py --only aqe --repetitions 2
    python src/experiments.py --only ui --hold-ui 180
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import shutil
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING

import queries

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_INPUT_DIR = PROJECT_ROOT / "data" / "parquet" / "trips"
DEFAULT_CSV_DIR = PROJECT_ROOT / "data" / "csv"
DEFAULT_RESULTS_DIR = PROJECT_ROOT / "results"
JOB_PREFIX = "F3-02"
MIB = 1024 * 1024

EXPERIMENT_FIELDS = [
    "run_at_utc",
    "experiment",
    "variant",
    "query",
    "month",
    "storage",
    "input_path",
    "input_files",
    "input_rows",
    "input_mb",
    "seconds",
    "repetition",
    "result_partitions",
    "shuffle_partitions_config",
    "aqe_enabled",
    "broadcast_threshold",
    "input_bytes_read",
    "shuffle_exchanges",
    "shuffle_bytes_written",
    "shuffle_records_written",
    "shuffle_bytes_read",
    "shuffle_records_read",
    "java_peak_rss_mb",
    "python_peak_rss_mb",
    "spark_peak_execution_mb",
    "spark_disk_spill_mb",
    "output_rows",
    "checksum",
    "checksum_match",
    "initial_plan",
    "final_plan",
    "ui_jobs",
    "ui_stages",
    "ui_sql",
    "notes",
]

EXPECTED = {
    ("net_flow", "2024-01"): {
        "rows": 2170,
        "departures": 1881587,
        "arrivals": 1881587,
        "net_flow": 0,
    },
    ("net_flow", "all"): {
        "rows": 13107,
        "departures": 18753050,
        "arrivals": 18753050,
        "net_flow": 0,
    },
    ("demand", "2024-01"): {
        "rows": 605547,
        "departures": 1881587,
        "day_hour_total": 2103158583,
    },
    ("demand", "all"): {
        "rows": 4402992,
        "departures": 18753050,
        "day_hour_total": 25363968175,
    },
}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Experimentos de optimización Spark de Citi Bike (F3-02)."
    )
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT_DIR)
    parser.add_argument("--csv-root", type=Path, default=DEFAULT_CSV_DIR)
    parser.add_argument("--results-dir", type=Path, default=DEFAULT_RESULTS_DIR)
    parser.add_argument(
        "--only",
        default="all",
        choices=[
            "all",
            "csv_parquet",
            "pruning",
            "columns",
            "broadcast",
            "aqe",
            "ui",
        ],
    )
    parser.add_argument(
        "--month",
        default="2024-01",
        help="Mes de la rejilla AQE; la confirmación usa los 6 meses.",
    )
    parser.add_argument(
        "--repetitions",
        type=int,
        default=2,
        help="Repeticiones de la rejilla AQE.",
    )
    parser.add_argument(
        "--confirmation-repetitions",
        type=int,
        default=2,
        help="Repeticiones de las confirmaciones en 6 meses.",
    )
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--driver-memory", default="2g")
    parser.add_argument("--shuffle-partitions", type=int, default=16)
    parser.add_argument(
        "--hold-ui",
        type=int,
        default=0,
        help="Segundos que se mantiene la UI viva en --only ui.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="CSV de salida (def. results/perf/experiments.csv).",
    )
    return parser.parse_args(argv)


def now_utc() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def safe_label(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", value).strip("_")


def relative_path(path: Path) -> str:
    return queries.relative_path(path)


def query_args(args: argparse.Namespace, month: str) -> argparse.Namespace:
    return argparse.Namespace(input=args.input, month=month)


def build_spark(args: argparse.Namespace, event_log_dir: Path):
    from pyspark.sql import SparkSession

    event_log_dir.mkdir(parents=True, exist_ok=True)
    spark = (
        SparkSession.builder.appName("citibike-experiments-f3-02")
        .master(args.master)
        .config("spark.driver.memory", args.driver_memory)
        .config("spark.sql.session.timeZone", queries.TIMEZONE)
        .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MILLIS")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", event_log_dir.as_uri())
        .config("spark.eventLog.compress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def set_aqe_shuffle(spark, aqe: bool, shuffle_partitions: int) -> None:
    value = "true" if aqe else "false"
    spark.conf.set("spark.sql.adaptive.enabled", value)
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", value)
    spark.conf.set("spark.sql.shuffle.partitions", str(shuffle_partitions))


def set_sort_merge(spark) -> None:
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "false")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")


def parquet_input_info(args: argparse.Namespace, month: str) -> tuple[list[Path], int, float]:
    files = queries.input_files(args.input, month)
    rows = queries.count_parquet_rows(files)
    megabytes = sum(path.stat().st_size for path in files) / MIB
    return files, rows, megabytes


def csv_input_info(args: argparse.Namespace, month: str) -> tuple[list[Path], int, float]:
    if month == "all":
        files = sorted(args.csv_root.glob("*/*.csv"))
        wanted = None
    else:
        files = sorted((args.csv_root / month.replace("-", "")).glob("*.csv"))
        wanted = month.replace("-", "")
    raw_rows = 0
    with (args.results_dir / "quality.csv").open(
        newline="", encoding="utf-8"
    ) as handle:
        for row in csv.DictReader(handle):
            if wanted is None or row["month"] == wanted:
                raw_rows += int(row["raw_rows"])
    megabytes = sum(path.stat().st_size for path in files) / MIB
    return files, raw_rows, megabytes


def read_csv_raw(spark, args: argparse.Namespace, month: str) -> "DataFrame":
    from pyspark.sql import functions as F

    if month == "all":
        glob = str(args.csv_root / "*" / "*.csv")
    else:
        glob = str(args.csv_root / month.replace("-", "") / "*.csv")
    frame = spark.read.option("header", "true").csv(glob)
    for column in (
        "start_station_id",
        "start_station_name",
        "end_station_id",
        "end_station_name",
    ):
        frame = frame.withColumn(
            column,
            F.when(F.col(column) == "", None).otherwise(F.col(column)),
        )
    if month == "all":
        token = F.regexp_extract(
            F.input_file_name(), r"(\d{6})-citibike", 1
        )
        frame = frame.withColumn(
            "start_month",
            F.concat(
                F.substring(token, 1, 4),
                F.lit("-"),
                F.substring(token, 5, 2),
            ),
        )
    else:
        frame = frame.withColumn("start_month", F.lit(month))
    return frame


def action_net_flow(frame: "DataFrame") -> dict:
    from pyspark.sql import functions as F

    row = frame.agg(
        F.count("*").alias("rows"),
        F.sum("departures").alias("departures"),
        F.sum("arrivals").alias("arrivals"),
        F.sum("net_flow").alias("net_flow"),
    ).first()
    return {key: int(row[key] or 0) for key in row.asDict()}


def action_demand(frame: "DataFrame") -> dict:
    from pyspark.sql import functions as F

    row = frame.agg(
        F.count("*").alias("rows"),
        F.sum("departures").alias("departures"),
        F.sum("day_hour_total").alias("day_hour_total"),
        F.sum("rank_day_hour").alias("rank_sum"),
        F.round(F.sum("station_share"), 6).alias("share_sum"),
    ).first()
    values = row.asDict()
    return {
        "rows": int(values["rows"] or 0),
        "departures": int(values["departures"] or 0),
        "day_hour_total": int(values["day_hour_total"] or 0),
        "rank_sum": int(values["rank_sum"] or 0),
        "share_sum": float(values["share_sum"] or 0.0),
    }


def action_count(frame: "DataFrame") -> dict:
    from pyspark.sql import functions as F

    return {"rows": int(frame.agg(F.count("*")).first()[0] or 0)}


def action_columns(frame: "DataFrame", columns: list[str]) -> dict:
    from pyspark.sql import functions as F

    expressions = [F.count("*").alias("rows")] + [
        F.sum(column).alias(column) for column in columns
    ]
    row = frame.agg(*expressions).first()
    result = {"rows": int(row["rows"] or 0)}
    for column in columns:
        value = row[column]
        result[column] = int(value) if value is not None else 0
    return result


def checksum_match(checksum: dict, expected: dict | None) -> str:
    if not expected:
        return ""
    for key, value in expected.items():
        if key not in checksum or int(checksum[key]) != int(value):
            return "false"
    return "true"


def capture_ui(spark, args: argparse.Namespace, label: str) -> dict:
    base = spark.sparkContext.uiWebUrl
    if not base:
        return {}
    paths: dict[str, str] = {}
    for page in ("jobs", "stages", "SQL"):
        url = f"{base}/{page}/"
        try:
            with urllib.request.urlopen(url, timeout=10) as response:
                content = response.read()
            path = args.ui_dir / f"{label}_{page.lower()}.html"
            path.write_bytes(content)
            paths[page.lower()] = relative_path(path)
        except Exception as exc:  # noqa: BLE001 - la UI es evidencia opcional
            print(f"[warn] no se pudo capturar {url}: {exc}", flush=True)
    return paths


def run_case(
    spark,
    args: argparse.Namespace,
    *,
    label: str,
    experiment: str,
    variant: str,
    query: str,
    month: str,
    storage: str,
    input_path: Path,
    input_files: int,
    input_rows: int,
    input_mb: float,
    df_factory,
    action,
    expected: dict | None = None,
    notes: str = "",
    capture: bool = False,
    extra: dict | None = None,
) -> dict:
    label = safe_label(label)
    frame = df_factory()
    initial_plan = frame._jdf.queryExecution().toString()
    initial_path = args.plans_dir / f"{label}_initial.txt"
    initial_path.write_text(initial_plan + "\n", encoding="utf-8")
    result_partitions = frame.rdd.getNumPartitions()

    spark.sparkContext.setJobDescription(f"{JOB_PREFIX}|{label}")
    java_sampler = queries.PeakSampler(queries.java_rss_mb)
    python_sampler = queries.PeakSampler(queries.self_rss_mb)
    java_sampler.start()
    python_sampler.start()
    started = time.perf_counter()
    try:
        checksum = action(frame)
    finally:
        seconds = time.perf_counter() - started
        java_peak = java_sampler.stop()
        python_peak = python_sampler.stop()
        spark.sparkContext.setJobDescription("")

    ui_paths = capture_ui(spark, args, label) if capture else {}
    row = {
        "run_at_utc": now_utc(),
        "experiment": experiment,
        "variant": variant,
        "query": query,
        "month": month,
        "storage": storage,
        "input_path": relative_path(input_path),
        "input_files": input_files,
        "input_rows": input_rows,
        "input_mb": round(input_mb, 2),
        "seconds": round(seconds, 3),
        "repetition": int((extra or {}).get("repetition", 1)),
        "result_partitions": result_partitions,
        "shuffle_partitions_config": (extra or {}).get(
            "shuffle_partitions_config", args.shuffle_partitions
        ),
        "aqe_enabled": (extra or {}).get("aqe_enabled", "true"),
        "broadcast_threshold": (extra or {}).get("broadcast_threshold", "10MB"),
        "java_peak_rss_mb": java_peak,
        "python_peak_rss_mb": python_peak,
        "output_rows": checksum.get("rows", ""),
        "checksum": json.dumps(checksum, sort_keys=True, ensure_ascii=False),
        "checksum_match": checksum_match(checksum, expected),
        "initial_plan": relative_path(initial_path),
        "final_plan": "",
        "ui_jobs": ui_paths.get("jobs", ""),
        "ui_stages": ui_paths.get("stages", ""),
        "ui_sql": ui_paths.get("sql", ""),
        "notes": notes,
        "_checksum": checksum,
        "_label": label,
    }
    print(
        f"[run] {label:48s} {seconds:7.3f} s  "
        f"filas={row['output_rows']}  match={row['checksum_match'] or 'n/a'}",
        flush=True,
    )
    return row


def finalize_rows(
    rows: list[dict], metrics: dict[str, dict], plans_dir: Path
) -> None:
    for row in rows:
        label = row["_label"]
        values = metrics.get(label, {})
        row["input_bytes_read"] = values.get("input_bytes_read", "")
        row["shuffle_exchanges"] = values.get("shuffle_exchanges", "")
        row["shuffle_bytes_written"] = values.get("shuffle_bytes_written", "")
        row["shuffle_records_written"] = values.get(
            "shuffle_records_written", ""
        )
        row["shuffle_bytes_read"] = values.get("shuffle_bytes_read", "")
        row["shuffle_records_read"] = values.get("shuffle_records_read", "")
        row["spark_peak_execution_mb"] = round(
            values.get("peak_execution_bytes", 0) / MIB, 2
        )
        row["spark_disk_spill_mb"] = round(
            values.get("disk_spill_bytes", 0) / MIB, 2
        )
        final_plan = values.get("final_plan", "")
        if final_plan:
            path = plans_dir / f"{label}_final.txt"
            path.write_text(final_plan + "\n", encoding="utf-8")
            row["final_plan"] = relative_path(path)
        if not values:
            print(f"[warn] sin métricas del event log para {label}", flush=True)
        row.pop("_label", None)
        row.pop("_checksum", None)


def run_group(args: argparse.Namespace, name: str, runner) -> list[dict]:
    event_dir = args.results_dir / "perf" / "_spark-events" / name
    if event_dir.exists():
        shutil.rmtree(event_dir)
    event_dir.mkdir(parents=True, exist_ok=True)
    spark = build_spark(args, event_dir)
    try:
        rows = runner(spark, args)
    finally:
        spark.stop()
    metrics = queries.parse_spark_event_log(
        event_dir, job_prefix=JOB_PREFIX
    )
    finalize_rows(rows, metrics, args.plans_dir)
    shutil.rmtree(event_dir, ignore_errors=True)
    return rows


def run_csv_parquet(spark, args: argparse.Namespace) -> list[dict]:
    rows: list[dict] = []
    for month in ("2024-01", "all"):
        tag = "jan" if month != "all" else "all"
        repetitions = 2 if month != "all" else 1
        parquet_files, parquet_rows, parquet_mb = parquet_input_info(
            args, month
        )
        for repetition in range(1, repetitions + 1):
            def make_parquet():
                trips = queries.read_trips(spark, query_args(args, month))
                return queries.build_net_flow(trips)

            rows.append(
                run_case(
                    spark,
                    args,
                    label=f"csv_parquet_{tag}_parquet_r{repetition}",
                    experiment="csv_parquet",
                    variant="parquet",
                    query="net_flow",
                    month=month,
                    storage="parquet",
                    input_path=args.input,
                    input_files=len(parquet_files),
                    input_rows=parquet_rows,
                    input_mb=parquet_mb,
                    df_factory=make_parquet,
                    action=action_net_flow,
                    expected=EXPECTED[("net_flow", month)],
                    notes=(
                        "Parquet limpio; la consulta lee solo las columnas "
                        "necesarias."
                    ),
                    capture=month == "all",
                    extra={"repetition": repetition},
                )
            )

        csv_files, csv_rows, csv_mb = csv_input_info(args, month)
        for repetition in range(1, repetitions + 1):
            def make_csv():
                raw = read_csv_raw(spark, args, month)
                return queries.build_net_flow(raw)

            rows.append(
                run_case(
                    spark,
                    args,
                    label=f"csv_parquet_{tag}_csv_r{repetition}",
                    experiment="csv_parquet",
                    variant="csv",
                    query="net_flow",
                    month=month,
                    storage="csv",
                    input_path=args.csv_root,
                    input_files=len(csv_files),
                    input_rows=csv_rows,
                    input_mb=csv_mb,
                    df_factory=make_csv,
                    action=action_net_flow,
                    expected=None,
                    notes=(
                        "CSV crudo con cabecera; no aplica la limpieza de "
                        "ingesta, así que los checksums difieren del Parquet."
                    ),
                    capture=month == "all",
                    extra={"repetition": repetition},
                )
            )
    return rows


def run_pruning(spark, args: argparse.Namespace) -> list[dict]:
    rows: list[dict] = []
    all_files, all_rows, all_mb = parquet_input_info(args, "all")
    jan_files, jan_rows, jan_mb = parquet_input_info(args, "2024-01")

    def make_all():
        trips = queries.read_trips(spark, query_args(args, "all"))
        return queries.build_net_flow(trips)

    rows.append(
        run_case(
            spark,
            args,
            label="pruning_all_partitions",
            experiment="partition_pruning",
            variant="all_partitions",
            query="net_flow",
            month="all",
            storage="parquet",
            input_path=args.input,
            input_files=len(all_files),
            input_rows=all_rows,
            input_mb=all_mb,
            df_factory=make_all,
            action=action_net_flow,
            expected=EXPECTED[("net_flow", "all")],
            notes="Sin filtro: se leen las 6 particiones.",
            capture=True,
        )
    )

    def make_month():
        trips = queries.read_trips(spark, query_args(args, "2024-01"))
        return queries.build_net_flow(trips)

    rows.append(
        run_case(
            spark,
            args,
            label="pruning_start_month",
            experiment="partition_pruning",
            variant="filter_start_month",
            query="net_flow",
            month="2024-01",
            storage="parquet",
            input_path=args.input,
            input_files=len(jan_files),
            input_rows=jan_rows,
            input_mb=jan_mb,
            df_factory=make_month,
            action=action_net_flow,
            expected=EXPECTED[("net_flow", "2024-01")],
            notes=(
                "Filtro por la columna de partición start_month: poda a "
                "la partición 2024-01."
            ),
            capture=True,
        )
    )

    def make_started_at():
        from pyspark.sql import functions as F

        trips = queries.read_trips(spark, query_args(args, "all"))
        start = F.lit("2024-01-01").cast("timestamp")
        end = F.lit("2024-02-01").cast("timestamp")
        trips = trips.filter(F.col("started_at") >= start)
        trips = trips.filter(F.col("started_at") < end)
        return queries.build_net_flow(trips)

    rows.append(
        run_case(
            spark,
            args,
            label="pruning_started_at",
            experiment="partition_pruning",
            variant="filter_started_at",
            query="net_flow",
            month="2024-01",
            storage="parquet",
            input_path=args.input,
            input_files=len(all_files),
            input_rows=all_rows,
            input_mb=all_mb,
            df_factory=make_started_at,
            action=action_net_flow,
            expected=EXPECTED[("net_flow", "2024-01")],
            notes=(
                "Mismo rango temporal por started_at: no usa la columna de "
                "partición; solo pueden podarse row groups por estadísticas."
            ),
            capture=True,
        )
    )
    return rows


def run_columns(spark, args: argparse.Namespace) -> list[dict]:
    all_files, all_rows, all_mb = parquet_input_info(args, "all")
    rows: list[dict] = []

    def make_one():
        return spark.read.parquet(str(args.input)).select("duration_sec")

    def make_five():
        return spark.read.parquet(str(args.input)).select(
            "duration_sec", "start_lat", "start_lng", "end_lat", "end_lng"
        )

    def make_all():
        return spark.read.parquet(str(args.input))

    def action_one(frame):
        return action_columns(frame, ["duration_sec"])

    def action_five(frame):
        return action_columns(
            frame,
            ["duration_sec", "start_lat", "start_lng", "end_lat", "end_lng"],
        )

    def action_all(frame):
        from pyspark.sql import functions as F

        row = frame.agg(
            F.count("*").alias("rows"),
            F.sum("duration_sec").alias("duration_sec"),
            F.sum("start_lat").alias("start_lat"),
            F.sum("start_lng").alias("start_lng"),
            F.sum("end_lat").alias("end_lat"),
            F.sum("end_lng").alias("end_lng"),
            F.sum(F.unix_timestamp("started_at")).alias("started_at"),
            F.sum(F.unix_timestamp("ended_at")).alias("ended_at"),
            F.sum(F.length("ride_id")).alias("ride_id"),
            F.sum(F.length("rideable_type")).alias("rideable_type"),
            F.sum(F.length("start_station_name")).alias("start_station_name"),
            F.sum(F.length("start_station_id")).alias("start_station_id"),
            F.sum(F.length("end_station_name")).alias("end_station_name"),
            F.sum(F.length("end_station_id")).alias("end_station_id"),
            F.sum(F.length("member_casual")).alias("member_casual"),
        ).first()
        values = row.asDict()
        return {
            key: int(value) if value is not None else 0
            for key, value in values.items()
        }

    repetitions = max(1, args.repetitions)
    for repetition in range(1, repetitions + 1):
        for variant, factory, action in (
            ("one_column", make_one, action_one),
            ("five_columns", make_five, action_five),
            ("all_columns", make_all, action_all),
        ):
            rows.append(
                run_case(
                    spark,
                    args,
                    label=f"columns_{variant}_r{repetition}",
                    experiment="column_pruning",
                    variant=variant,
                    query="aggregate",
                    month="all",
                    storage="parquet",
                    input_path=args.input,
                    input_files=len(all_files),
                    input_rows=all_rows,
                    input_mb=all_mb,
                    df_factory=factory,
                    action=action,
                    expected=None,
                    notes=(
                        "Agregación sobre las columnas indicadas; mide bytes "
                        "leídos y tiempo."
                    ),
                    capture=(
                        variant == "all_columns"
                        and repetition == repetitions
                    ),
                    extra={"repetition": repetition},
                )
            )

    durations = {
        row["variant"]: json.loads(row["checksum"]).get("duration_sec")
        for row in rows
    }
    equal = len(set(durations.values())) == 1
    for row in rows:
        row["checksum_match"] = str(equal).lower()
    return rows


def run_broadcast(spark, args: argparse.Namespace) -> list[dict]:
    from pyspark.sql import functions as F

    all_files, all_rows, all_mb = parquet_input_info(args, "all")
    set_sort_merge(spark)
    raw = spark.read.parquet(str(args.input))
    dimension = (
        raw.select(
            F.col("start_station_id").alias("station_id"),
            F.col("start_station_name").alias("station_name"),
            F.col("start_lat").alias("lat"),
            F.col("start_lng").alias("lng"),
        )
        .where(F.col("station_id").isNotNull())
        .dropDuplicates(["station_id"])
    )
    dimension.cache()
    dimension_rows = dimension.count()
    print(f"[info] dimensión de estaciones: {dimension_rows:,} filas", flush=True)

    def make_fact():
        return (
            spark.read.parquet(str(args.input))
            .select("start_station_id")
            .where(F.col("start_station_id").isNotNull())
        )

    def make_broadcast():
        fact = make_fact()
        return fact.join(
            F.broadcast(dimension),
            fact.start_station_id == dimension.station_id,
            "inner",
        )

    def make_sort_merge():
        fact = make_fact()
        return fact.join(
            dimension, fact.start_station_id == dimension.station_id, "inner"
        )

    rows = []
    for variant, factory, capture in (
        ("broadcast", make_broadcast, True),
        ("sort_merge", make_sort_merge, True),
    ):
        rows.append(
            run_case(
                spark,
                args,
                label=f"broadcast_{variant}",
                experiment="broadcast_join",
                variant=variant,
                query="join",
                month="all",
                storage="parquet",
                input_path=args.input,
                input_files=len(all_files),
                input_rows=all_rows,
                input_mb=all_mb,
                df_factory=factory,
                action=action_count,
                expected={"rows": 18753050},
                notes=(
                    f"Dimensión de estaciones cacheada ({dimension_rows:,} "
                    "filas); AQE off y autoBroadcastJoinThreshold=-1."
                ),
                capture=capture,
                extra={
                    "aqe_enabled": "false",
                    "broadcast_threshold": (
                        "hint" if variant == "broadcast" else "-1"
                    ),
                },
            )
        )
    dimension.unpersist()
    return rows


def make_demand(spark, args: argparse.Namespace, month: str) -> "DataFrame":
    trips = queries.read_trips(spark, query_args(args, month))
    return queries.build_demand(trips)


def run_aqe(spark, args: argparse.Namespace) -> list[dict]:
    rows: list[dict] = []
    grid_month = args.month
    if grid_month not in ("2024-01", "all"):
        raise SystemExit(
            "[error] --month de la rejilla AQE debe ser 2024-01 o all"
        )
    repetitions = max(1, args.repetitions)
    grid_files, grid_rows, grid_mb = parquet_input_info(args, grid_month)

    # Calentamiento: deja los archivos en la caché del sistema operativo y
    # no se registra en el CSV.
    set_aqe_shuffle(spark, True, args.shuffle_partitions)
    warmup = make_demand(spark, args, grid_month)
    action_demand(warmup)
    print("[info] calentamiento AQE terminado", flush=True)

    for aqe in (True, False):
        for shuffle_partitions in (8, 16, 32, 64):
            for repetition in range(1, repetitions + 1):
                set_aqe_shuffle(spark, aqe, shuffle_partitions)
                label = (
                    f"aqe_{'on' if aqe else 'off'}_sp{shuffle_partitions}"
                    f"_r{repetition}"
                )
                rows.append(
                    run_case(
                        spark,
                        args,
                        label=label,
                        experiment="aqe_shuffle",
                        variant=(
                            f"{'aqe_on' if aqe else 'aqe_off'}"
                            f"_sp{shuffle_partitions}"
                        ),
                        query="demand",
                        month=grid_month,
                        storage="parquet",
                        input_path=args.input,
                        input_files=len(grid_files),
                        input_rows=grid_rows,
                        input_mb=grid_mb,
                        df_factory=lambda: make_demand(spark, args, grid_month),
                        action=action_demand,
                        expected=EXPECTED[("demand", grid_month)],
                        notes=(
                            "Consulta de demanda; la acción agrega todas las "
                            "columnas para forzar el plan completo."
                        ),
                        capture=(
                            shuffle_partitions == 16
                            and repetition == repetitions
                        ),
                        extra={
                            "repetition": repetition,
                            "aqe_enabled": str(aqe).lower(),
                            "shuffle_partitions_config": shuffle_partitions,
                        },
                    )
                )

    if grid_month != "all":
        timed: dict[tuple[bool, int], list[float]] = {}
        for row in rows:
            key = (
                row["aqe_enabled"] == "true",
                int(row["shuffle_partitions_config"]),
            )
            timed.setdefault(key, []).append(float(row["seconds"]))
        best_key = min(
            timed.items(),
            key=lambda item: sorted(item[1])[len(item[1]) // 2],
        )[0]
        print(
            f"[info] mejor configuración en {grid_month}: "
            f"AQE={best_key[0]} shuffle={best_key[1]}",
            flush=True,
        )
        all_files, all_rows, all_mb = parquet_input_info(args, "all")
        confirm_configs = {
            best_key: "confirm_best_all",
            (True, args.shuffle_partitions): "confirm_default_all",
            (False, args.shuffle_partitions): "confirm_aqe_off_all",
        }
        confirmation_repetitions = max(
            1, args.confirmation_repetitions
        )
        for (aqe, shuffle_partitions), label in confirm_configs.items():
            for repetition in range(1, confirmation_repetitions + 1):
                set_aqe_shuffle(spark, aqe, shuffle_partitions)
                rows.append(
                    run_case(
                        spark,
                        args,
                        label=f"{label}_r{repetition}",
                        experiment="aqe_shuffle",
                        variant=(
                            f"{'aqe_on' if aqe else 'aqe_off'}"
                            f"_sp{shuffle_partitions}_all"
                        ),
                        query="demand",
                        month="all",
                        storage="parquet",
                        input_path=args.input,
                        input_files=len(all_files),
                        input_rows=all_rows,
                        input_mb=all_mb,
                        df_factory=lambda: make_demand(spark, args, "all"),
                        action=action_demand,
                        expected=EXPECTED[("demand", "all")],
                        notes=(
                            "Confirmación en 6 meses: mejor configuración, "
                            "ajuste por defecto y AQE off con 16 particiones."
                        ),
                        capture=False,
                        extra={
                            "repetition": repetition,
                            "aqe_enabled": str(aqe).lower(),
                            "shuffle_partitions_config": shuffle_partitions,
                        },
                    )
                )
    return rows


def run_ui(spark, args: argparse.Namespace) -> list[dict]:
    set_aqe_shuffle(spark, True, args.shuffle_partitions)
    ui_files, ui_rows, ui_mb = parquet_input_info(args, args.month)
    row = run_case(
        spark,
        args,
        label="ui_demand",
        experiment="ui",
        variant="demand",
        query="demand",
        month=args.month,
        storage="parquet",
        input_path=args.input,
        input_files=len(ui_files),
        input_rows=ui_rows,
        input_mb=ui_mb,
        df_factory=lambda: make_demand(spark, args, args.month),
        action=action_demand,
        expected=EXPECTED.get(("demand", args.month)),
        notes="Consulta de demostración para capturar la Spark UI.",
        capture=False,
    )
    base = spark.sparkContext.uiWebUrl
    print(f"UI_URL={base}", flush=True)
    if args.hold_ui > 0 and base:
        print(
            f"[info] manteniendo la UI viva {args.hold_ui} s en {base}",
            flush=True,
        )
        time.sleep(args.hold_ui)
    return [row]


RUNNERS = {
    "csv_parquet": run_csv_parquet,
    "pruning": run_pruning,
    "columns": run_columns,
    "broadcast": run_broadcast,
    "aqe": run_aqe,
    "ui": run_ui,
}


def write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    ordered = sorted(
        rows,
        key=lambda row: (
            row.get("experiment", ""),
            row.get("month", ""),
            row.get("variant", ""),
            int(row.get("repetition", 1)),
        ),
    )
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=EXPERIMENT_FIELDS,
            extrasaction="ignore",
            lineterminator="\n",
        )
        writer.writeheader()
        for row in ordered:
            writer.writerow({field: row.get(field, "") for field in EXPERIMENT_FIELDS})


def print_summary(rows: list[dict]) -> None:
    print("\n[resumen]", flush=True)
    for row in sorted(
        rows,
        key=lambda item: (
            item.get("experiment", ""),
            item.get("month", ""),
            item.get("variant", ""),
        ),
    ):
        shuffle_mb = ""
        if row.get("shuffle_bytes_written") not in ("", None):
            shuffle_mb = f"{int(row['shuffle_bytes_written']) / MIB:8.2f} MB"
        read_mb = ""
        if row.get("input_bytes_read") not in ("", None):
            read_mb = f"{int(row['input_bytes_read']) / MIB:8.2f} MB"
        print(
            f"  {row.get('experiment',''):18s} "
            f"{row.get('variant',''):26s} {row.get('month',''):8s} "
            f"{float(row.get('seconds', 0)):8.3f} s  "
            f"read={read_mb:>10s}  shuffle={shuffle_mb:>10s}",
            flush=True,
        )


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    args.input = args.input.resolve()
    args.csv_root = args.csv_root.resolve()
    args.results_dir = args.results_dir.resolve()
    args.plans_dir = args.results_dir / "perf" / "plans" / "experiments"
    args.ui_dir = args.results_dir / "perf" / "ui"
    args.plans_dir.mkdir(parents=True, exist_ok=True)
    args.ui_dir.mkdir(parents=True, exist_ok=True)

    if args.only == "all":
        selected = ["csv_parquet", "pruning", "columns", "broadcast", "aqe"]
    elif args.only == "ui":
        selected = ["ui"]
    else:
        selected = [args.only]

    all_rows: list[dict] = []
    for name in selected:
        print(f"\n==> grupo {name}", flush=True)
        all_rows.extend(run_group(args, name, RUNNERS[name]))

    if args.only != "ui":
        output = args.output or (args.results_dir / "perf" / "experiments.csv")
        write_csv(output, all_rows)
        print_summary(all_rows)
        print(f"[ok] experimentos -> {output}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
