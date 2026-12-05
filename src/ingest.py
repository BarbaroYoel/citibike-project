#!/usr/bin/env python3
"""Ingesta, limpieza y escritura Parquet de Citi Bike Trip Data.

El script procesa uno o varios meses de forma secuencial para no cargar todo el
dataset en memoria. Para cada mes:

1. Extrae los CSV del ZIP mensual (si hace falta).
2. Lee los CSV con esquema explícito y zona horaria de Nueva York.
3. Limpia fechas, duraciones, coordenadas y normaliza IDs de estación.
4. Escribe Parquet particionado por ``start_month``.
5. Verifica el Parquet escrito y registra métricas en ``results/quality.csv``.

Uso:
    python src/ingest.py --months 202401
    python src/ingest.py --months 202401,202402
    python src/ingest.py --months all
"""

from __future__ import annotations

import argparse
import csv
import subprocess
import time
import zipfile
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_RAW_DIR = PROJECT_ROOT / "data" / "raw"
DEFAULT_CSV_DIR = PROJECT_ROOT / "data" / "csv"
DEFAULT_OUTPUT_DIR = PROJECT_ROOT / "data" / "parquet" / "trips"
DEFAULT_QUALITY_CSV = PROJECT_ROOT / "results" / "quality.csv"

TIMEZONE = "America/New_York"
MAX_DURATION_SEC = 24 * 60 * 60

# Caja generosa que cubre NYC y Jersey City. En enero de 2024 todos los
# registros con coordenadas no nulas caen dentro de esta caja; el filtro
# descarta, sobre todo, viajes con coordenadas faltantes.
LAT_MIN, LAT_MAX = 40.49, 40.92
LNG_MIN, LNG_MAX = -74.27, -73.70

# Los IDs de estación pueden ser numéricos ("4028.03") o alfanuméricos
# ("SYS038"), por eso se leen siempre como texto.
SCHEMA = StructType(
    [
        StructField("ride_id", StringType(), True),
        StructField("rideable_type", StringType(), True),
        StructField("started_at", StringType(), True),
        StructField("ended_at", StringType(), True),
        StructField("start_station_name", StringType(), True),
        StructField("start_station_id", StringType(), True),
        StructField("end_station_name", StringType(), True),
        StructField("end_station_id", StringType(), True),
        StructField("start_lat", DoubleType(), True),
        StructField("start_lng", DoubleType(), True),
        StructField("end_lat", DoubleType(), True),
        StructField("end_lng", DoubleType(), True),
        StructField("member_casual", StringType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
)

TIMESTAMP_FORMATS = (
    "yyyy-MM-dd HH:mm:ss.SSS",
    "yyyy-MM-dd HH:mm:ss.SS",
    "yyyy-MM-dd HH:mm:ss.S",
    "yyyy-MM-dd HH:mm:ss",
    "yyyy-MM-dd'T'HH:mm:ss.SSS",
    "yyyy-MM-dd'T'HH:mm:ss",
)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Extrae, limpia y escribe Parquet de Citi Bike Trip Data."
    )
    parser.add_argument(
        "--months",
        default="202401",
        help="Meses YYYYMM separados por comas/espacios, o 'all'.",
    )
    parser.add_argument("--raw-dir", type=Path, default=DEFAULT_RAW_DIR)
    parser.add_argument("--csv-dir", type=Path, default=DEFAULT_CSV_DIR)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--quality-csv", type=Path, default=DEFAULT_QUALITY_CSV)
    parser.add_argument("--master", default="local[2]")
    parser.add_argument("--driver-memory", default="2g")
    parser.add_argument("--shuffle-partitions", type=int, default=16)
    parser.add_argument(
        "--force-extract",
        action="store_true",
        help="Vuelve a extraer los CSV aunque ya existan.",
    )
    return parser.parse_args(argv)


def resolve_months(value: str, raw_dir: Path) -> list[str]:
    """Convierte 'all' o una lista de meses en una lista ordenada y validada."""
    if value.strip().lower() == "all":
        months = sorted(
            path.name[:6]
            for path in raw_dir.glob("*-citibike-tripdata.zip")
            if path.name[:6].isdigit()
        )
        if not months:
            raise SystemExit(f"[error] No hay ZIP mensuales en {raw_dir}")
        return months

    months = [part for part in value.replace(",", " ").split() if part]
    if not months:
        raise SystemExit("[error] --months está vacío")
    for month in months:
        if len(month) != 6 or not month.isdigit():
            raise SystemExit(f"[error] Mes inválido: {month!r}. Usa YYYYMM.")
    return sorted(dict.fromkeys(months))


def month_bounds(month: str) -> tuple[datetime, datetime]:
    """Devuelve [inicio, fin) del mes en hora local (sin tzinfo)."""
    year = int(month[:4])
    mon = int(month[4:])
    start = datetime(year, mon, 1)
    if mon == 12:
        end = datetime(year + 1, 1, 1)
    else:
        end = datetime(year, mon + 1, 1)
    return start, end


def extract_month(
    month: str,
    raw_dir: Path,
    csv_dir: Path,
    force: bool = False,
) -> tuple[Path, float]:
    """Extrae los CSV del ZIP mensual. Devuelve el directorio y los segundos."""
    started = time.perf_counter()
    zip_path = raw_dir / f"{month}-citibike-tripdata.zip"
    out_dir = csv_dir / month

    if force and out_dir.exists():
        for old_csv in out_dir.glob("*.csv"):
            old_csv.unlink()

    existing = sorted(out_dir.glob("*.csv")) if out_dir.exists() else []
    if existing and not force:
        elapsed = time.perf_counter() - started
        print(f"[extract] {month}: reutiliza {len(existing)} CSV en {out_dir}")
        return out_dir, elapsed

    if not zip_path.exists():
        raise SystemExit(
            f"[error] No existe {zip_path}. "
            f"Descárgalo con: MONTHS={month} bash data/download.sh"
        )

    out_dir.mkdir(parents=True, exist_ok=True)
    try:
        with zipfile.ZipFile(zip_path) as archive:
            members = [
                name
                for name in archive.namelist()
                if name.lower().endswith(".csv") and not name.startswith("__MACOSX/")
            ]
            if not members:
                raise SystemExit(f"[error] {zip_path} no contiene CSV")
            archive.extractall(out_dir, members=members)
    except zipfile.BadZipFile as exc:
        raise SystemExit(f"[error] ZIP corrupto: {zip_path} ({exc})") from exc

    files = sorted(out_dir.glob("*.csv"))
    elapsed = time.perf_counter() - started
    print(f"[extract] {month}: {len(files)} CSV en {out_dir} ({elapsed:.1f} s)")
    return out_dir, elapsed


def build_spark(args: argparse.Namespace) -> SparkSession:
    spark = (
        SparkSession.builder.appName("citibike-ingest")
        .master(args.master)
        .config("spark.driver.memory", args.driver_memory)
        .config("spark.sql.session.timeZone", TIMEZONE)
        .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.files.maxRecordsPerFile", "2500000")
        .config("spark.sql.parquet.compression.codec", "snappy")
        # TIMESTAMP_MILLIS es un tipo Parquet estándar con UTC explícito.
        # INT96 (el default de Spark) se lee como hora local ambigua en
        # DuckDB y desplaza el análisis horario.
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MILLIS")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_month(spark: SparkSession, csv_dir: Path, month: str) -> DataFrame:
    path = str(csv_dir / month / "*.csv")
    return (
        spark.read.option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .option("enforceSchema", "true")
        .option("ignoreLeadingWhiteSpace", "true")
        .option("ignoreTrailingWhiteSpace", "true")
        .schema(SCHEMA)
        .csv(path)
    )


def trim_null(name: str):
    value = F.trim(F.col(name))
    return F.when(value == "", F.lit(None)).otherwise(value)


def normalize_text(name: str, *, upper: bool = False):
    value = trim_null(name)
    return F.upper(value) if upper else F.lower(value)


def canonical_station_id(name: str):
    """Normaliza IDs numéricos eliminando ceros finales de la parte decimal.

    En enero de 2024, 92 estaciones aparecen con dos IDs para el mismo nombre y
    coordenadas: ``6948.1`` y ``6948.10``, ``6923.2`` y ``6923.20``, etc. El ID
    con el cero final suele usarse en un solo sentido (a menudo solo llegadas),
    así que sin unificarlos el flujo neto por estación es artificial. La regla
    solo actúa sobre IDs con parte decimal y al menos un dígito distinto de cero
    antes de los ceros finales; no toca IDs como ``4028.03`` ni ``SYS038``.
    """
    value = normalize_text(name, upper=True)
    has_trailing_zeros = value.rlike(r"^\d+\.\d*[1-9]0+$")
    return F.when(
        has_trailing_zeros,
        F.regexp_replace(value, r"0+$", ""),
    ).otherwise(value)


def parse_timestamp(name: str):
    column = F.col(name)
    return F.coalesce(
        *[F.try_to_timestamp(column, F.lit(fmt)) for fmt in TIMESTAMP_FORMATS]
    )


def normalize(df: DataFrame) -> DataFrame:
    started = parse_timestamp("started_at")
    ended = parse_timestamp("ended_at")
    normalized = df.select(
        normalize_text("ride_id", upper=True).alias("ride_id"),
        normalize_text("rideable_type").alias("rideable_type"),
        started.alias("started_at"),
        ended.alias("ended_at"),
        trim_null("start_station_name").alias("start_station_name"),
        canonical_station_id("start_station_id").alias("start_station_id"),
        trim_null("end_station_name").alias("end_station_name"),
        canonical_station_id("end_station_id").alias("end_station_id"),
        F.col("start_lat").cast("double").alias("start_lat"),
        F.col("start_lng").cast("double").alias("start_lng"),
        F.col("end_lat").cast("double").alias("end_lat"),
        F.col("end_lng").cast("double").alias("end_lng"),
        normalize_text("member_casual").alias("member_casual"),
        F.col("_corrupt_record").alias("_corrupt_record"),
    )
    return normalized.withColumn(
        "duration_sec",
        F.unix_timestamp("ended_at") - F.unix_timestamp("started_at"),
    )


def build_conditions(month_start: datetime, month_end: datetime):
    valid_time = (
        F.col("_corrupt_record").isNull()
        & F.col("ride_id").isNotNull()
        & F.col("started_at").isNotNull()
        & F.col("ended_at").isNotNull()
    )
    valid_duration = (
        valid_time
        & (F.col("duration_sec") > 0)
        & (F.col("duration_sec") <= MAX_DURATION_SEC)
    )
    valid_coords = (
        valid_duration
        & F.col("start_lat").between(LAT_MIN, LAT_MAX)
        & F.col("start_lng").between(LNG_MIN, LNG_MAX)
        & F.col("end_lat").between(LAT_MIN, LAT_MAX)
        & F.col("end_lng").between(LNG_MIN, LNG_MAX)
    )
    # Importante: los límites se pasan como texto y se convierten con
    # to_timestamp para que Spark los interprete en la zona horaria de la
    # sesión. Un datetime de Python se interpreta como UTC y desplaza el
    # filtro cinco horas.
    start_ts = F.to_timestamp(
        F.lit(month_start.strftime("%Y-%m-%d %H:%M:%S"))
    )
    end_ts = F.to_timestamp(F.lit(month_end.strftime("%Y-%m-%d %H:%M:%S")))
    valid_period = (
        valid_coords
        & (F.col("started_at") >= start_ts)
        & (F.col("started_at") < end_ts)
    )
    return valid_time, valid_duration, valid_coords, valid_period


def compute_funnel(
    df: DataFrame,
    valid_time,
    valid_duration,
    valid_coords,
    valid_period,
) -> dict[str, int]:
    row = (
        df.agg(
            F.count("*").alias("raw_rows"),
            F.sum(F.when(valid_time, 1).otherwise(0)).alias("after_time"),
            F.sum(F.when(valid_duration, 1).otherwise(0)).alias("after_duration"),
            F.sum(F.when(valid_coords, 1).otherwise(0)).alias("after_coords"),
            F.sum(F.when(valid_period, 1).otherwise(0)).alias("after_period"),
            F.sum(
                F.when(F.col("_corrupt_record").isNotNull(), 1).otherwise(0)
            ).alias("corrupt_rows"),
            F.sum(
                F.when(F.col("start_station_id").isNull(), 1).otherwise(0)
            ).alias("null_start_station_id"),
            F.sum(
                F.when(F.col("end_station_id").isNull(), 1).otherwise(0)
            ).alias("null_end_station_id"),
        )
        .first()
        .asDict()
    )
    return {key: int(value) if value is not None else 0 for key, value in row.items()}


def clean_month(
    df: DataFrame,
    valid_period,
    month_iso: str,
) -> DataFrame:
    return (
        df.filter(valid_period)
        .drop("_corrupt_record")
        .dropDuplicates(["ride_id"])
        .withColumn("start_month", F.lit(month_iso))
        .select(
            "ride_id",
            "rideable_type",
            "started_at",
            "ended_at",
            "start_station_name",
            "start_station_id",
            "end_station_name",
            "end_station_id",
            "start_lat",
            "start_lng",
            "end_lat",
            "end_lng",
            "member_casual",
            "duration_sec",
            "start_month",
        )
    )


def write_parquet(
    df: DataFrame,
    output_dir: Path,
    month_iso: str,
) -> tuple[int, int]:
    spark = df.sparkSession
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    output_dir.mkdir(parents=True, exist_ok=True)
    (
        df.repartition("start_month")
        .write.mode("overwrite")
        .partitionBy("start_month")
        .option("compression", "snappy")
        .parquet(str(output_dir))
    )

    partition_dir = output_dir / f"start_month={month_iso}"
    if not partition_dir.exists():
        raise SystemExit(f"[error] No se creó la partición {partition_dir}")
    files = list(partition_dir.rglob("*.parquet"))
    size = sum(path.stat().st_size for path in files)
    return len(files), size


def verify_output(
    spark: SparkSession,
    output_dir: Path,
    month_iso: str,
) -> tuple[int, str | None, str | None]:
    written = spark.read.parquet(str(output_dir))
    row = (
        written.filter(F.col("start_month") == month_iso)
        .agg(
            F.count("*").alias("clean_rows"),
            F.date_format(
                F.min("started_at"), "yyyy-MM-dd HH:mm:ss.SSS"
            ).alias("min_started_at"),
            F.date_format(
                F.max("started_at"), "yyyy-MM-dd HH:mm:ss.SSS"
            ).alias("max_started_at"),
        )
        .first()
    )
    return int(row["clean_rows"]), row["min_started_at"], row["max_started_at"]


def write_quality(path: Path, row: dict) -> None:
    """Escribe/actualiza una fila por mes en results/quality.csv."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = list(row.keys())
    rows: list[dict] = []
    if path.exists():
        with path.open(newline="", encoding="utf-8") as handle:
            reader = csv.DictReader(handle)
            rows = [
                old
                for old in reader
                if old.get("month") != row["month"]
            ]
    rows.append(row)
    rows.sort(key=lambda item: item.get("month", ""))
    with path.open("w", newline="", encoding="utf-8",) as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=fieldnames,
            extrasaction="ignore",
            lineterminator="\n",
        )
        writer.writeheader()
        for old in rows:
            writer.writerow({key: old.get(key, "") for key in fieldnames})


def java_rss_mb() -> float | None:
    """RSS del proceso Java de Spark, leído de ``ps`` dentro del contenedor."""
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


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    months = resolve_months(args.months, args.raw_dir)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    args.quality_csv.parent.mkdir(parents=True, exist_ok=True)

    print(f"[info] meses={months} master={args.master} driver={args.driver_memory}")
    spark = build_spark(args)
    try:
        for month in months:
            month_started = time.perf_counter()
            month_iso = f"{month[:4]}-{month[4:]}"

            out_dir, extract_sec = extract_month(
                month, args.raw_dir, args.csv_dir, args.force_extract
            )
            df_raw = read_month(spark, args.csv_dir, month)
            df_norm = normalize(df_raw)
            month_start, month_end = month_bounds(month)
            valid_time, valid_duration, valid_coords, valid_period = build_conditions(
                month_start, month_end
            )
            funnel = compute_funnel(
                df_norm, valid_time, valid_duration, valid_coords, valid_period
            )

            clean = clean_month(df_norm, valid_period, month_iso)
            parquet_files, parquet_bytes = write_parquet(
                clean, args.output_dir, month_iso
            )
            clean_rows, min_started, max_started = verify_output(
                spark, args.output_dir, month_iso
            )
            total_sec = time.perf_counter() - month_started

            raw_rows = funnel["raw_rows"]
            discarded = raw_rows - clean_rows
            invalid_time = raw_rows - funnel["after_time"]
            invalid_duration = funnel["after_time"] - funnel["after_duration"]
            invalid_coords = funnel["after_duration"] - funnel["after_coords"]
            out_of_period = funnel["after_coords"] - funnel["after_period"]
            duplicates = funnel["after_period"] - clean_rows

            if raw_rows <= 0:
                raise SystemExit(f"[error] {month}: no se leyeron filas")
            if clean_rows <= 0:
                raise SystemExit(f"[error] {month}: el Parquet quedó vacío")
            if discarded != (
                invalid_time
                + invalid_duration
                + invalid_coords
                + out_of_period
                + duplicates
            ):
                print(
                    f"[warn] {month}: el desglose de descartes no suma el total "
                    f"({discarded})",
                    flush=True,
                )

            row = {
                "month": month,
                "run_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "raw_rows": raw_rows,
                "clean_rows": clean_rows,
                "discarded_rows": discarded,
                "discarded_pct": round(100 * discarded / raw_rows, 6),
                "invalid_time": invalid_time,
                "invalid_duration": invalid_duration,
                "invalid_coords": invalid_coords,
                "out_of_period": out_of_period,
                "duplicates": duplicates,
                "corrupt_rows": funnel["corrupt_rows"],
                "null_start_station_id": funnel["null_start_station_id"],
                "null_end_station_id": funnel["null_end_station_id"],
                "extract_sec": round(extract_sec, 2),
                "total_sec": round(total_sec, 2),
                "rows_per_sec": round(raw_rows / total_sec, 1) if total_sec else 0,
                "parquet_bytes": parquet_bytes,
                "parquet_mb": round(parquet_bytes / (1024 * 1024), 2),
                "parquet_files": parquet_files,
                "java_rss_mb": java_rss_mb(),
                "spark_version": spark.version,
                "master": args.master,
                "driver_memory": args.driver_memory,
                "shuffle_partitions": args.shuffle_partitions,
                "timezone": TIMEZONE,
                "lat_min": LAT_MIN,
                "lat_max": LAT_MAX,
                "lng_min": LNG_MIN,
                "lng_max": LNG_MAX,
                "max_duration_sec": MAX_DURATION_SEC,
                "min_started_at": min_started or "",
                "max_started_at": max_started or "",
            }
            write_quality(args.quality_csv, row)
            print(
                f"[ok] {month}: raw={raw_rows:,} clean={clean_rows:,} "
                f"descartadas={discarded:,} ({row['discarded_pct']:.4f}%) "
                f"parquet={row['parquet_mb']:.1f} MB ({parquet_files} archivo(s)) "
                f"total={total_sec:.1f} s",
                flush=True,
            )
    finally:
        spark.stop()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
