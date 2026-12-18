#!/usr/bin/env bash
# Descarga reanudable de Citi Bike Trip Data.
#
# Uso:
#   bash data/download.sh
#   MONTHS="202401 202402" bash data/download.sh
#   EXTRACT=1 bash data/download.sh
#   DATA_DIR=/data/citibike bash data/download.sh
set -euo pipefail

BASE_URL="${BASE_URL:-https://s3.amazonaws.com/tripdata}"
REPO_DIR="$(cd "$(dirname "$0")/.." && pwd)"
DATA_DIR="${DATA_DIR:-$REPO_DIR/data/raw}"
MONTHS="${MONTHS:-202401}"
EXTRACT="${EXTRACT:-0}"

# Tamaños exactos según el listado S3 (bytes).
declare -A EXPECTED=(
  [202401]=369035302
  [202402]=414712349
  [202403]=520746126
  [202404]=629567797
  [202405]=809097529
  [202406]=936046329
)

mkdir -p "$DATA_DIR"

for ym in $MONTHS; do
  zip="$DATA_DIR/${ym}-citibike-tripdata.zip"
  part="$zip.part"
  url="$BASE_URL/${ym}-citibike-tripdata.zip"
  expected="${EXPECTED[$ym]:-}"

  # Si el ZIP final ya existe, se comprueba y se evita volver a descargarlo.
  if [[ -f "$zip" ]]; then
    if unzip -tq "$zip" >/dev/null 2>&1; then
      echo "[skip] $zip ya está completo y válido"
    else
      echo "[warn] $zip existe pero está corrupto; se elimina"
      rm -f "$zip"
    fi
  fi

  # Si hay un .part, se decide si reanudar, recuperar o reiniciar.
  # Con descarga por rangos el .part se preasigna al tamaño final, así que el
  # tamaño no indica si está completo: manda el manifest .ranges y
  # download_range.py reanuda únicamente los rangos pendientes.
  if [[ ! -f "$zip" && -f "$part" && -f "${part}.ranges" ]]; then
    echo "[resume] $part tiene rangos registrados; se continúa con el manifest"
  elif [[ ! -f "$zip" && -f "$part" && -n "$expected" ]]; then
    actual=$(stat -c%s "$part")
    if (( actual == expected )); then
      if unzip -tq "$part" >/dev/null 2>&1; then
        mv "$part" "$zip"
        echo "[ok] $zip recuperado del .part"
      else
        echo "[warn] $part está corrupto; se reinicia"
        rm -f "$part"
      fi
    elif (( actual > expected )); then
      echo "[warn] $part es más grande que el esperado; se reinicia"
      rm -f "$part"
    else
      echo "[resume] $part tiene $actual de $expected bytes"
    fi
  fi

  # Descarga o reanuda.
  if [[ ! -f "$zip" ]]; then
    # Evita que dos procesos escriban el mismo .part a la vez.
    if command -v pgrep >/dev/null 2>&1 && pgrep -f -- "$part" >/dev/null 2>&1; then
      echo "[error] otro proceso está descargando $part; deténlo (Ctrl+C) y repite" >&2
      exit 1
    fi

    range_dl="$REPO_DIR/data/download_range.py"
    if [[ "${PARALLEL:-1}" == "1" ]] && command -v python3 >/dev/null 2>&1 && [[ -f "$range_dl" ]]; then
      size_args=()
      if [[ -n "$expected" ]]; then
        size_args=(--size "$expected")
      fi
      python3 "$range_dl" \
        --url "$url" \
        --output "$part" \
        "${size_args[@]}" \
        --connections "${CONNECTIONS:-8}"
    else
      echo "[download] $url"
      curl -fL --retry 10 --retry-all-errors --retry-delay 5 \
           --connect-timeout 30 --speed-time 60 --speed-limit 1024 \
           -C - --progress-bar -o "$part" "$url"
    fi

    if [[ -n "$expected" ]]; then
      actual=$(stat -c%s "$part")
      if (( actual != expected )); then
        echo "[error] tamaño inesperado: $actual != $expected" >&2
        exit 1
      fi
    fi

    if ! unzip -tq "$part" >/dev/null 2>&1; then
      echo "[error] ZIP corrupto: $part; se elimina para reintentar" >&2
      rm -f "$part"
      exit 1
    fi

    mv "$part" "$zip"
    echo "[ok] $zip ($(du -h "$zip" | cut -f1))"
  fi

  # Extracción opcional de todos los CSV del ZIP.
  if [[ "$EXTRACT" == "1" ]]; then
    out="$DATA_DIR/csv/$ym"
    mkdir -p "$out"
    unzip -o -q "$zip" -d "$out"
    echo "[extract] $out ($(find "$out" -name '*.csv' | wc -l) CSV)"
  fi
done

echo "[done] Datos en $DATA_DIR"
