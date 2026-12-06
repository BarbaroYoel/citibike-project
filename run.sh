#!/usr/bin/env bash
# Pipeline completo del Hito 2 (enero de 2024).
#
# Desde el host:
#   bash run.sh
#   MONTHS=202401 bash run.sh
#   STAGES=ingest bash run.sh
#   STAGES=queries,clustering bash run.sh
#   STAGES=dashboard bash run.sh
#
# Variables:
#   MONTHS   meses para la ingesta: 202401, 202401,202402 o all (def. 202401)
#   MONTH    mes ISO para consultas/clustering/dashboard (def. se deriva de MONTHS)
#   STAGES   etapas separadas por comas (def. ingest,queries,clustering,dashboard)
#   IMAGE    imagen Docker (def. pgvd:2026)
#   VENV_PYTHON  intérprete del dashboard (def. dashboard/.venv/bin/python)
#   DRY_RUN  1 = imprime los comandos sin ejecutarlos
set -euo pipefail
cd "$(dirname "$0")"

MONTHS="${MONTHS:-202401}"
STAGES="${STAGES:-ingest,queries,clustering,dashboard}"
IMAGE="${IMAGE:-pgvd:2026}"
VENV_PYTHON="${VENV_PYTHON:-dashboard/.venv/bin/python}"
DRY_RUN="${DRY_RUN:-0}"

inside_container() { [[ -f /.dockerenv ]]; }

has_stage() { [[ ",${STAGES}," == *",$1,"* ]]; }

needs_month=0
for stage in queries clustering dashboard; do
  if has_stage "$stage"; then needs_month=1; fi
done

if [[ -z "${MONTH:-}" && "$needs_month" -eq 1 ]]; then
  first="${MONTHS%%,*}"
  if [[ "$first" == "all" || "$MONTHS" == *,* ]]; then
    echo "ERROR: define MONTH=AAAA-MM cuando MONTHS contiene varios meses o 'all'." >&2
    echo "       Consultas, clustering y dashboard procesan un mes a la vez." >&2
    exit 1
  fi
  MONTH="${first:0:4}-${first:4:2}"
fi

if [[ -n "${MONTH:-}" && ! "$MONTH" =~ ^[0-9]{4}-[0-9]{2}$ ]]; then
  echo "ERROR: MONTH debe tener el formato AAAA-MM (recibido: $MONTH)." >&2
  exit 1
fi

has_spark=0
for stage in ingest queries clustering; do
  if has_stage "$stage"; then has_spark=1; fi
done

if [[ "$has_spark" -eq 1 ]] && ! inside_container && ! command -v docker >/dev/null 2>&1; then
  echo "ERROR: se requiere Docker para las etapas Spark (ingesta, consultas, clustering)." >&2
  exit 1
fi

run_spark() {
  if [[ "$DRY_RUN" == "1" ]]; then
    if inside_container; then
      echo "python $*"
    else
      echo "docker run --rm -v \"$PWD:/work\" -w /work $IMAGE python $*"
    fi
  elif inside_container; then
    python "$@"
  else
    docker run --rm -v "$PWD:/work" -w /work "$IMAGE" python "$@"
  fi
}

if has_stage ingest; then
  echo "==> Ingesta ($MONTHS)"
  run_spark src/ingest.py --months "$MONTHS"
fi

if has_stage queries; then
  echo "==> Consultas Spark + baseline DuckDB ($MONTH)"
  run_spark src/queries.py --month "$MONTH"
fi

if has_stage clustering; then
  echo "==> Clustering k-means + PCA ($MONTH)"
  run_spark src/clustering.py --month "$MONTH"
fi

if has_stage dashboard; then
  echo "==> Dashboard ($MONTH)"
  if inside_container; then
    echo "AVISO: el dashboard se omite dentro del contenedor; ejecútalo en el host con STAGES=dashboard bash run.sh." >&2
  elif [[ "$DRY_RUN" == "1" ]]; then
    echo "$VENV_PYTHON dashboard/build.py --month $MONTH"
  elif [[ ! -x "$VENV_PYTHON" ]]; then
    echo "ERROR: falta $VENV_PYTHON." >&2
    echo "Créalo con: python3 -m venv dashboard/.venv && dashboard/.venv/bin/pip install -r dashboard/requirements.txt" >&2
    exit 1
  else
    "$VENV_PYTHON" dashboard/build.py --month "$MONTH"
  fi
fi

echo "==> Listo."
