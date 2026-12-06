#!/usr/bin/env bash
# Pipeline completo del proyecto (ingesta, consultas, clustering y dashboard).
#
# Desde el host:
#   bash run.sh
#   MONTHS=202401 bash run.sh
#   STAGES=ingest bash run.sh
#   STAGES=queries,clustering bash run.sh
#   STAGES=dashboard bash run.sh
#   MONTHS=all STAGES=queries,clustering bash run.sh
#
# Variables:
#   MONTHS   meses para la ingesta: 202401, 202401,202402 o all (def. 202401)
#   MONTH    mes ISO (AAAA-MM) o all para consultas/clustering; el dashboard
#            sigue necesitando un mes concreto (def. se deriva de MONTHS)
#   RESULTS_DIR  raíz de resultados (def. results); las corridas de un mes
#            escriben en results/months/AAAA-MM/ y la corrida all en la raíz
#   STAGES   etapas separadas por comas (def. ingest,queries,clustering,dashboard);
#            stability compara la corrida final con results/months/AAAA-MM/;
#            experiments ejecuta los experimentos de optimización de F3-02
#   EXPERIMENTS_ONLY  grupo de experimentos o all (def. all)
#   CLUSTER_K  k del clustering o 'auto' (def. auto); la corrida final usa 6
#   IMAGE    imagen Docker (def. pgvd:2026)
#   VENV_PYTHON  intérprete del dashboard (def. dashboard/.venv/bin/python)
#   DRY_RUN  1 = imprime los comandos sin ejecutarlos
set -euo pipefail
cd "$(dirname "$0")"

MONTHS="${MONTHS:-202401}"
STAGES="${STAGES:-ingest,queries,clustering,dashboard}"
CLUSTER_K="${CLUSTER_K:-auto}"
EXPERIMENTS_ONLY="${EXPERIMENTS_ONLY:-all}"
RESULTS_DIR="${RESULTS_DIR:-results}"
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
    if has_stage dashboard; then
      echo "ERROR: define MONTH=AAAA-MM cuando MONTHS contiene varios meses o 'all'." >&2
      echo "       El dashboard procesa un mes a la vez; consultas y clustering aceptan MONTH=all." >&2
      exit 1
    fi
    MONTH="all"
  else
    MONTH="${first:0:4}-${first:4:2}"
  fi
fi

if [[ -n "${MONTH:-}" ]]; then
  if [[ "$MONTH" != "all" && ! "$MONTH" =~ ^[0-9]{4}-[0-9]{2}$ ]]; then
    echo "ERROR: MONTH debe ser AAAA-MM o 'all' (recibido: $MONTH)." >&2
    exit 1
  fi
  if [[ "$MONTH" == "all" ]] && has_stage dashboard; then
    echo "ERROR: el dashboard todavía procesa un mes a la vez; usa MONTH=AAAA-MM." >&2
    echo "       La vista multi-mes se implementará en F3-03." >&2
    exit 1
  fi
fi

# Las corridas de un mes no pisan la raíz: van a results/months/AAAA-MM/.
# La corrida combinada MONTH=all escribe en la raíz de resultados.
if [[ "${MONTH:-}" == "all" || -z "${MONTH:-}" ]]; then
  QUERY_RESULTS_DIR="$RESULTS_DIR"
else
  QUERY_RESULTS_DIR="$RESULTS_DIR/months/$MONTH"
fi

has_spark=0
for stage in ingest queries clustering experiments; do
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
  echo "==> Consultas Spark + baseline DuckDB ($MONTH) -> $QUERY_RESULTS_DIR"
  run_spark src/queries.py --month "$MONTH" --results-dir "$QUERY_RESULTS_DIR"
fi

if has_stage clustering; then
  echo "==> Clustering k-means + PCA ($MONTH, k=$CLUSTER_K) -> $QUERY_RESULTS_DIR"
  run_spark src/clustering.py --month "$MONTH" --results-dir "$QUERY_RESULTS_DIR" --k "$CLUSTER_K"
fi

if has_stage stability; then
  echo "==> Estabilidad del clustering mensual frente a la corrida final"
  if [[ "$DRY_RUN" == "1" ]]; then
    echo "python3 src/cluster_stability.py --results-dir $RESULTS_DIR --months-dir $RESULTS_DIR/months"
  else
    python3 src/cluster_stability.py --results-dir "$RESULTS_DIR" --months-dir "$RESULTS_DIR/months"
  fi
fi

if has_stage experiments; then
  echo "==> Experimentos de optimización F3-02 ($EXPERIMENTS_ONLY)"
  run_spark src/experiments.py --only "$EXPERIMENTS_ONLY" --results-dir "$RESULTS_DIR"
fi

if has_stage dashboard; then
  echo "==> Dashboard ($MONTH)"
  if inside_container; then
    echo "AVISO: el dashboard se omite dentro del contenedor; ejecútalo en el host con STAGES=dashboard bash run.sh." >&2
  elif [[ "$DRY_RUN" == "1" ]]; then
    echo "$VENV_PYTHON dashboard/build.py --month $MONTH --results $QUERY_RESULTS_DIR --quality $RESULTS_DIR/quality.csv"
  elif [[ ! -x "$VENV_PYTHON" ]]; then
    echo "ERROR: falta $VENV_PYTHON." >&2
    echo "Créalo con: python3 -m venv dashboard/.venv && dashboard/.venv/bin/pip install -r dashboard/requirements.txt" >&2
    exit 1
  else
    "$VENV_PYTHON" dashboard/build.py --month "$MONTH" --results "$QUERY_RESULTS_DIR" --quality "$RESULTS_DIR/quality.csv"
  fi
fi

echo "==> Listo."
