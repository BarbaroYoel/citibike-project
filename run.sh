#!/usr/bin/env bash
# Punto de entrada del pipeline. Por ahora ejecuta la ingesta; las etapas de
# consultas, clustering y dashboard se irán añadiendo aquí.
#
# Uso:
#   MONTHS=202401 bash run.sh
#   MONTHS=202401,202402 bash run.sh
#   MONTHS=all bash run.sh
set -euo pipefail
cd "$(dirname "$0")"

MONTHS="${MONTHS:-202401}"
exec python src/ingest.py --months "$MONTHS" "$@"
