#!/usr/bin/env bash
# Genera el informe final: figuras a partir de results/ y PDF desde el HTML.
# Requiere Chrome/Chromium, poppler-utils (pdfinfo) y python3 con pandas,
# matplotlib y numpy (el Python del host, no el contenedor).
set -euo pipefail

cd "$(dirname "$0")/.."

if [[ -f results/demand_station_hour.csv ]]; then
  python3 docs/figures.py
else
  echo "Aviso: falta results/demand_station_hour.csv; se usan las figuras versionadas."
fi

chrome="${CHROME:-}"
if [[ -z "$chrome" ]]; then
  if command -v google-chrome >/dev/null 2>&1; then
    chrome="google-chrome"
  elif command -v chromium >/dev/null 2>&1; then
    chrome="chromium"
  else
    echo "ERROR: no se encontró Chrome ni Chromium; define CHROME=/ruta/al/binario" >&2
    exit 1
  fi
fi

"$chrome" --headless=new --no-sandbox --disable-gpu \
  --allow-file-access-from-files --no-pdf-header-footer \
  --print-to-pdf=docs/informe.pdf docs/informe.html >/dev/null 2>&1

pages="$(pdfinfo docs/informe.pdf | awk '/^Pages:/ {print $2}')"
echo "docs/informe.pdf generado: ${pages} páginas"
if (( pages > 10 )); then
  echo "ERROR: el informe supera el máximo de 10 páginas." >&2
  exit 1
fi
