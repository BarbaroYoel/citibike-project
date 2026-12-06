# Citi Bike Project

Proyecto final individual de **Procesamiento de Grandes Volúmenes de Datos (PGVD)**.
Tema 1 del catálogo: movilidad urbana con Citi Bike.

## Pregunta y resumen

**Pregunta principal:** ¿Qué estaciones y franjas horarias concentran la demanda de
Citi Bike y qué grupos de estaciones conviene tratar juntos para el rebalanceo?

**Subpreguntas:**

1. ¿Cómo varía la demanda de salida por estación, hora y día, y qué estaciones
   concentran los picos?
2. ¿Qué estaciones presentan mayor flujo neto (llegadas − salidas) y en qué
   franjas horarias?
3. ¿Qué clústeres de estaciones emergen y qué estrategia de rebalanceo sugiere
   cada uno?

Se analizan todos los viajes del periodo, no una muestra del 1 %. La unidad de
análisis es la estación y la hora local de Nueva York.

## Dataset

- **Fuente:** Citi Bike Trip Data (Lyft Bikes and Scooters), Tema 1 del catálogo.
- **URL:** <https://s3.amazonaws.com/tripdata/index.html>. Descarga directa, sin cuenta.
- **Licencia:** Citi Bike Data Sharing Policy
  (<https://www.citibikenyc.com/data-sharing-policy>). Permite uso académico,
  análisis y publicación de resultados; prohíbe redistribuir el dataset crudo.
- **Periodo:** 2024-01-01 a 2024-06-30 (6 meses).
- **Volumen:** 6 ZIP, 3 679 205 432 bytes (~3.68 GB), **18 807 481 viajes**
  verificados leyendo los CSV (no con `wc -l`).
- **Formato:** ZIP mensuales con 2–5 CSV de 13 columnas.
- **Privacidad:** no hay identificadores personales; `ride_id` es aleatorio y no
  hay ID de usuario. Solo se publican agregados.
- **Enero:** 1 888 085 filas brutas; 1 881 587 limpias; 6 498 descartadas
  (0.3442 %); Parquet de 74.09 MB en 1 archivo.
- **IDs de estación:** se unifican los ceros finales de la parte decimal
  (`6948.1` y `6948.10` son la misma estación). Sin esta corrección había 92
  pares duplicados y flujos netos artificiales de ±100 %; tras unificar quedan
  2 170 estaciones, sin conflictos de nombre ni coordenadas.

## Arquitectura

```text
S3
 ↓ data/download.sh
CSV crudos (data/csv/, local)
 ↓ Spark: src/ingest.py
Parquet limpio y particionado por start_month (data/parquet/, local)
 ↓ Spark SQL / MLlib: src/queries.py, src/clustering.py
Resultados agregados (results/)
 ↓ Plotly: dashboard/build.py
Dashboard HTML interactivo (dashboard/index.html)
```

- Spark es el motor principal; DuckDB se usa solo como baseline de comparación.
- El Parquet se particiona por mes (`start_month`) y se compacta a uno o dos
  archivos por partición. Los timestamps se escriben como `TIMESTAMP_MILLIS`
  para que Spark y DuckDB los interpreten correctamente.
- El dashboard lee solo `results/`, nunca los CSV crudos.

## Instalación y ejecución

**Requisitos:** Docker, imagen `pgvd:2026`, ~4 GB de RAM libre y ~5 GB de disco.
El host usa Python 3.14, incompatible con PySpark 3.5.1; las etapas Spark corren
dentro de la imagen del curso y el dashboard se genera en el host con un venv
local.

**Preparar el dashboard (una sola vez):**

```bash
python3 -m venv dashboard/.venv
dashboard/.venv/bin/pip install -r dashboard/requirements.txt
```

**Comando único (desde el host):**

```bash
bash run.sh
```

Ejecuta en orden: ingesta de enero → consultas Spark + baseline DuckDB →
clustering + PCA → dashboard HTML. Los resultados quedan en `results/` y el
HTML en `dashboard/index.html`. Requiere los ZIP mensuales en `data/raw/`; si
faltan, descárgalos antes con `bash data/download.sh` (ver más abajo).

Variables útiles:

```bash
MONTHS=202401 bash run.sh                # mes de ingesta (por defecto)
MONTH=2024-01 bash run.sh                # mes ISO para consultas/clustering/dashboard
STAGES=ingest bash run.sh                # solo una etapa
STAGES=queries,clustering bash run.sh    # sin ingesta ni dashboard
STAGES=dashboard bash run.sh             # solo regenerar el HTML
DRY_RUN=1 bash run.sh                    # imprime los comandos sin ejecutarlos
```

**Dentro del contenedor** (sin Docker anidado; omite el dashboard):

```bash
docker run --rm -v "$PWD:/work" -w /work pgvd:2026 \
  bash -lc 'MONTHS=202401 STAGES=ingest,queries,clustering bash run.sh'
```

Las etapas Spark también se pueden ejecutar por separado dentro de la imagen:

```bash
python src/queries.py --month 2024-01
python src/clustering.py --month 2024-01 --k 5
```

El venv del dashboard se crea en `dashboard/.venv` y no modifica los paquetes
del sistema. El HTML se abre directamente y funciona sin red: Plotly va
embebido y no se cargan CDN, fuentes ni teselas.

**Descarga de datos:**

```bash
bash data/download.sh                                  # solo enero
MONTHS="202401 202402 202403 202404 202405 202406" bash data/download.sh
```

La descarga es reanudable, usa 8 peticiones HTTP paralelas por rangos
(`data/download_range.py`, sin dependencias) y verifica tamaño y `unzip -tq`.
Cada rango completado queda registrado en un manifest.

## Estructura del repositorio

```text
citibike-project/
├── README.md
├── requirements.txt
├── run.sh                     # comando único del pipeline del Hito 2
├── data/
│   ├── download.sh            # descarga reanudable
│   ├── download_range.py      # descarga paralela por rangos
│   ├── raw/                   # ZIP locales, no versionados
│   ├── csv/                   # CSV extraídos, no versionados
│   └── parquet/               # Parquet locales, no versionados
├── src/
│   ├── ingest.py              # F2-02: CSV → Parquet limpio
│   ├── queries.py             # F2-03: demanda, flujo neto y baseline
│   └── clustering.py          # F2-04: k-means + PCA
├── notebooks/                 # exploración auxiliar, no pipeline
├── dashboard/
│   ├── build.py               # F2-05: lee results/ y genera HTML
│   ├── index.html             # dashboard autocontenido generado (5 MB)
│   ├── requirements.txt       # Plotly, instalado en venv local
│   └── .venv/                 # entorno local, no versionado
├── results/
│   ├── quality.csv            # F2-02: métricas de ingesta
│   ├── demand_station_hour.csv # F2-03: generado, no versionado (~60 MB)
│   ├── net_flow_station.csv   # F2-03: flujo neto por estación
│   ├── station_clusters.csv   # F2-04: estación, clúster, recomendación y PCA
│   ├── cluster_profile.csv    # F2-04: perfil agregado por clúster
│   ├── clustering_metrics.csv # F2-04: SSE y silueta para k = 3..10
│   ├── clustering_pca.csv     # F2-04: varianza explicada por componente
│   └── perf/                  # métricas de ingesta, consultas y clustering
├── docs/
│   ├── hito1.md
│   ├── informe.pdf            # Hito 3
│   └── defensa.pdf            # Hito 3
└── .agent-memory/             # memoria local, no versionada
```

## Resultados principales

- **Ingesta de enero (F2-02):** 1 888 085 filas crudas → 1 881 587 limpias;
  6 498 descartadas (0.3442 %). Parquet de 74.1 MB, 1 archivo.
- **Descartes:** 607 por duración inválida, 5 527 por coordenadas faltantes,
  364 por fechas fuera de enero y 0 duplicados.
- **Calidad:** 1 881 587 `ride_id` únicos; duración entre 61 s y 86 373 s;
  timestamps entre 2024-01-01 00:00:03 y 2024-01-31 23:58:30 (hora de Nueva York).
- **IDs de estación (F2-03):** 92 pares con cero final se unificaron; las
  estaciones pasan de 2 262 IDs a 2 170, sin conflictos de nombre/coordenadas.
  Sin esta corrección, por ejemplo, `6948.1` tenía 2 873 salidas y 0 llegadas;
  ya unificado tiene 5 289 salidas y 5 251 llegadas.
- **Demanda (F2-03):** 605 547 filas estación × día × hora, con ventana
  `day_hour_total`, cuota y ranking por día/hora; 1 881 587 salidas en total.
  Horas punta: 17, 18, 16 y 8.
- **Flujo neto (F2-03):** 2 170 estaciones, 1 881 587 llegadas y 1 881 587
  salidas; la suma de flujo neto es 0. Se calcula con un `full outer join`.
- **Rendimiento inicial (F2-03):** Spark tardó 6.58 s en demanda (58.5 MB de
  shuffle) y 2.42 s en flujo neto; DuckDB 1.76 s y 0.10 s sobre el mismo
  Parquet. Los checksums de filas y agregados coinciden.
- **Clustering (F2-04):** 1 991 estaciones (99.78 % de las salidas) con 8
  features estandarizadas; `k = 5` maximiza la silueta (0.3451) y separa un
  clúster de 129 estaciones con déficit de −9.15 %. El codo está en `k = 7`,
  pero su silueta cae a 0.2701. PCA 2D conserva el 51.46 % de la varianza
  (PC1 31.94 %, PC2 19.52 %). Detalle en `results/station_clusters.csv`,
  `results/cluster_profile.csv` y `results/perf/clustering.csv`.
- **Dashboard (F2-05):** `dashboard/index.html` autocontenido (5.0 MB) con
  cuatro vistas: mapa de 1 991 estaciones coloreado por clúster, heatmap
  día × hora (31 × 24) con selector por clúster, top 12 de salidas y extremos
  de flujo neto, y rendimiento Spark/DuckDB con la curva silueta/SSE. Lee solo
  `results/`; verificado sin red en Chrome headless. El mapa usa lat/lng reales
  sin teselas externas.
- **Métricas completas:** `results/quality.csv`, `results/perf/initial.csv` y
  `results/perf/clustering.csv` (tiempos, memoria, particiones, shuffle,
  cobertura y elección de `k`). Planes finales en `results/perf/plans/`.
- **Estado:** F2-02 a F2-05 cerradas. Pendiente F2-06 (estructura, comando
  único final y publicación del repositorio).

## Limitaciones

- Enero es un mes de invierno y no representa por sí solo la estacionalidad del
  periodo; el Hito 3 procesa los 6 meses.
- El clustering se entrenó con enero (`k = 5`, silueta 0.3451); la estabilidad
  de los clústeres entre meses se validará en F3-01.3. El codo (`k = 7`) y la
  silueta no coinciden, así que se prioriza la silueta y se documenta el
  desacuerdo.
- El Parquet limpio de enero es **10.0045 %** del total de viajes
  (1 881 587 / 18 807 481), justo en el límite inferior del 10–20 % del Hito 2.
  Se decidió (2026-12-05) entregar el prototipo solo con enero y documentar el
  margen; el Hito 3 procesa los 6 meses completos.
- El entorno es una laptop con 6.9 GB de RAM: se usa `local[2]` y driver de 2 GB.
  El rendimiento se mide, no se supone.
- En enero DuckDB fue más rápido que Spark (1.76 s frente a 6.58 s en demanda).
  Es esperable con 1.88 M de filas y una sola máquina; Spark se justifica por el
  pipeline de 6 meses y la escala, no por este baseline. F3-02 medirá las
  optimizaciones (poda, broadcast, AQE y shuffle).
- `results/demand_station_hour.csv` ocupa ~60 MB y no se versiona; se regenera
  con `python src/queries.py`. El dashboard lo agrega en memoria (día × hora y
  por estación) antes de incrustarlo.
- Plotly no está en la imagen `pgvd:2026`; se instaló en `dashboard/.venv`
  desde `dashboard/requirements.txt`, sin modificar paquetes del sistema.
- El mapa usa las coordenadas reales de las estaciones y etiquetas aproximadas
  de distrito; no incluye teselas ni límites oficiales para funcionar sin red.
- Los datos crudos y los Parquet no se versionan; solo se publican scripts,
  resultados agregados y figuras pequeñas.

## Uso de asistentes de IA

Se utilizó un asistente de IA (OpenCode) como apoyo para redactar y revisar
código, documentación y depuración. El estudiante ejecutó, revisó y validó cada
cambio, y puede explicar y modificar cualquier parte del código.

## Estado del proyecto

- [x] Hito 1: propuesta cerrada en `docs/hito1.md`.
- [x] F2-01: entorno Docker `pgvd:2026` validado.
- [x] F2-02: Parquet limpio de enero y `results/quality.csv`.
- [x] F2-03: dos consultas Spark, baseline DuckDB y métricas iniciales.
- [x] F2-04: k-means + PCA y `results/station_clusters.csv`.
- [x] F2-05: dashboard Plotly autocontenido y verificado sin red.
- [ ] F2-06: estructura y comando único listos; publicación del repositorio pendiente.
- [ ] Hito 3: pipeline de 6 meses, optimización, informe y defensa.

## Memoria del proyecto

Los agentes deben leer `AGENTS.md` y desde ahí `.agent-memory/STATE.md`,
`TASKS.md` y `MEMORY.md`. Esa carpeta es local y no se versiona.
