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
  (0.3442 %); Parquet de 74.1 MB en 1 archivo.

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
El host usa Python 3.14, incompatible con PySpark 3.5.1; todo se ejecuta dentro
de la imagen del curso.

**Comando único de la fase actual (ingesta):**

```bash
docker run --rm -v "$PWD:/work" -w /work pgvd:2026 bash -lc 'MONTHS=202401 bash run.sh'
```

Dentro del contenedor también se puede ejecutar:

```bash
MONTHS=202401 bash run.sh
MONTHS=202401,202402 bash run.sh
MONTHS=all bash run.sh
```

El pipeline completo (consultas, clustering y dashboard) se añadirá al mismo
`run.sh` en las tareas F2-03 a F2-06.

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
├── run.sh                     # comando único (fase actual: ingesta)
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
│   └── requirements.txt       # Plotly, instalado en venv local
├── results/
│   ├── quality.csv            # F2-02: métricas de ingesta
│   ├── demand_station_hour.csv
│   ├── net_flow_station.csv
│   ├── station_clusters.csv
│   └── perf/                  # tiempos, memoria, particiones y shuffle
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
- **Métricas completas:** `results/quality.csv` (incluye tiempos, memoria,
  tamaño y configuración de Spark).
- **Estado:** F2-02 cerrada. Pendientes F2-03 (consultas y baseline), F2-04
  (k-means/PCA), F2-05 (dashboard) y F2-06 (estructura y comando único final).

## Limitaciones

- Enero es un mes de invierno y no representa por sí solo la estacionalidad del
  periodo; el Hito 3 procesa los 6 meses.
- El Parquet limpio de enero es **10.0045 %** del total de viajes
  (1 881 587 / 18 807 481), justo en el límite inferior del 10–20 % del Hito 2.
  Antes de cerrar el Hito 2 conviene ampliar el subconjunto a ~12 % (por ejemplo,
  enero + primeros días de febrero) para tener margen.
- El entorno es una laptop con 6.9 GB de RAM: se usa `local[2]` y driver de 2 GB.
  El rendimiento se mide, no se supone.
- Plotly no está en la imagen `pgvd:2026`; se instalará en un venv local desde
  `dashboard/requirements.txt`, sin modificar paquetes del sistema.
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
- [ ] F2-03: dos consultas Spark, baseline DuckDB y métricas iniciales.
- [ ] F2-04: k-means + PCA.
- [ ] F2-05: dashboard Plotly.
- [ ] F2-06: estructura final, comando único y commits.
- [ ] Hito 3: pipeline de 6 meses, optimización, informe y defensa.

## Memoria del proyecto

Los agentes deben leer `AGENTS.md` y desde ahí `.agent-memory/STATE.md`,
`TASKS.md` y `MEMORY.md`. Esa carpeta es local y no se versiona.
