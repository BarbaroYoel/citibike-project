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
- **Semestre:** 18 753 050 filas limpias; 54 431 descartadas (0.2894 %); 6
  particiones, 741.07 MB y 10 archivos Parquet.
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
Resultados agregados (results/), incluida la corrida final del semestre
 ↓ src/cluster_stability.py
Estabilidad mensual frente al clustering final
 ↓ Plotly: dashboard/build.py
Dashboard HTML interactivo (dashboard/index.html)
```

Los experimentos de optimización de F3-02 (`src/experiments.py`) se ejecutan
aparte y escriben en `results/perf/`; alimentan la vista de rendimiento del
dashboard final.

- Spark es el motor principal; DuckDB se usa solo como baseline de comparación.
- El Parquet se particiona por mes (`start_month`) y se compacta a uno o dos
  archivos por partición. Los timestamps se escriben como `TIMESTAMP_MILLIS`
  para que Spark y DuckDB los interpreten correctamente.
- El dashboard lee solo `results/`, nunca los CSV crudos.

## Instalación y ejecución

**Requisitos:** Docker, imagen `pgvd:2026`, ~4 GB de RAM libre y ~8 GB de disco
(3,68 GB de ZIP crudos + ~3,68 GB de CSV extraídos + 0,74 GB de Parquet).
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
clustering + PCA → dashboard HTML. Los resultados del mes quedan en
`results/months/2024-01/` y el HTML en `dashboard/index.html`. El comando por defecto reproduce el prototipo
de enero; para reproducir la entrega final completa (6 meses, clustering con
`k = 6`, estabilidad y dashboard) usa el comando único verificado desde un clon
limpio:

```bash
MONTHS=all MONTH=all CLUSTER_K=6 STAGES=ingest,queries,clustering,stability,dashboard bash run.sh
```

Ese comando requiere los ZIP mensuales en `data/raw/` y el venv del dashboard;
las corridas mensuales de clustering (`results/months/AAAA-MM/`) se conservan
versionadas y la etapa `stability` las compara contra la corrida final. Si
faltan los ZIP, descárgalos antes con `bash data/download.sh` (ver más abajo).

Variables útiles:

```bash
MONTHS=202401 bash run.sh                # mes de ingesta (por defecto)
MONTH=2024-01 bash run.sh                # mes ISO para consultas/clustering/dashboard
MONTH=all STAGES=clustering CLUSTER_K=6 bash run.sh   # clustering final del semestre (CLUSTER_K=6 por defecto)
CLUSTER_K=auto STAGES=clustering bash run.sh          # exploración: elige k por silueta máxima (puede pisar resultados)
STAGES=stability bash run.sh             # compara meses y corrida final
STAGES=experiments bash run.sh           # experimentos de optimización F3-02
EXPERIMENTS_ONLY=aqe STAGES=experiments bash run.sh   # solo la rejilla AQE
STAGES=ingest bash run.sh                # solo una etapa
STAGES=queries,clustering bash run.sh    # sin ingesta ni dashboard
MONTH=all STAGES=dashboard bash run.sh   # dashboard final del semestre
MONTH=2024-03 STAGES=dashboard bash run.sh  # dashboard con marzo seleccionado
STAGES=dashboard bash run.sh             # regenerar el HTML con la corrida raíz
DRY_RUN=1 bash run.sh                    # imprime los comandos sin ejecutarlos
```

El dashboard siempre lee la corrida final de `results/` y los cortes mensuales
de `results/months/`. `MONTH` elige el periodo inicial del selector: `all` abre
el semestre y un mes concreto abre ese mes. El selector permite cambiar después
entre el semestre y los seis meses.

Las corridas mensuales se guardan en `results/months/AAAA-MM/` y la final del
semestre en `results/`. Para reproducir la comparación de estabilidad:

```bash
for m in 2024-01 2024-02 2024-03 2024-04 2024-05 2024-06; do
  MONTH=$m STAGES=clustering CLUSTER_K=6 bash run.sh
done
STAGES=stability bash run.sh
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
python src/clustering.py --month all --k 6
python3 src/cluster_stability.py
python src/experiments.py --only all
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
├── run.sh                     # comando único del pipeline completo
├── data/
│   ├── download.sh            # descarga reanudable
│   ├── download_range.py      # descarga paralela por rangos
│   ├── raw/                   # ZIP locales, no versionados
│   ├── csv/                   # CSV extraídos, no versionados
│   └── parquet/               # Parquet locales, no versionados
├── src/
│   ├── ingest.py              # F2-02: CSV → Parquet limpio
│   ├── queries.py             # F2-03: demanda, flujo neto y baseline
│   ├── clustering.py          # F3-01.3: k-means + PCA mensual y semestral
│   ├── cluster_stability.py   # F3-01.3: ARI y persistencia del déficit
│   └── experiments.py         # F3-02: CSV/Parquet, poda, broadcast y AQE
├── notebooks/                 # exploración auxiliar, no pipeline
├── dashboard/
│   ├── build.py               # F3-03: lee results/ y genera el HTML final
│   ├── index.html             # dashboard autocontenido (5.75 MB)
│   ├── requirements.txt       # Plotly, instalado en venv local
│   ├── fonts/                 # Outfit, DM Sans y JetBrains Mono embebidas
│   └── .venv/                 # entorno local, no versionado
├── results/
│   ├── quality.csv            # F3-01.1: métricas de ingesta
│   ├── demand_station_hour.csv # F3-01.2: generado, no versionado (~438 MB)
│   ├── net_flow_station.csv   # F3-01.2: flujo neto mes × estación
│   ├── od_matrix.csv          # F3-01.2: matriz OD, no versionada (~212 MB)
│   ├── station_clusters.csv   # F3-01.3: estación, clúster, recomendación y PCA
│   ├── cluster_profile.csv    # F3-01.3: perfil agregado por clúster
│   ├── clustering_metrics.csv # F3-01.3: SSE y silueta para k = 3..10
│   ├── clustering_pca.csv     # F3-01.3: varianza explicada por componente
│   ├── clustering_stability.csv # F3-01.3: ARI y persistencia por mes
│   ├── cluster_persistence.csv  # F3-01.3: persistencia por estación
│   ├── months/AAAA-MM/        # corridas mensuales (clustering y consultas)
│   └── perf/
│       ├── initial.csv        # tiempos Spark/DuckDB de F3-01
│       ├── clustering.csv     # tiempos y cobertura del clustering
│       ├── experiments.csv    # F3-02: 56 mediciones de optimización
│       ├── experiments.md     # F3-02: resumen y recomendaciones
│       ├── plans/             # EXPLAIN de consultas y experimentos
│       └── ui/                # capturas HTML/PNG de la Spark UI
├── docs/
│   ├── hito1.md
│   ├── dashboard-final.png    # captura de la vista del semestre
│   ├── informe.html           # fuente del informe final
│   ├── informe.pdf            # informe final (7 páginas)
│   ├── figures.py             # genera las figuras desde results/
│   ├── figures/               # figuras PNG del informe
│   └── build_informe.sh       # regenera el PDF con Chrome
└── .agent-memory/             # memoria local, no versionada
```

El material de la defensa (PDF, guion, demo y hoja de ensayo) se mantiene fuera
del repositorio en `../defensa-citibike/`; no se versiona aquí. Queda pendiente
el ensayo cronometrado (`F3-05.4`) y la defensa oral.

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
- **Clustering de enero (F2-04):** 1 991 estaciones (99.78 % de las salidas) con
  8 features estandarizadas; `k = 5` maximiza la silueta (0.3451) y separa un
  clúster de 129 estaciones con déficit de −9.15 %. El codo está en `k = 7`,
  pero su silueta cae a 0.2701. PCA 2D conserva el 51.46 % de la varianza
  (PC1 31.94 %, PC2 19.52 %).
- **Pipeline completo (F3-01.1–.2):** 18 807 481 viajes brutos → 18 753 050
  limpios (54 431 descartados, 0.2894 %), 6 particiones y 741.07 MB. Demanda:
  4 402 992 filas; flujo neto: 13 107 filas; OD: 3 195 188 pares. Checksums
  Spark/DuckDB idénticos; Spark 38.6 / 24.1 / 29.1 s y DuckDB 10.4 / 1.1 / 2.6 s.
- **Clustering final (F3-01.3):** 2 161 de 2 268 claves de estación (2 267
  estaciones reales + 1 llegada sin ID; 99.98 % de las salidas), una fila por
  estación con la media de sus meses activos y 8 features estandarizadas. `k = 6` (silueta 0.3101, SSE 8 790.60) es el menor `k` que
  aísla el clúster de déficit; `k = 3` maximiza la silueta (0.3511) pero solo
  separa demanda, y `k = 5` (0.3003) pierde el déficit. El clúster 3 tiene 104
  estaciones, flujo neto −5.17 % y **todas** con más salidas que llegadas. PCA 2D
  conserva 57.43 % (PC1 34.94 %, PC2 22.49 %). Detalle en
  `results/station_clusters.csv` y `results/cluster_profile.csv`.
- **Estabilidad (F3-01.3):** seis corridas mensuales con `k = 6`. El ARI frente
  a la corrida final va de 0.318 (enero) a 0.600 (abril), media 0.521. El clúster
  de déficit se aísla en enero, febrero y junio, pero en marzo–mayo `k-means` lo
  diluye. A nivel de estación, 96 de las 104 estaciones del déficit final pasan
  al menos 3 meses calendario en déficit y 25 pasan los 6; si se mira la
  proporción de meses activos, 98 pasan al menos la mitad y 28 todos sus meses
  activos. Persistencia media por estación 75.8 % y mediana 83.3 %; junio baja
  a 50 % por estacionalidad. Detalle en `results/clustering_stability.csv` y
  `results/cluster_persistence.csv`.
- **Optimización (F3-02):** en el experimento controlado de flujo neto sobre
  los 18 753 050 viajes, Parquet tarda 1.825 s frente a 45.241 s del CSV crudo
  (24.8×) y lee 109.87 MB frente a 7 019.77 MB (64×). La poda por `start_month` baja de
  2.501 s a 0.297 s (8.4×) y de 109.87 MB a 11.01 MB; leer 13 columnas tarda
  29.6× más que leer una. El broadcast join de la dimensión de estaciones
  (2 242 filas) baja de 6.715 s a 1.388 s y elimina 84.25 MB de shuffle. AQE
  activo reduce las particiones de salida (4 frente a 16) y el peak execution
  memory (976 frente a 1 280 MB) con un tiempo similar; 64 particiones solo
  mejora ~3.8 % el shuffle. Detalle en `results/perf/experiments.md`.
- **Dashboard final (F3-03):** `dashboard/index.html` autocontenido (5.75 MB)
  con datos del semestre y selector de periodo (semestre + 6 meses). Cuatro
  vistas interactivas: mapa de 2 161 estaciones coloreado por 6 clústeres,
  demanda por mes/día y hora con filtro por clúster, top 12 de salidas y
  extremos de flujo neto, y rendimiento/estabilidad con tiempos Spark/DuckDB,
  particiones, shuffle, 56 mediciones de optimización, ARI mensual y
  persistencia del déficit. Al elegir un mes, el mapa, el heatmap, el top y los
  KPIs usan la actividad de ese mes; la agrupación mostrada es siempre la final
  del semestre. Fuentes Outfit, DM Sans y JetBrains Mono embebidas, sin CDN ni
  teselas. Verificado sin red en Chrome headless con 25 comprobaciones y
  capturado en `docs/dashboard-final.png`.
- **Métricas completas:** `results/quality.csv`, `results/perf/initial.csv`,
  `results/perf/clustering.csv` y `results/perf/experiments.csv` (tiempos,
  memoria, particiones, shuffle, cobertura, elección de `k` y optimización).
  Planes finales en `results/perf/plans/`; capturas de la Spark UI en
  `results/perf/ui/`.
- **Estado:** F3-01.1–.3, F3-02, F3-03, F3-04 y F3-06 cerradas (reproducibilidad
  verificada desde un clon limpio el 2026-12-14). Pendientes F3-05.4 (ensayo
  cronometrado) y la defensa oral; F2-06.3 sigue en pausa por la publicación
  del repositorio.

## Informe final

El informe final está en `docs/informe.pdf` (7 páginas, máximo 10). La fuente es
`docs/informe.html`; las figuras se generan desde `results/` con
`docs/figures.py`, y todo se reconstruye con:

```bash
bash docs/build_informe.sh
```

El script requiere Chrome/Chromium, `pdfinfo` y el Python del host con pandas,
matplotlib y numpy. Si falta el CSV grande de demanda (`results/demand_station_hour.csv`,
no versionado), conserva las figuras ya versionadas en `docs/figures/`. El PDF
incluye las secciones exigidas por la orientación:
resumen y pregunta, dataset y calidad, arquitectura y reproducibilidad, pipeline
Spark, algoritmo y análisis avanzado, resultados, dashboard, rendimiento y
cuellos de botella, ética y limitaciones, y conclusiones con referencias IEEE.

## Limitaciones

- El periodo 2024-01 a 2024-06 cubre medio año; no incluye el verano completo ni
  el invierno siguiente, así que la estacionalidad se describe, no se extrapola.
- El clustering final usa `k = 6` por interpretabilidad: la silueta máxima
  (`k = 3`, 0.3511) solo separa demanda y pierde el déficit; `k = 5` (0.3003)
  tampoco lo conserva, y `k = 6` (0.3101) es el menor que lo aísla. La
  estabilidad es parcial: el clúster de déficit no se aísla en marzo–mayo,
  aunque 96 de las 104 estaciones siguen en déficit individual al menos 3 meses
  calendario y 25 los 6; por proporción de meses activos, 98 pasan al menos la
  mitad y 28 todos sus meses activos.
- El Parquet limpio de enero es **10.0045 %** del total de viajes
  (1 881 587 / 18 807 481), justo en el límite inferior del 10–20 % del Hito 2.
  Se decidió (2026-12-05) entregar el prototipo solo con enero y documentar el
  margen; el Hito 3 procesa los 6 meses completos.
- El entorno es una laptop con 6.9 GB de RAM: se usa `local[2]` y driver de 2 GB.
  El rendimiento se mide, no se supone.
- DuckDB fue más rápido que Spark también con los 6 meses (10.4 s frente a
  38.6 s en demanda; 2.6 s frente a 29.1 s en OD). Es esperable en una sola
  máquina; Spark se justifica por el pipeline y la escala, no por este baseline.
  F3-02 confirmó que las mayores ganancias vienen de Parquet, la poda y el
  broadcast, no de AQE.
- Las diferencias entre AQE on/off y 16/64 particiones en los 6 meses están
  dentro de ~2.5 %, así que no se cambia el valor por defecto 16. El detalle y
  las repeticiones están en `results/perf/experiments.md`.
- `results/demand_station_hour.csv` (~438 MB) y `results/od_matrix.csv`
  (~212 MB) no se versionan; se regeneran con
  `MONTH=all STAGES=queries bash run.sh`. El dashboard agrega la demanda en
  memoria (día × hora y por estación) antes de incrustarla.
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
- [x] F3-01.1: ingesta y validación de 2024-01 a 2024-06.
- [x] F3-01.2: demanda, flujo neto y matriz OD de los 6 meses.
- [x] F3-01.3: clustering final del semestre y estabilidad mensual.
- [x] F3-02: experimentos de CSV/Parquet, poda, broadcast, AQE y shuffle.
- [x] F3-03: dashboard final del semestre con selector de mes, rendimiento y estabilidad.
- [x] F3-04: informe final en PDF (7 páginas, `docs/informe.pdf`).
- [ ] F3-05: defensa individual y demo (material listo fuera del repo; pendiente el ensayo cronometrado y la defensa oral).
- [x] F3-06: reproducibilidad desde un clon limpio verificada el 2026-12-14.

## Memoria del proyecto

Los agentes deben leer `AGENTS.md` y desde ahí `.agent-memory/STATE.md`,
`TASKS.md` y `MEMORY.md`. Esa carpeta es local y no se versiona.
