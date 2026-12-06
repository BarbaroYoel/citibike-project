# Experimentos de optimización F3-02

Mediciones sobre el Parquet limpio de 2024-01 a 2024-06 (**18 753 050 viajes**)
con Spark 3.5.1, `local[2]`, driver de 2 GB y zona horaria
`America/New_York`. La tabla completa está en `experiments.csv`; los planes
iniciales y finales en `plans/experiments/`; las capturas de la UI en `ui/`.

## Método

Cada variante ejecuta la misma consulta lógica y una acción que materializa el
resultado (agregados de control), sin escribir el CSV final. Por eso los
tiempos no son directamente comparables con `initial.csv`, que incluye
`coalesce(1)` y la escritura del CSV. Las comparaciones grandes usan una
repetición; la rejilla AQE usa 3 repeticiones en enero y 4 en la confirmación
de 6 meses. Se reporta la mediana.

## 1. CSV frente a Parquet

Consulta de flujo neto (`net_flow`).

| Ámbito | Formato | Mediana | Bytes leídos | Filas de salida |
|---|---|---:|---:|---:|
| Enero | CSV crudo | 2.267 s | 704.13 MB | 2 264 |
| Enero | Parquet limpio | 0.545 s | 11.01 MB | 2 170 |
| 6 meses | CSV crudo | 45.241 s | 7 019.77 MB | 14 201 |
| 6 meses | Parquet limpio | 1.825 s | 109.87 MB | 13 107 |

- Parquet es **4.2×** más rápido en enero y **24.8×** más rápido en los 6 meses.
- Lee **64×** menos bytes en ambos casos gracias a la compresión y a la poda de
  columnas.
- El CSV es crudo y el Parquet está limpio: 18 807 481 frente a 18 753 050
  filas (0.29 % de diferencia). La diferencia de tiempo es mucho mayor que la
  diferencia de filas.
- Los 7 019.77 MB del CSV corresponden a dos pasadas (salidas y llegadas); el
  Parquet solo lee las columnas proyectadas.

## 2. Poda de particiones

Consulta de flujo neto sobre Parquet.

| Variante | Tiempo | Bytes leídos | Particiones |
|---|---:|---:|---|
| Sin filtro (6 meses) | 2.501 s | 109.87 MB | 6 |
| Filtro `start_month = '2024-01'` | 0.297 s | 11.01 MB | 1 |
| Filtro `started_at` en enero | 0.461 s | 33.75 MB | 6 |

- Filtrar por la columna de partición es **8.4×** más rápido y lee **10×**
  menos bytes que recorrer las 6 particiones.
- El filtro por `started_at` no poda particiones (`PartitionFilters: []`), pero
  las estadísticas de los row groups sí descartan parte del archivo: lee
  33.75 MB, **3.1×** más que el filtro por `start_month`.
- Planos: `pruning_start_month_initial.txt` muestra
  `PartitionFilters: [isnotnull(start_month), (start_month = 2024-01)]`;
  `pruning_started_at_initial.txt` muestra `PartitionFilters: []` y
  `PushedFilters` sobre `started_at`.

## 3. Poda de columnas

Agregación sobre 1, 5 y las 13 columnas del Parquet (mediana de 3 repeticiones).

| Variante | Mediana | Bytes leídos |
|---|---:|---:|
| 1 columna (`duration_sec`) | 0.214 s | 31.05 MB |
| 5 columnas numéricas | 0.363 s | 140.22 MB |
| 13 columnas | 6.339 s | 746.73 MB |

- Leer las 13 columnas tarda **29.6×** más y lee **24×** más bytes que leer una.
- El plan inicial de `columns_one_column_initial.txt` muestra
  `ReadSchema: struct<duration_sec:bigint>`; el de `columns_all_columns_initial.txt`
  incluye las 13 columnas.
- Por eso `src/queries.py` selecciona explícitamente las columnas que necesita
  en `read_trips`.

## 4. Broadcast join de la dimensión de estaciones

Join de 18 753 050 salidas con una dimensión cacheada de **2 242 estaciones**
(`station_id`, nombre, latitud y longitud); AQE off y
`autoBroadcastJoinThreshold=-1`.

| Variante | Tiempo | Shuffle escrito | Peak execution | Particiones |
|---|---:|---:|---:|---:|
| `BroadcastHashJoin` (hint) | 1.388 s | 0.00 MB | 257 MB | 8 |
| `SortMergeJoin` | 6.715 s | 84.25 MB | 1 344 MB | 16 |

- El broadcast es **4.8×** más rápido, no genera shuffle y usa **5.2×** menos
  memoria de ejecución.
- Planos: `broadcast_broadcast_final.txt` contiene `BroadcastHashJoin`;
  `broadcast_sort_merge_final.txt` contiene `SortMergeJoin`.

## 5. AQE y `spark.sql.shuffle.partitions`

Consulta de demanda. Rejilla en enero (3 repeticiones por celda):

| AQE | Particiones | Mediana | Shuffle escrito | Peak execution | Particiones de salida |
|---:|---:|---:|---:|---:|---:|
| on | 8 | 2.128 s | 20.20 MB | 228 MB | 3 |
| on | 16 | 1.932 s | 19.78 MB | 160 MB | 3 |
| on | 32 | 1.906 s | 19.33 MB | 160 MB | 3 |
| on | 64 | **1.841 s** | 18.95 MB | 160 MB | 2 |
| off | 8 | 1.853 s | 20.20 MB | 544 MB | 8 |
| off | 16 | 1.912 s | 19.81 MB | 1 062 MB | 16 |
| off | 32 | 2.039 s | 19.47 MB | 2 088 MB | 32 |
| off | 64 | 2.287 s | 19.67 MB | 4 137 MB | 64 |

Confirmación en los 6 meses (4 repeticiones):

| Configuración | Mediana | Shuffle escrito | Peak execution | Particiones de salida |
|---|---:|---:|---:|---:|
| AQE on, 16 | 12.654 s | 169.38 MB | 976 MB | 4 |
| AQE on, 64 | 12.400 s | 163.06 MB | 1 028 MB | 4 |
| AQE off, 16 | **12.339 s** | 169.52 MB | 1 280 MB | 16 |

Lectura:

- En enero la mejor celda es **AQE on + 64** (1.841 s), pero AQE off + 8
  (1.853 s) y AQE off + 16 (1.912 s) están muy cerca.
- En los 6 meses las tres configuraciones medidas quedan dentro del **2.5 %**:
  AQE off + 16 es 0.5 % más rápido que AQE on + 64 y AQE on + 16 es 2.1 % más
  lento que AQE on + 64. La diferencia no es concluyente.
- AQE sí reduce las **particiones de salida** (4 frente a 16 sin AQE) y el
  **peak execution memory** (976–1028 MB frente a 1280 MB), con un tiempo
  similar. Esa es la razón para mantenerlo activo.
- 64 particiones reduce el shuffle ~3.8 % frente a 16 con AQE, pero no mejora
  el tiempo de forma consistente.

**Recomendación:** mantener `spark.sql.adaptive.enabled=true` y
`spark.sql.shuffle.partitions=16` en el pipeline. Si en el futuro la demanda es
el cuello de botella, `64` es un candidato a probar con más repeticiones; no se
cambia el valor por una diferencia dentro del ruido.

## Resumen de decisiones

1. **Parquet** para consultas repetidas; CSV solo para la ingesta.
2. **Filtrar por `start_month`** cuando se consulta un mes; el filtro por
   `started_at` no poda particiones.
3. **Seleccionar columnas explícitamente**; Parquet solo lee el `ReadSchema`
   proyectado.
4. **Broadcast** de la dimensión de estaciones en joins; evita 84 MB de shuffle
   y reduce el tiempo 4.8×.
5. **AQE activo y 16 particiones** como ajuste estable; 64 es una alternativa
   marginal.

## Artefactos

- `results/perf/experiments.csv`: 56 filas con tiempos, bytes, shuffle, memoria,
  checksums, rutas a planes y capturas.
- `results/perf/plans/experiments/`: 112 planes iniciales/finales.
- `results/perf/ui/`: 30 instantáneas HTML (jobs, stages y SQL) y 2 capturas PNG
  de la Spark UI (`spark_ui_jobs.png`, `spark_ui_stages.png`).
- Comando: `STAGES=experiments bash run.sh` o
  `EXPERIMENTS_ONLY=aqe STAGES=experiments bash run.sh`.
