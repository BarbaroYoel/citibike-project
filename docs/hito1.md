# Hito 1 — Propuesta de Proyecto Final

**Título:** Movilidad urbana con Citi Bike: demanda, flujo neto y clústeres de estaciones para rebalanceo

**Estudiante:** Barbaro Yoel Martínez González

**Fecha:** 20 de noviembre de 2026

**Asignatura:** Procesamiento de Grandes Volúmenes de Datos

## 1. Pregunta principal y subpreguntas

**Pregunta principal:** ¿Qué estaciones y franjas horarias concentran la demanda de Citi Bike y qué grupos de estaciones conviene tratar juntos para el rebalanceo?

**Subpreguntas:**

1.  ¿Cómo varía la demanda de salida por estación, hora y día, y qué estaciones concentran los picos?
2.  ¿Qué estaciones presentan mayor flujo neto (llegadas − salidas) y en qué franjas horarias?
3.  ¿Qué clústeres de estaciones emergen y qué estrategia de rebalanceo sugiere cada uno?

Se analizan todos los viajes del periodo (no una muestra del 1 %); la unidad de análisis es la estación y la hora local de Nueva York.

## 2. Dataset, URL, licencia, volumen y periodo

- **Fuente y URL:** Citi Bike Trip Data (Lyft Bikes and Scooters), Tema 1 del catálogo; no se usa en L01–L08. <https://s3.amazonaws.com/tripdata/index.html>. Descarga directa, sin cuenta.
- **Licencia:** Citi Bike Data Sharing Policy (<https://www.citibikenyc.com/data-sharing-policy>). Permite uso académico, análisis y publicación de resultados; prohíbe redistribuir el dataset como tal. Solo se publicarán agregados y código.
- **Periodo:** 2024-01-01 a 2024-06-30 (6 meses), para capturar el contraste invierno–verano y respetar el límite de 5 GB brutos.
- **Volumen:** 6 ZIP = 3.68 GB (contenedores ZIP sin compresión adicional; los CSV ocupan lo mismo). Total verificado: **18 807 497 viajes**. Enero: **1 888 086 viajes** en 2 CSV; en una prueba previa quedaron 1 881 587 filas tras limpieza (6 499 descartados, 0.344 %) y \~97 MB en Parquet; ese archivo ya no está en el repo. Proyección de Parquet para los 6 meses: \<1 GB.
- **Formato y limpieza:** ZIP mensuales con uno o varios CSV de 13 columnas; sin identificadores personales. Se filtran duraciones \>0 y ≤24 h, coordenadas fuera de NYC/Jersey City, IDs de estación normalizados y duplicados por `ride_id`.

## 3. Justificación de escala

3.68 GB y **18 807 497 viajes** superan los umbrales del curso (\>1 GB y \>5 M filas) y quedan por debajo de los límites de 5 GB brutos y 2 GB procesados. Limpieza, Parquet particionado, agregaciones estación × hora × día, flujo neto y clustering sobre \~2 000 estaciones generan varios *shuffles*. Se usan 6 meses y no 12 porque la proyección con 12 meses es \~8.7 GB y superaría el límite de 5 GB brutos. Enero es 1 de 6 meses (16.7 % del periodo) pero solo **10.04 % de los viajes** (1 888 086 / 18 807 497); cumple el 10–20 % exigido en el Hito 2, aunque en el límite inferior. Si se quiere margen, se usará una muestra aleatoria del 15 %; el Hito 3 escala a los 6 meses. DuckDB será solo baseline sobre el mismo Parquet; Spark será el motor principal. La justificación incluirá una estimación de memoria y la medición del baseline, siguiendo el criterio de “no distribuyas sin medir” del material [5].

## 4. Arquitectura propuesta

`S3 → download.sh → CSV → Spark (limpieza) → Parquet (mes) → Spark SQL → k-means + PCA → results/ → dashboard Plotly`

- **Ingesta:** descarga reanudable y verificada; se leen todos los `.csv` de cada ZIP.
- **Parquet:** particionado por `start_month` (6 particiones, archivos de \~100–200 MB); si se requiere poda diaria, se generará además una tabla agregada por día. Se limpiarán las fechas fuera del periodo antes de particionar para evitar directorios espurios.
- **Análisis:** Spark SQL/DataFrame con agregaciones, ventanas y join; flujo neto = llegadas − salidas. Optimización medida: poda de columnas y particiones, *broadcast join*, AQE y ajuste de *shuffle* (8/16/32/64); evidencia con `EXPLAIN`, plan final de Spark UI y métricas de bytes/tiempo.

## 5. Técnica de C08–C13

Se aplicará **k-means** sobre estaciones con latitud, longitud, demanda (`log1p`), flujo neto relativo, proporción de fin de semana y proporción en hora punta; las features se estandarizan y **PCA** se usa para visualizar los clústeres en 2D, siguiendo C09 y C10 del material [5]. El número de clústeres se elige con codo (SSE) y silueta, probando k = 3…10, y se filtran estaciones con menos de 100 viajes. La validación combina silueta, tamaño y estabilidad, más una interpretación operativa (residencial, oficinas, turístico, mixto). Salida: `results/station_clusters.csv` con estación, clúster, demanda, flujo neto y recomendación de rebalanceo.

## 6. Dashboard previsto

Dashboard en **Plotly HTML** sin servidor (`python dashboard/build.py`), leyendo solo agregados de `results/`. Vistas: (1) mapa de estaciones por demanda o flujo neto, con hover y zoom; (2) mapa de calor hora × día con selector de mes o clúster; (3) top de estaciones y perfiles de clúster con dropdown; (4) vista de rendimiento con tiempos, filas, particiones, *shuffle* y comparación Spark frente a DuckDB. La interacción real incluye filtros, hover y zoom. El comando y una captura quedarán en el README y en el informe.

## 7. Riesgos y plan de contingencia

| Riesgo | Mitigación |
|----|----|
| Varios CSV por ZIP y cambios de esquema | Esquema explícito; validar columnas y conteos por mes. |
| Coordenadas o duraciones anómalas | Caja NYC/Jersey City; 0 \< duración ≤ 24 h; reportar % descartado. |
| DST de marzo e IDs inconsistentes | Hora local; marcar viajes que cruzan DST; normalizar IDs. |
| Volumen alto para una laptop | 6 meses, columnas necesarias, Parquet, `local[2]`, *shuffle* medido (8/16/32/64), subset 10–20 % para el Hito 2. |
| Descarga interrumpida o ZIP corrupto | `curl -C -`, tamaño esperado, `unzip -t`. |
| Estaciones con pocos viajes o clústeres inestables | Umbral de viajes, `log1p`, estandarización, codo/silueta. |

## 8. Cronograma personal

Plan de 4 semanas (≈10–12 h/semana), alineado con los hitos:

| Sem. | Actividad | Entregable |
|----|----|----|
| 1 | Hito 1; licencia; enero validado | Hito 1 + enero Parquet |
| 2 | Hito 2: enero (10.04 % de viajes), Parquet, baseline, 2 consultas, dashboard y medición | Hito 2: prototipo |
| 3 | Feb–jun; pipeline completo; k-means/PCA | Hito 2/3 |
| 4 | Optimización; dashboard final; informe/defensa | Hito 3 + defensa |

## Nota de verificación (2026-12-05)

Al generar el primer Parquet se verificaron los conteos leyendo los CSV fila a fila, en lugar de usar `wc -l`. Correcciones:

- **Enero:** 1 888 085 filas brutas (no 1 888 086), 1 881 587 limpias y **6 498 descartadas (0.3442 %)**, no 6 499. El conteo limpio de la prueba anterior coincide.
- **Total de 6 meses:** **18 807 481 viajes** (no 18 807 497). La diferencia aparece porque hay 2–5 CSV por ZIP y el conteo anterior restó una sola cabecera por mes; ahora se resta una cabecera por archivo.
- **Parquet de enero:** **74.1 MB** en 1 archivo con `TIMESTAMP_MILLIS` y Snappy (la estimación previa era ~97 MB). La proyección de los 6 meses sigue por debajo de 1 GB.
- **Porcentaje de enero:** 10.0390 % bruto y 10.0045 % limpio sobre el total corregido; el 10.04 % se mantiene a dos decimales.
- **Timestamps:** se escriben como `TIMESTAMP_MILLIS` (UTC explícito). DuckDB los lee como `TIMESTAMP WITH TIME ZONE`; para el baseline hay que fijar `TimeZone='America/New_York'`.
- **IDs de estación (F2-03):** 92 estaciones aparecían con dos IDs por ceros finales (`6948.1` y `6948.10`, mismo nombre y coordenadas). Se unificaron en la ingesta: 2 262 IDs → 2 170, sin conflictos. Sin la corrección, el flujo neto por estación producía valores artificiales de ±100 %.

## 9. Referencias

[1] Lyft Bikes and Scooters, “Citi Bike Trip Data,” 2024. <https://s3.amazonaws.com/tripdata/index.html>.

[2] Lyft Bikes and Scooters, “Citi Bike Data Sharing Policy,” 2026. <https://www.citibikenyc.com/data-sharing-policy>.

[3] Colectivo de la asignatura, “Orientación del Proyecto Final Individual,” 2026.

[4] Colectivo de la asignatura, “Catálogo de los 8 temas,” 2026.

[5] D. Guerrero Montero, “Procesamiento de Grandes Volúmenes de Datos,” 2026.
