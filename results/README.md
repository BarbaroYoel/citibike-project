# Resultados agregados

Esta carpeta es el contrato entre Spark y el dashboard. El dashboard lee solo
archivos de aquí, nunca los CSV crudos.

| Archivo | Contenido | Estado |
|---|---|---|
| `quality.csv` | Filas crudas/limpias, descartes y métricas de ingesta | ✅ F2-02 |
| `demand_station_hour.csv` | Demanda por estación, hora y día (605 547 filas, ~60 MB) | ✅ F2-03 |
| `net_flow_station.csv` | Flujo neto por estación (2 170 filas) | ✅ F2-03 |
| `station_clusters.csv` | Clústeres de estaciones y recomendación | ⬜ F2-04 |
| `perf/initial.csv` | Tiempos, memoria, particiones y shuffle de Spark y DuckDB | ✅ F2-03 |
| `perf/plans/` | Planes finales de Spark (AQE) para demanda y flujo neto | ✅ F2-03 |

Notas:

- `demand_station_hour.csv` supera los 50 MB y se genera localmente; no se
  versiona (ver `.gitignore`). Se puede reproducir con `python src/queries.py`.
- `net_flow_station.csv`, `perf/initial.csv` y los planes sí se versionan porque
  son pequeños y sirven como evidencia.
- Los checksums de Spark y DuckDB coinciden: demanda 605 547 filas y
  1 881 587 salidas; flujo neto 2 170 estaciones con 1 881 587 salidas,
  1 881 587 llegadas y suma de flujo neto 0.

Los Parquet limpios y los CSV extraídos son datos locales de trabajo y no se
versionan.
