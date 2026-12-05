# Resultados agregados

Esta carpeta es el contrato entre Spark y el dashboard. El dashboard lee solo
archivos de aquí, nunca los CSV crudos.

Archivos previstos:

| Archivo | Contenido | Estado |
|---|---|---|
| `quality.csv` | Filas crudas/limpias, descartes y métricas de ingesta | ✅ F2-02 |
| `demand_station_hour.csv` | Demanda por estación, hora y día | ⬜ F2-03 |
| `net_flow_station.csv` | Flujo neto por estación | ⬜ F2-03 |
| `station_clusters.csv` | Clústeres de estaciones y recomendación | ⬜ F2-04 |
| `perf/initial.csv` | Tiempos, memoria, particiones y shuffle | ⬜ F2-03 |

Los Parquet limpios y los CSV extraídos son datos locales de trabajo y no se
versionan.
