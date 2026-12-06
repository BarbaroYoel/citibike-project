# Resultados agregados

Esta carpeta es el contrato entre Spark y el dashboard. El dashboard lee solo
archivos de aquí, nunca los CSV crudos.

| Archivo | Contenido | Estado |
|---|---|---|
| `quality.csv` | Filas crudas/limpias, descartes y métricas de ingesta | ✅ F2-02 |
| `demand_station_hour.csv` | Demanda por estación, hora y día (605 547 filas, ~60 MB) | ✅ F2-03 |
| `net_flow_station.csv` | Flujo neto por estación (2 170 filas) | ✅ F2-03 |
| `station_clusters.csv` | Estación, features, clúster, etiqueta, recomendación y PCA 2D (1 991 filas) | ✅ F2-04 |
| `cluster_profile.csv` | Perfil agregado de cada clúster y recomendación de rebalanceo | ✅ F2-04 |
| `clustering_metrics.csv` | SSE (codo) y silueta para `k = 3..10` | ✅ F2-04 |
| `clustering_pca.csv` | Varianza explicada por cada componente PCA | ✅ F2-04 |
| `perf/initial.csv` | Tiempos, memoria, particiones y shuffle de Spark y DuckDB | ✅ F2-03 |
| `perf/clustering.csv` | Tiempo, memoria, cobertura y elección de `k` del clustering | ✅ F2-04 |
| `perf/plans/` | Planes finales de Spark (AQE) para demanda y flujo neto | ✅ F2-03 |

Notas:

- `demand_station_hour.csv` supera los 50 MB y se genera localmente; no se
  versiona (ver `.gitignore`). Se puede reproducir con `python src/queries.py`.
- `net_flow_station.csv`, `perf/initial.csv`, los planes y las salidas de
  clustering sí se versionan porque son pequeños y sirven como evidencia.
- Los checksums de Spark y DuckDB coinciden: demanda 605 547 filas y
  1 881 587 salidas; flujo neto 2 170 estaciones con 1 881 587 salidas,
  1 881 587 llegadas y suma de flujo neto 0.
- **Clustering (F2-04):** se conservan 1 991 de 2 170 estaciones (viajes totales
  ≥ 100), que cubren el 99.78 % de las salidas de enero. `k = 5` maximiza la
  silueta (0.3451); el codo de la SSE queda en `k = 7`, pero ahí la silueta baja
  a 0.2701. PCA 2D conserva el 51.46 % de la varianza (PC1 31.94 %, PC2 19.52 %).
  El clúster 2 (129 estaciones) es el único con déficit marcado: flujo neto
  −9.15 % y todas sus estaciones con más salidas que llegadas.

## Consumo por el dashboard (F2-05)

`dashboard/build.py` lee solo estos archivos y genera `dashboard/index.html`
autocontenido (Plotly embebido, sin CDN ni peticiones de red):

| Vista | Archivos |
|---|---|
| Mapa de clústeres y tarjetas | `station_clusters.csv`, `cluster_profile.csv` |
| Heatmap día × hora | `demand_station_hour.csv` (agregado a 31 × 24 antes de incrustar) |
| Top de estaciones | `demand_station_hour.csv`, `net_flow_station.csv` |
| Rendimiento y elección de k | `quality.csv`, `perf/initial.csv`, `perf/clustering.csv`, `clustering_metrics.csv`, `clustering_pca.csv` |

Comando:

```bash
dashboard/.venv/bin/python dashboard/build.py --month 2024-01
```

Verificado el 2026-12-05: 4.99 MB, 1 881 587 salidas, 1 991 estaciones y
5 clústeres; sin etiquetas `<script src>` ni `url(http...)`; Chrome headless
renderizó las 5 figuras con el DNS bloqueado.

Los Parquet limpios y los CSV extraídos son datos locales de trabajo y no se
versionan.
