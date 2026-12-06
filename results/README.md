# Resultados agregados

Esta carpeta es el contrato entre Spark y el dashboard. El dashboard lee solo
archivos de aquí, nunca los CSV crudos.

La corrida final del semestre escribe en la raíz (`results/`); las corridas
mensuales escriben en `results/months/AAAA-MM/` y no pisan la raíz.

## Corrida final 2024-01 a 2024-06

| Archivo | Contenido | Estado |
|---|---|---|
| `quality.csv` | Filas crudas/limpias, descartes y métricas de ingesta (6 meses) | ✅ F3-01.1 |
| `demand_station_hour.csv` | Demanda por estación, día y hora (4 402 992 filas, 437.68 MB) | ✅ F3-01.2 |
| `net_flow_station.csv` | Flujo neto por mes × estación (13 107 filas, 1.34 MB) | ✅ F3-01.2 |
| `od_matrix.csv` | Matriz origen–destino (3 195 188 pares, 211.55 MB) | ✅ F3-01.2 |
| `station_clusters.csv` | 2 161 estaciones, features, clúster, etiqueta, recomendación y PCA 2D | ✅ F3-01.3 |
| `cluster_profile.csv` | Perfil de los 6 clústeres con totales reales del semestre | ✅ F3-01.3 |
| `clustering_metrics.csv` | SSE (codo) y silueta para `k = 3..10` | ✅ F3-01.3 |
| `clustering_pca.csv` | Varianza explicada por componente PCA | ✅ F3-01.3 |
| `clustering_stability.csv` | ARI y persistencia del déficit por mes (6 filas) | ✅ F3-01.3 |
| `cluster_persistence.csv` | Persistencia por estación (2 161 filas) | ✅ F3-01.3 |
| `perf/initial.csv` | Tiempos, memoria, particiones y shuffle de Spark y DuckDB | ✅ F3-01.2 |
| `perf/clustering.csv` | Tiempo, memoria, cobertura y elección de `k` | ✅ F3-01.3 |
| `perf/plans/` | Planes finales de Spark (AQE) de demanda, flujo neto y OD | ✅ F3-01.2 |

## Corridas mensuales

Cada `results/months/AAAA-MM/` contiene la salida de `MONTH=AAAA-MM` con
`CLUSTER_K=6`:

- `station_clusters.csv`: estaciones del mes y su clúster (1 991–2 133 filas).
- `cluster_profile.csv`, `clustering_metrics.csv`, `clustering_pca.csv`.
- `perf/clustering.csv`.

`results/months/2024-01/` conserva además la prueba de F3-01.2 con demanda,
flujo neto y OD de enero. Los archivos grandes (`demand_station_hour.csv` y
`od_matrix.csv`) no se versionan.

## Validación

- **Ingesta:** 18 807 481 brutos → 18 753 050 limpios; 54 431 descartados
  (0.2894 %); 6 particiones, 741.07 MB y 10 archivos.
- **Checksums Spark/DuckDB:** demanda `(4 402 992, 18 753 050, 25 363 968 175)`;
  flujo neto `(13 107, 18 753 050, 18 753 050, 0)`; OD
  `(3 195 188, 18 753 050)`. Coinciden en las tres consultas.
- **Rendimiento Spark:** demanda 38.588 s, flujo neto 24.099 s y OD 29.101 s;
  DuckDB 10.398 s, 1.100 s y 2.562 s. DuckDB es más rápido con estos volúmenes;
  Spark se justifica por el pipeline y la escala, no por el baseline.
- **Clustering final:** 2 161 de 2 268 claves de estación (2 267 reales + 1
  llegada sin ID; 99.9797 % de las salidas), una fila por estación con la media
  de sus meses activos. `k = 6`: silueta
  0.3101 y SSE 8 790.60. PCA 2D conserva 57.43 % (PC1 34.94 %, PC2 22.49 %).
  El clúster 3 es de déficit: 104 estaciones, 417 808 salidas y 376 738
  llegadas en el semestre, flujo neto −41 070 (−5.17 %), y las 104 con más
  salidas que llegadas.
- **Elección de k:** la silueta máxima es `k = 3` (0.3511), pero solo separa
  demanda y pierde el déficit; `k = 5` (0.3003) tampoco lo conserva; `k = 6`
  (0.3101) es el menor `k` que aísla el clúster de déficit.
- **Estabilidad:** ARI medio 0.5207 (mín. 0.3184 en enero, máx. 0.5997 en
  abril). La silueta mensual con `k = 6` va de 0.2677 a 0.3046. El clúster de
  déficit se aísla en enero, febrero y junio; en marzo–mayo k-means lo diluye.
  A nivel de estación, las 104 estaciones del déficit final tienen persistencia
  media 75.8 % y mediana 83.3 %; 98 están en déficit al menos 3 meses y 28 los
  6 meses. Junio baja a 50 %, coherente con la estacionalidad.
- **Cobertura del perfil:** las estaciones conservadas suman 18 749 249 salidas
  y 18 747 290 llegadas; el 0.02 % restante son estaciones de baja actividad o
  sin salidas, excluidas del clustering.

## Consumo por el dashboard

`dashboard/build.py` lee solo estos archivos y genera `dashboard/index.html`
autocontenido (Plotly embebido, sin CDN ni peticiones de red):

| Vista | Archivos |
|---|---|
| Mapa de clústeres y tarjetas | `station_clusters.csv`, `cluster_profile.csv` |
| Heatmap día × hora | `demand_station_hour.csv` (agregado a 31 × 24 antes de incrustar) |
| Top de estaciones | `demand_station_hour.csv`, `net_flow_station.csv` |
| Rendimiento y elección de k | `quality.csv`, `perf/initial.csv`, `perf/clustering.csv`, `clustering_metrics.csv`, `clustering_pca.csv` |

Comandos:

```bash
# Clustering final del semestre
MONTH=all STAGES=clustering CLUSTER_K=6 bash run.sh

# Corridas mensuales para la comparación
for m in 2024-01 2024-02 2024-03 2024-04 2024-05 2024-06; do
  MONTH=$m STAGES=clustering CLUSTER_K=6 bash run.sh
done

# Estabilidad mensual vs. corrida final
STAGES=stability bash run.sh

# Dashboard de enero (prueba de regresión)
MONTH=2024-01 STAGES=dashboard bash run.sh
```

Verificado el 2026-12-06: `dashboard/index.html` de 5.26 MB con 1 881 587
salidas, 1 991 estaciones y 6 clústeres; sin etiquetas `<script src>` ni
`url(http...)`; Chrome headless renderizó las figuras con el DNS bloqueado.

Los Parquet limpios y los CSV crudos son datos locales de trabajo y no se
versionan.
