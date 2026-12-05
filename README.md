# Citi Bike Project

Proyecto final individual de **Procesamiento de Grandes Volúmenes de Datos (PGVD)**.

## Pregunta

¿Qué estaciones y franjas horarias concentran la demanda de Citi Bike y qué grupos de estaciones conviene tratar juntos para el rebalanceo?

## Dataset

- **Fuente:** Citi Bike Trip Data, bucket público de S3.
- **URL:** https://s3.amazonaws.com/tripdata/index.html
- **Licencia:** Citi Bike Data Sharing Policy.
- **Periodo:** 2024-01 a 2024-06 (6 meses; dentro de los límites de 5 GB brutos y 2 GB procesados).
- **Volumen:** 3.68 GB comprimidos; millones de viajes.
- **Formato:** ZIP mensuales con uno o varios CSV.
- **Descargado:** 6 ZIP (202401–202406) en `data/raw/`, verificados con `unzip -tq`.

## Hito 1

La propuesta está en [`docs/hito1.md`](docs/hito1.md).

## Descarga

```bash
bash data/download.sh
```

Por defecto descarga solo enero. Para descargar los seis meses:

```bash
MONTHS="202401 202402 202403 202404 202405 202406" bash data/download.sh
```

Es reanudable: si se corta, vuelve a ejecutar el mismo comando.

La transferencia usa 8 peticiones HTTP paralelas por rangos (`data/download_range.py`,
sin dependencias). Se puede ajustar con `CONNECTIONS=16` o desactivar con `PARALLEL=0`
para volver a `curl`. Cada rango completado queda registrado en un manifest, así que
una interrupción no pierde lo ya bajado.

## Estructura

```text
citibike-project/
├── README.md
├── AGENTS.md            # protocolo para agentes de IA
├── .gitignore
├── requirements.txt
├── data/
│   ├── download.sh
│   ├── download_range.py
│   └── raw/             # ZIP mensuales (local, no versionado)
├── docs/
│   ├── hito1.md
│   ├── orientacion-proyecto-final.pdf
│   ├── catalogo-temas.pdf
│   └── material-pgvd-v7-2026.pdf
└── .agent-memory/       # memoria local del agente (no versionada)
```

## Memoria del proyecto

Los agentes deben leer `AGENTS.md` y desde ahí `.agent-memory/STATE.md`, `TASKS.md` y
`MEMORY.md`. Esa carpeta es local y no se versiona.

## Estado

- [x] 6 ZIP (202401–202406) descargados y verificados con `unzip -tq`.
- [ ] Dataset sin procesar: se eliminaron el Parquet de enero y los CSV extraídos; el usuario generará el Parquet de los 6 meses.
- [x] Hito 1 cerrado el 2026-12-04 (entrega en Markdown; nombre, fecha y cifras corregidos).
