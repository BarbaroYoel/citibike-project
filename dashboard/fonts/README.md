# Fuentes del dashboard

El dashboard es autocontenido y no hace peticiones de red. Estas tres fuentes
variables (subconjunto latino, WOFF2) se embeben en `dashboard/index.html` como
`data:` URI al generar el HTML:

| Familia | Archivo | Uso |
|---|---|---|
| Outfit | `outfit-latin-var.woff2` | Títulos y cifras destacadas |
| DM Sans | `dm-sans-latin-var.woff2` | Texto, tablas, controles y gráficos |
| JetBrains Mono | `jetbrains-mono-latin-var.woff2` | Etiquetas pequeñas en mayúsculas |

Las tres familias se distribuyen bajo la SIL Open Font License 1.1. Los textos
de licencia están en `OFL-Outfit.txt`, `OFL-DM-Sans.txt` y
`OFL-JetBrains-Mono.txt`.

Los archivos se descargaron de Google Fonts el 2026-12-06. No se cargan desde
Google en tiempo de ejecución.
