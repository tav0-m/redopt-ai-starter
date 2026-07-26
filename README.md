# RedOpt AI — Sprint 2

Pipeline reproducible para integrar oferta GTFS y demanda observada de Red
Movilidad de Santiago.

## Estado del proyecto

Al completar el pipeline tendrás:

- GTFS descargado y descomprimido.
- Informe automático de calidad de datos.
- Catálogo de recorridos y sentidos.
- Catálogo de destinos principales y variantes.
- Resumen operacional por recorrido.
- Dataset consolidado de paradas por viaje.
- Mapa HTML interactivo para cualquier recorrido seleccionado.
- Demanda promedio por parada y media hora.
- Etapas diarias agregadas por servicio técnico, parada y media hora.
- Control cruzado entre dos fuentes oficiales de demanda.

## 1. Requisitos

- Python 3.11 o 3.12.
- Git, recomendado.
- Al menos 5 GB libres para trabajar con la semana de Tabla de Etapas.

## 2. Instalación rápida en Windows

Descomprime el proyecto y ejecuta:

```powershell
setup_windows.bat
```

O instala manualmente desde PowerShell:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
python -m pip install -e . --no-build-isolation
copy .env.example .env
```

Si PowerShell bloquea la activación:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.venv\Scripts\Activate.ps1
```

## 3. Ejecutar el pipeline completo

```powershell
python run_pipeline.py
```

El pipeline:

1. descarga el ZIP oficial;
2. extrae los archivos GTFS;
3. valida estructura, columnas, claves y coordenadas;
4. construye tablas procesadas y calcula distancias usando `shapes.txt`;
5. identifica destinos principales y variantes por sentido;
6. genera el catálogo de servicios.

## 4. Ver recorridos disponibles

```powershell
python -m redopt.cli list-routes
```

Buscar recorridos que contengan `210`:

```powershell
python -m redopt.cli list-routes --search 210
```

## 5. Consultar destinos por recorrido y sentido

```powershell
python -m redopt.cli route-destinations --route L1
```

Filtrar un sentido específico:

```powershell
python -m redopt.cli route-destinations --route L1 --direction 1
```

La tabla identifica el destino principal, las variantes, el número de viajes
y su participación porcentual dentro de cada sentido.

## 6. Crear un mapa interactivo

```powershell
python -m redopt.cli map-route --route 210
```

Con sentido específico:

```powershell
python -m redopt.cli map-route --route 210 --direction 0
```

Con sentido y destino específicos:

```powershell
python -m redopt.cli map-route --route L1 --direction 1 --destination "San Pablo"
```

Consulta primero los destinos exactos con `route-destinations`. Cuando se
especifica un destino, el nombre del HTML también lo identifica.

El mapa se guarda en `reports/maps/`.

## 7. Procesar demanda por parada y media hora

Descarga la matriz oficial de `Subidas por Paradero y Estación` en
`data/raw/demand/` y ejecuta:

```powershell
python -m redopt.cli process-demand
```

Si existe más de un libro de demanda, indica la ruta:

```powershell
python -m redopt.cli process-demand --input "data/raw/demand/archivo.xlsx"
```

El comando valida el contrato de columnas, categorías, bloques de 30 minutos,
valores no negativos y claves duplicadas. Además, homologa los códigos de
paraderos de buses con `stops.txt`, incorpora automáticamente las referencias
en `data/raw/gtfs_history/*/stops.txt` y convierte el resultado a Parquet.

## 8. Consultar KPIs de demanda

El resumen usa `LABORAL` por defecto:

```powershell
python -m redopt.cli demand-summary
```

Seleccionar otro tipo de día y limitar rankings:

```powershell
python -m redopt.cli demand-summary --day-type SABADO --top 5
```

Cuando existan varios períodos:

```powershell
python -m redopt.cli demand-summary --period 2026-04
```

La salida incluye demanda por modo, media hora punta, comunas, paraderos BUS y
cobertura tanto del GTFS vigente como de las referencias históricas. La
homologación clasifica cada fila BUS como `CURRENT`, `HISTORICAL`,
`UNASSIGNED` o `UNMATCHED`; Metro y Tren usan `NOT_APPLICABLE`. Cada tipo de
día se analiza por separado porque representa un día promedio diferente.

## 9. Descargar y procesar Tabla de Etapas

La fuente mensual completa pesa cerca de 1,87 GiB. El comando descarga
directamente sólo el día solicitado desde el ZIP oficial, sin extraer los
aproximadamente 7,95 GiB de CSV en disco.

Empieza con un día laboral piloto:

```powershell
python -m redopt.cli download-stages --date 2026-04-13
python -m redopt.cli process-stages
```

Para descargar varios días, repite `--date` en una sola línea:

```powershell
python -m redopt.cli download-stages --date 2026-04-13 --date 2026-04-14 --date 2026-04-15 --date 2026-04-16 --date 2026-04-17
```

Después, vuelve a ejecutar `process-stages`. El procesamiento:

1. lee los CSV.GZ por bloques;
2. valida fechas, modos, medias horas y factores de expansión;
3. agrega por fecha, servicio técnico, parada y media hora;
4. no lee ni persiste `id_etapa` ni correlativos de viajes;
5. genera un Parquet compacto y un reporte de calidad.

`technical_service_code` contiene códigos operacionales como `T576 00R`.
Todavía no debe interpretarse como el código comercial GTFS sin una tabla de
homologación explícita.

## 10. Comparar las dos fuentes de demanda

```powershell
python -m redopt.cli compare-stage-demand --day-type LABORAL --period 2026-04 --tolerance-pct 5
```

El control homologa `BUS` y `ZP` como bus, y `TREN` y `METROTREN` como tren.
Compara el promedio de los días descargados con la matriz promedio del mismo
tipo de día. Una diferencia bajo la tolerancia se informa como `OK`; no se
espera igualdad exacta entre un día particular y un promedio.

## 11. Actualizar la fuente GTFS

La URL se configura en `.env`:

```text
DTPM_GTFS_URL=https://www.dtpm.cl/descargas/gtfs/GTFS_20260704.zip
```

Cuando DTPM publique una versión nueva, cambia esa URL y ejecuta:

```powershell
python run_pipeline.py --force-download
```

## 12. Resultados generados

```text
data/raw/gtfs/
data/processed/route_catalog.csv
data/processed/route_direction_destinations.csv
data/processed/trip_stop_sequence.parquet  # o .csv.gz como respaldo
data/processed/route_summary.csv
data/processed/demand_boardings_AAAA_MM.parquet
data/processed/stage_boardings_AAAA_MM.parquet
reports/data_quality_report.json
reports/demand_quality_report.json
reports/demand_summary_AAAA_MM_tipo_dia.json
reports/stage_download_manifest.json
reports/stage_quality_report_AAAA_MM.json
reports/stage_demand_comparison_AAAA_MM_tipo_dia.json
reports/maps/*.html
```

## 13. Criterios de éxito

- Cero errores críticos en la validación.
- Catálogo de recorridos generado.
- Recorridos listables desde la terminal.
- Al menos un mapa interactivo generado.
- Tabla de Etapas agregada sin identificadores de tarjetas.
- Comparación entre fuentes dentro de la tolerancia definida.
- Resultados reproducibles desde cero.

## 14. Siguiente etapa

Construir y validar la homologación entre `technical_service_code` y el
recorrido-sentido comercial del GTFS. Sólo después se calcularán KPIs y
modelos de demanda por recorrido, evitando uniones heurísticas que puedan
asignar pasajeros al servicio equivocado.
