# RedOpt AI — Sprint 1

Sistema inicial para descargar, validar, transformar y visualizar el GTFS de Red Movilidad de Santiago.

## Resultado del Sprint 1

Al completar el pipeline tendrás:

- GTFS descargado y descomprimido.
- Informe automático de calidad de datos.
- Catálogo de recorridos y sentidos.
- Catálogo de destinos principales y variantes.
- Resumen operacional por recorrido.
- Dataset consolidado de paradas por viaje.
- Mapa HTML interactivo para cualquier recorrido seleccionado.

## 1. Requisitos

- Python 3.11 o 3.12.
- Git, recomendado.
- Al menos 2 GB libres.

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

## 6. Actualizar la fuente GTFS

La URL se configura en `.env`:

```text
DTPM_GTFS_URL=https://www.dtpm.cl/descargas/gtfs/GTFS_20260704.zip
```

Cuando DTPM publique una versión nueva, cambia esa URL y ejecuta:

```powershell
python run_pipeline.py --force-download
```

## 7. Resultados generados

```text
data/raw/gtfs/
data/processed/route_catalog.csv
data/processed/route_direction_destinations.csv
data/processed/trip_stop_sequence.parquet  # o .csv.gz como respaldo
data/processed/route_summary.csv
reports/data_quality_report.json
reports/maps/*.html
```

## 8. Criterios de éxito

- Cero errores críticos en la validación.
- Catálogo de recorridos generado.
- Recorridos listables desde la terminal.
- Al menos un mapa interactivo generado.
- Resultados reproducibles desde cero.

## 9. Próximo Sprint

Sprint 2 incorporará la matriz real de subidas por parada y estación de abril de 2026, homologación de paraderos y análisis de demanda en bloques de 30 minutos.
