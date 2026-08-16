# RedOpt AI — Sprint 3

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
- Homologación temporal de servicios técnicos a recorrido-sentido GTFS.
- KPIs de demanda por recorrido, sentido, paradero y media hora.
- Oferta programada histórica por recorrido, sentido y período operacional.
- KPIs auditables de abordajes por salida, plaza despachada y kilómetro.
- Diagnóstico y ranking de toda la red con estados y confianza de homologación.
- Pares origen–destino anonimizados a partir de bajadas estimadas.
- Perfiles de carga promedio por tramo y período operacional.

## 1. Requisitos

- Python 3.12 o superior.
- Git, recomendado.
- Al menos 5 GB libres para trabajar con la semana de Tabla de Etapas.

El código usa f-strings con saltos de línea (PEP 701), disponibles desde
Python 3.12. Versiones anteriores fallan al importar el paquete.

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
python -m pip install -e .[dev] --no-build-isolation
copy .env.example .env
```

Las dependencias se declaran en `pyproject.toml`, que es el único punto de
verdad: `dependencies` para la ejecución y el extra `dev` para pytest, ruff,
mypy y cobertura. La instalación registra el comando `redopt`, equivalente a
`python -m redopt.cli`:

```powershell
redopt project-status
```

Para reproducir localmente lo mismo que verifica la integración continua:

```powershell
python -m ruff check .
python -m mypy
python -m pytest --cov --cov-report=term-missing
```

Si PowerShell bloquea la activación:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.venv\Scripts\Activate.ps1
```

### 2.1. Guardar los datos pesados fuera de OneDrive

El código puede permanecer en OneDrive, pero se recomienda guardar `raw`,
`interim` y `processed` en un directorio local no sincronizado. La variable
`REDOPT_DATA_DIR` acepta rutas relativas, absolutas y variables de entorno.

Para migrar una instalación existente, primero simula e inventaría la copia:

```powershell
python -m redopt.cli migrate-data --destination "$env:LOCALAPPDATA\RedOptAI\data"
```

Si el origen, el número de archivos y el tamaño son correctos, copia hacia un
área temporal, calcula SHA-256 para cada archivo y promueve el destino solo
después de verificarlo:

```powershell
python -m redopt.cli migrate-data --destination "$env:LOCALAPPDATA\RedOptAI\data" --apply
```

La migración excluye `raw/gtfs_extracted`, porque es una copia heredada del
feed canónico, y los directorios temporales `interim/pytest*`. No elimina el
origen. Activa el nuevo almacenamiento únicamente después de una segunda
verificación completa:

```powershell
python -m redopt.cli activate-data-storage --destination "$env:LOCALAPPDATA\RedOptAI\data"
```

Abre una terminal nueva y comprueba la configuración:

```powershell
python -m redopt.cli project-status
```

El manifiesto `.redopt-storage-manifest.json` conserva rutas relativas,
tamaños y huellas SHA-256. La copia original puede retirarse solamente después
de ejecutar el pipeline y obtener `0 FAIL` con el nuevo almacenamiento.

## 3. Ejecutar el pipeline base GTFS

```powershell
python run_pipeline.py
```

Este comando procesa exclusivamente la base GTFS:

1. descarga el ZIP oficial o reutiliza la caché solo si coinciden URL y
   SHA-256;
2. extrae los archivos GTFS en un área temporal, rechazando rutas inseguras,
   enlaces, archivos cifrados, duplicados y tamaños anómalos;
3. valida estructura, columnas, claves y coordenadas;
4. construye tablas procesadas y calcula distancias usando `shapes.txt`;
5. identifica destinos principales y variantes por sentido;
6. genera el catálogo de servicios.

La nueva versión solo promueve un feed cuando contiene los cinco archivos
mínimos (`feed_info.txt`, `routes.txt`, `trips.txt`, `stops.txt` y
`stop_times.txt`). Registra URL, SHA-256, tamaño y fecha de descarga tanto en
`data/raw/gtfs_download_metadata.txt` como dentro de `data/raw/gtfs/`. Si la
descarga, la extracción o la instalación fallan, conserva el ZIP y el GTFS
canónico anteriores.

La demanda, la Tabla de Etapas, la oferta operacional y los KPIs se procesan
con los comandos especializados descritos más adelante. Usa `project-status`
para comprobar el estado integral sin reprocesar las fuentes pesadas.

### 3.1. Sincronizar el GTFS histórico de abril de 2026

`run_pipeline.py` conserva el GTFS vigente para mapas y consultas actuales.
Los análisis históricos no deben reutilizarlo si su fecha está fuera de la
vigencia declarada en `feed_info.txt`.

El snapshot oficial que cubre el 13 de abril está registrado en
`config/gtfs_snapshots.csv`. Descárgalo, verifica su SHA-256, valida el GTFS y
construye sus tablas derivadas aisladas con:

```powershell
python -m redopt.cli sync-gtfs-snapshot
```

Luego comprueba qué feed se selecciona para la fecha analítica:

```powershell
python -m redopt.cli gtfs-snapshots --reference-date 2026-04-13
```

El resultado esperado es `V161.20260314`, con vigencia desde `2026-03-21` y
brecha temporal de `0 días`. El GTFS se guarda en
`data/raw/gtfs_history/2026-03-21/` y sus tablas analíticas en
`data/processed/gtfs_snapshots/2026-03-21/`; no se sobrescriben las tablas del
feed vigente.

Los comandos `build-service-crosswalk`, `process-operational-supply`,
`build-network-kpis`, `route-load-profile`, `audit-route-variants` y
`audit-variant-evidence` seleccionan automáticamente esas tablas mediante
`--reference-date`.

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

Sin `--direction`, el mapa incluye todos los sentidos disponibles. Cada uno se
diferencia por color y estilo: el sentido 0 usa una línea azul continua y el
sentido 1 una línea naranja segmentada. El trazado incorpora un doble contorno
para mantenerse visible sobre las calles y flechas que muestran el avance.

Con sentido específico:

```powershell
python -m redopt.cli map-route --route 210 --direction 0
```

Para reproducir la red vigente en una fecha histórica:

```powershell
python -m redopt.cli map-route --route B03 --direction 0 --reference-date 2026-04-13
```

Con sentido y destino específicos:

```powershell
python -m redopt.cli map-route --route L1 --direction 1 --destination "San Pablo"
```

Consulta primero los destinos exactos con `route-destinations`. Cuando se
especifica un destino, el nombre del HTML también lo identifica.

El panel del mapa muestra el inicio, el término, el destino, la cantidad de
paradas y la participación del patrón representado. Los marcadores `I` y `T`
identifican inicio y término. Si el patrón es circular, el panel cambia a
`Inicio de referencia` y `Cierre del circuito`, informa la separación del
cierre y usa los marcadores `I` y `C`. Las capas permiten ocultar sentidos o
paradas y el control de pantalla completa facilita la inspección.

El patrón mostrado es el más frecuente dentro de cada sentido, no simplemente
el viaje más largo. Esto evita presentar como recorrido principal una variante
excepcional.

El mapa se guarda en `reports/maps/`. Para abrir, por ejemplo, el mapa completo
del 506:

```powershell
Start-Process ".\reports\maps\route_506_all_directions.html"
```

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
python -m redopt.cli download-stages --date 2026-04-11 --date 2026-04-12 --date 2026-04-13 --date 2026-04-14 --date 2026-04-15 --date 2026-04-16 --date 2026-04-17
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

Para construir pares origen–destino anonimizados desde los mismos archivos:

```powershell
python -m redopt.cli process-stage-od
```

Este segundo proceso conserva sólo BUS/ZP con bajada completa, subida y bajada
en el mismo servicio técnico y tiempo de viaje no negativo. Agrega los viajes
por fecha, servicio, origen, destino y media hora antes de persistirlos; no lee
ni guarda identificadores de tarjeta, viaje o etapa. El reporte separa la
cobertura con bajada completa de la cobertura estrictamente utilizable.

## 10. Comparar las dos fuentes de demanda

```powershell
python -m redopt.cli compare-stage-demand --day-type LABORAL --period 2026-04 --tolerance-pct 5
```

El control homologa `BUS` y `ZP` como bus, y `TREN` y `METROTREN` como tren.
Compara el promedio de los días descargados con la matriz promedio del mismo
tipo de día. Una diferencia bajo la tolerancia se informa como `OK`; no se
espera igualdad exacta entre un día particular y un promedio.

## 11. Homologar servicios técnicos con recorridos comerciales

Descarga el Consolidado oficial de Parámetros de Operación:

```powershell
python -m redopt.cli download-operations
```

Construye la homologación con una fecha comprendida en la semana analizada:

```powershell
python -m redopt.cli build-service-crosswalk --reference-date 2026-04-13 --period 2026-04
```

El comando selecciona automáticamente el snapshot histórico que cubre la
fecha, interpreta el servicio y sentido técnicos, y los cruza con el código de
usuario del Programa de Operación y el catálogo GTFS. Las coincidencias usan
claves oficiales exactas y dejan como excepciones los códigos ambiguos o no
documentados.

## 12. Consultar demanda por recorrido y sentido

```powershell
python -m redopt.cli route-demand --route B03 --day-type LABORAL --top 5
```

Para consultar un solo sentido:

```powershell
python -m redopt.cli route-demand --route 506 --direction 0 --day-type LABORAL --top 10
```

La salida entrega destino, subidas diarias promedio, media hora punta y los
paraderos con mayor demanda. Los promedios se calculan sobre las fechas
disponibles del tipo de día seleccionado.

## 13. Procesar oferta y cruzarla con demanda

Normaliza frecuencia, capacidad, salidas y distancia del snapshot operacional
vigente para la fecha analizada:

```powershell
python -m redopt.cli process-operational-supply --reference-date 2026-04-13
```

El comando valida claves, valores no negativos y la identidad:

```text
salidas programadas = frecuencia por hora × duración del período
```

Luego consulta los KPIs conjuntos para un recorrido:

```powershell
python -m redopt.cli route-supply-demand --route B03 --day-type LABORAL --reference-date 2026-04-13
```

Para restringir la consulta a un sentido:

```powershell
python -m redopt.cli route-supply-demand --route B03 --direction 0 --day-type LABORAL --reference-date 2026-04-13
```

La salida entrega abordajes diarios promedio, salidas, abordajes por salida,
plazas despachadas y abordajes por kilómetro-vehículo, tanto totales como por
período operacional. El índice abordajes/capacidad es una medida de intensidad
de uso de la oferta: **no es ocupación ni carga máxima**, porque una misma plaza
puede ser utilizada por varios pasajeros durante el recorrido. Para estimar
ocupación se requieren bajadas o perfiles de carga por tramo.

## 14. Construir y consultar el diagnóstico de toda la red

Genera la tabla recorrido–sentido–período para un tipo de día:

```powershell
python -m redopt.cli build-network-kpis --day-type LABORAL --period 2026-04 --reference-date 2026-04-13
```

La tabla incluye un IC95 t de Student para la media diaria de abordajes y lo
propaga al indicador de intensidad de capacidad. Las fechas sin demanda
asignada se incorporan como cero dentro de cada fila observada, evitando
subestimar la variabilidad por analizar sólo los días positivos. Con menos de
cinco fechas, el estado es `INSUFFICIENT_SERVICE_DAYS` y no se publica el
intervalo.

Estos intervalos cuantifican incertidumbre muestral, pero todavía no están
calibrados empíricamente fuera de muestra. `project-status` mantiene una
advertencia hasta comparar la cobertura nominal del 95 % contra varios
períodos futuros independientes. Por tanto, el límite superior o inferior no
autoriza por sí solo cambios operacionales.

Consulta los períodos con mayor intensidad de abordajes:

```powershell
python -m redopt.cli network-ranking --metric intensity --order high --top 20
```

Restringe el análisis a la punta mañana:

```powershell
python -m redopt.cli network-ranking --metric intensity --order high --operating-period PMA --min-boardings 100 --top 20
```

También puedes usar `boardings-per-departure`, `boardings-per-km` o
`boardings` como métrica, y `--order low` para revisar los menores valores.
Por defecto, el ranking incluye sólo filas cuya demanda fue homologada
directamente contra el snapshot de parámetros. Usa
`--minimum-mapping-confidence mixed` o `any` únicamente para análisis de
sensibilidad.

El dataset conserva cuatro estados de calidad:

- `COMPARABLE`: existen abordajes y salidas programadas.
- `DEMAND_WITHOUT_SCHEDULED_DEPARTURES`: requiere auditoría; no se interpreta
  automáticamente como falta de buses.
- `SUPPLY_WITHOUT_OBSERVED_BOARDINGS`: puede ser cero real o una brecha de
  asignación.
- `INACTIVE`: no hay oferta ni demanda en ese período.

El ranking es diagnóstico. Antes de recomendar cambios deben incorporarse
regularidad real, bajadas o carga por tramo, costos y restricciones
operacionales.

## 15. Construir un perfil de carga por tramo

Después de ejecutar `process-demand`, `process-stage-od`, la homologación de
servicios y el procesamiento de oferta, genera el perfil para un recorrido:

```powershell
python -m redopt.cli route-load-profile --route B03 --day-type LABORAL --period 2026-04 --reference-date 2026-04-13
```

Para restringirlo a un sentido:

```powershell
python -m redopt.cli route-load-profile --route 506 --direction 0 --day-type LABORAL --period 2026-04 --reference-date 2026-04-13
```

Para un recorrido confirmado como circular:

```powershell
python -m redopt.cli route-load-profile --route B03 --direction 0 --model circular --day-type LABORAL --period 2026-04 --reference-date 2026-04-13
```

`LINEAR` sigue siendo el modelo predeterminado. El modelo `CIRCULAR` debe
solicitarse explícitamente y sólo se ejecuta si `route_circularity.csv`
confirma el recorrido-sentido. Su salida usa el sufijo `_circular`, por lo que
no sobrescribe la línea base.

El cálculo homologa códigos internos de parada con códigos GTFS, selecciona la
secuencia de paradas que explica más flujo OD, reconstruye subidas, bajadas y
pasajeros simultáneos promedio por tramo, y los divide por las salidas y plazas
programadas del período. La métrica de carga es un promedio entre salidas:
**no representa el máximo observado de un bus individual**.

El perfil también reconstruye la carga de cada tramo para cada fecha y publica
un IC95 t de la media diaria. Las fechas sin flujo OD mapeado se incorporan
como cero. La interfaz muestra la carga media y su límite superior; este último
sirve para escenarios conservadores, pero todavía no está calibrado con
períodos futuros independientes.

Revisa siempre `sequence_coverage_pct`. Una cobertura inferior a 90 % deja el
resultado como diagnóstico exploratorio: suele señalar variantes, servicios
circulares o pares cuya bajada estimada no respeta el orden de una única
secuencia GTFS. El pipeline no fuerza esos pares a una ruta para evitar
inventar ocupación.

En un circuito, el orden modular permite que el destino aparezca antes que el
origen en el archivo GTFS. El perfil incorpora el tramo de cierre
última→primera, exige conservación de pasajeros en cada parada y verifica que
la cobertura no dependa del punto donde se corta la secuencia.

## 16. Actualizar la fuente GTFS

La URL se configura en `.env`:

```text
DTPM_GTFS_URL=https://www.dtpm.cl/descargas/gtfs/GTFS_20260704.zip
```

Cuando DTPM publique una versión nueva, cambia esa URL y ejecuta:

```powershell
python run_pipeline.py --force-download
```

El cambio de URL también invalida automáticamente la caché. La opción
`--force-download` es útil para volver a consultar exactamente la misma URL.
En ambos casos, el feed anterior permanece disponible hasta que el nuevo ZIP
supera las verificaciones y puede instalarse correctamente.

## 17. Resultados generados

```text
data/raw/gtfs/
data/processed/route_catalog.csv
data/processed/route_direction_destinations.csv
data/processed/trip_stop_sequence.parquet  # o .csv.gz como respaldo
data/processed/route_summary.csv
data/processed/route_circularity.csv
data/processed/demand_boardings_AAAA_MM.parquet
data/processed/stage_boardings_AAAA_MM.parquet
data/processed/stage_od_AAAA_MM.parquet
data/processed/stage_service_crosswalk_AAAA_MM_DD.parquet
data/processed/operational_supply_AAAA_MM_DD.parquet
data/processed/network_kpis_AAAA_MM_AAAA_MM_DD_tipo_dia.parquet
data/processed/network_exceptions_AAAA_MM_AAAA_MM_DD_tipo_dia.parquet
data/processed/network_exceptions_AAAA_MM_AAAA_MM_DD_tipo_dia.csv
data/processed/network_exception_cases_AAAA_MM_AAAA_MM_DD_tipo_dia.parquet
data/processed/network_exception_cases_AAAA_MM_AAAA_MM_DD_tipo_dia.csv
data/processed/route_variant_candidates_AAAA_MM_AAAA_MM_DD_tipo_dia.parquet
data/processed/route_variant_candidates_AAAA_MM_AAAA_MM_DD_tipo_dia.csv
data/processed/route_variant_evidence_AAAA_MM_AAAA_MM_DD_tipo_dia.parquet
data/processed/route_variant_evidence_AAAA_MM_AAAA_MM_DD_tipo_dia.csv
data/processed/variant_evidence_requests_AAAA_MM_AAAA_MM_DD_tipo_dia.parquet
data/processed/variant_evidence_requests_AAAA_MM_AAAA_MM_DD_tipo_dia.csv
data/processed/route_variant_override_proposals_AAAA_MM_AAAA_MM_DD_tipo_dia.parquet
data/processed/route_variant_override_proposals_AAAA_MM_AAAA_MM_DD_tipo_dia.csv
config/route_variant_decisions.csv
config/variant_evidence_sources.csv
data/processed/route_load_profile_AAAA_MM_recorrido_tipo_dia.parquet
data/processed/route_load_profile_AAAA_MM_recorrido_circular_tipo_dia.parquet
data/processed/circular_load_readiness_AAAA_MM_DD_tipo_dia.parquet
data/processed/circular_load_pilot_AAAA_MM_DD_tipo_dia.parquet
data/processed/capacity_scenarios_AAAA_MM_recorrido_sentido_modelo_tipo_dia.parquet
data/processed/capacity_feasibility_AAAA_MM_recorrido_sentido_modelo_tipo_dia_demanda_*.parquet
reports/data_quality_report.json
reports/demand_quality_report.json
reports/demand_summary_AAAA_MM_tipo_dia.json
reports/stage_download_manifest.json
reports/stage_quality_report_AAAA_MM.json
reports/stage_od_quality_AAAA_MM.json
reports/stage_demand_comparison_AAAA_MM_tipo_dia.json
reports/operations_download_manifest.json
reports/stage_service_crosswalk_AAAA_MM_DD.json
reports/route_demand_AAAA_MM_recorrido_tipo_dia.json
reports/operational_supply_AAAA_MM_DD.json
reports/route_supply_demand_AAAA_MM_recorrido_tipo_dia.json
reports/network_kpis_AAAA_MM_AAAA_MM_DD_tipo_dia.json
reports/network_exceptions_AAAA_MM_AAAA_MM_DD_tipo_dia.json
reports/network_exception_reviews_AAAA_MM_AAAA_MM_DD_tipo_dia.json
reports/route_variant_candidates_AAAA_MM_AAAA_MM_DD_tipo_dia.json
reports/route_variant_decisions_AAAA_MM_AAAA_MM_DD_tipo_dia.json
reports/route_variant_evidence_AAAA_MM_AAAA_MM_DD_tipo_dia.json
reports/variant_evidence_requests_AAAA_MM_AAAA_MM_DD_tipo_dia.json
reports/route_variant_override_proposals_AAAA_MM_AAAA_MM_DD_tipo_dia.json
reports/route_circularity_AAAA_MM_DD.json
reports/network_ranking_AAAA_MM_AAAA_MM_DD_tipo_dia_*.json
reports/route_load_profile_AAAA_MM_recorrido_tipo_dia.json
reports/route_load_profile_AAAA_MM_recorrido_circular_tipo_dia.json
reports/circular_load_readiness_AAAA_MM_DD_tipo_dia.csv
reports/circular_load_readiness_AAAA_MM_DD_tipo_dia.json
reports/circular_load_pilot_AAAA_MM_DD_tipo_dia.csv
reports/circular_load_pilot_AAAA_MM_DD_tipo_dia.json
reports/capacity_scenarios_AAAA_MM_recorrido_sentido_modelo_tipo_dia.csv
reports/capacity_scenarios_AAAA_MM_recorrido_sentido_modelo_tipo_dia.json
reports/capacity_feasibility_AAAA_MM_recorrido_sentido_modelo_tipo_dia_demanda_*.csv
reports/capacity_feasibility_AAAA_MM_recorrido_sentido_modelo_tipo_dia_demanda_*.json
reports/maps/*.html
```

## 18. Chequear el estado integral

Después de generar los artefactos, ejecuta:

```powershell
python -m redopt.cli project-status --period 2026-04 --reference-date 2026-04-13 --day-type LABORAL --profile-route 506
```

Para validar el perfil circular de B03:

```powershell
python -m redopt.cli project-status --period 2026-04 --reference-date 2026-04-13 --day-type LABORAL --profile-route B03 --profile-model CIRCULAR
```

Cuando el perfil se generó para un único sentido, indícalo explícitamente. Por
ejemplo, para C02 sentido 0:

```powershell
python -m redopt.cli project-status --period 2026-04 --reference-date 2026-04-13 --day-type LABORAL --profile-route C02 --profile-direction 0 --profile-model CIRCULAR
```

El comando no vuelve a leer los CSV de etapas. Comprueba archivos, reportes,
alineación temporal, privacidad, coberturas, balances, vigencia de
dependencias, perfil de carga y mapa. Los resultados posibles son:

- `PASS`: control aprobado.
- `WARN`: el proyecto es utilizable, pero existe una excepción que debe
  auditarse antes de tomar decisiones.
- `FAIL`: falta un artefacto o no se cumple un contrato crítico.

También guarda un reporte reproducible en:

```text
reports/project_status_AAAA_MM_AAAA_MM_DD_tipo_dia.json
```

## 19. Auditar excepciones de oferta y demanda

Después de construir los KPIs de red, clasifica y prioriza sus excepciones:

```powershell
python -m redopt.cli audit-network-exceptions --period 2026-04 --reference-date 2026-04-13 --day-type LABORAL --top 20
```

El comando distingue entre señales observables:

- demanda homologada a un sentido que no está en el GTFS de referencia;
- homologación de servicio que requiere revisión;
- demanda sin programación para todo el recorrido-sentido;
- desalineación de demanda y oferta en un período específico;
- oferta no respaldada por el GTFS de referencia;
- recorrido-sentido sin demanda homologada en todo el día;
- período con oferta, pero sin demanda observada.

Las prioridades `HIGH`, `MEDIUM` y `LOW` indican el orden recomendado de
auditoría según subidas promedio o salidas programadas. No representan por sí
solas déficit o exceso de buses.

Además de conservar las filas por período, el comando las consolida en casos
únicos por recorrido, sentido, tipo de excepción y causa. Para la corrida de
abril, las 438 filas se convierten en 246 casos:

- 21 casos `DATA_INTEGRATION_REVIEW`;
- 186 casos `TEMPORAL_ALIGNMENT_REVIEW`;
- 39 casos `DEMAND_COVERAGE_REVIEW`.

La prioridad de cada caso usa el impacto acumulado de todos sus períodos. Los
49 casos `HIGH` son los primeros que deben investigarse, pero mantienen
`operational_decision_ready=False` y `automatic_action_allowed=False`.

Los resultados se guardan en:

```text
data/processed/network_exceptions_AAAA_MM_AAAA_MM_DD_tipo_dia.parquet
data/processed/network_exceptions_AAAA_MM_AAAA_MM_DD_tipo_dia.csv
data/processed/network_exception_cases_AAAA_MM_AAAA_MM_DD_tipo_dia.parquet
data/processed/network_exception_cases_AAAA_MM_AAAA_MM_DD_tipo_dia.csv
reports/network_exceptions_AAAA_MM_AAAA_MM_DD_tipo_dia.json
```

Los CSV usan UTF-8 con BOM para facilitar su apertura en Excel. Abre la cola
consolidada con:

```powershell
Invoke-Item ".\data\processed\network_exception_cases_2026_04_2026_04_13_laboral.csv"
```

Después vuelve a ejecutar `project-status`; el control integral reconciliará
filas, casos, prioridades y bloqueos de seguridad con los KPIs originales.

### 19.1. Preparar la revisión humana de casos HIGH

Sin modificar la oferta ni las homologaciones, sincroniza los casos de
prioridad alta con un registro versionado:

```powershell
python -m redopt.cli prepare-exception-reviews --period 2026-04 --reference-date 2026-04-13 --day-type LABORAL
```

La cola se guarda en:

```text
config/network_exception_reviews.csv
reports/network_exception_reviews_AAAA_MM_AAAA_MM_DD_tipo_dia.json
```

Para la corrida de abril contiene 49 casos activos: 29 exclusivamente
nocturnos y 20 diurnos o mixtos. Cada fila incorpora responsable,
`required_evidence` y una ventana de servicio, sin reducir artificialmente su
prioridad original.

Estados permitidos:

- `PENDING`: investigación aún no iniciada.
- `NEEDS_EVIDENCE`: un revisor confirmó que falta un respaldo específico.
- `RESOLVED`: la causa fue corregida y documentada.
- `ACCEPTED_LIMITATION`: se documentó una limitación conocida de la fuente.
- `DISMISSED`: la evidencia demuestra que no corresponde tratarla como
  excepción.

Todo estado distinto de `PENDING` exige `reviewer`, `reviewed_at`,
`evidence_reference` y `rationale`. Un cierre también necesita un
`resolution_code`. Las columnas `operational_action_allowed` y
`automatic_action_allowed` deben permanecer en `False`: cerrar una brecha de
datos no autoriza por sí mismo cambios de flota, frecuencia u oferta.

Abre el registro con:

```powershell
Invoke-Item ".\config\network_exception_reviews.csv"
```

Si los datos fuente cambian, el comando conserva la revisión y marca
`case_evidence_changed=True`; esa fila debe revisarse nuevamente.

## 20. Auditar relaciones entre variantes

Después de auditar las excepciones, genera candidatos de relación entre
recorridos como `506e`, `506v`, `210e` y `210v`:

```powershell
python -m redopt.cli audit-route-variants --period 2026-04 --reference-date 2026-04-13 --day-type LABORAL --top 20
```

El score, entre 0 y 100, combina señales auditables:

- 45 puntos por contención ordenada de paradas;
- 10 por similitud Jaccard de paradas;
- 10 por destino coincidente;
- 5 por terminal compartido;
- 10 por familia de código operacional coincidente;
- 5 por unidad de negocio coincidente;
- 15 por períodos con excepciones complementarias.

Los niveles son `HIGH` desde 75 puntos, `MEDIUM` desde 55 y `LOW` bajo 55.
Un nivel alto sólo prioriza revisión humana: no fusiona recorridos ni
transfiere demanda. El reporte mantiene
`automatic_reassignment_allowed=false` como contrato de seguridad.

Los resultados se guardan en:

```text
data/processed/route_variant_candidates_AAAA_MM_AAAA_MM_DD_tipo_dia.parquet
data/processed/route_variant_candidates_AAAA_MM_AAAA_MM_DD_tipo_dia.csv
reports/route_variant_candidates_AAAA_MM_AAAA_MM_DD_tipo_dia.json
```

El CSV permite filtrar por `route_family`, `relation_level` y
`recommended_use`. Las filas `REVIEW_VARIANT_CROSSWALK` son las primeras que
deben validarse manualmente contra información operacional.

## 21. Preparar decisiones humanas de variantes

Sincroniza los candidatos que requieren revisión con el registro versionado:

```powershell
python -m redopt.cli prepare-variant-decisions --period 2026-04 --reference-date 2026-04-13 --day-type LABORAL
```

La primera ejecución crea:

```text
config/route_variant_decisions.csv
reports/route_variant_decisions_AAAA_MM_AAAA_MM_DD_tipo_dia.json
```

Abre el CSV con:

```powershell
Invoke-Item ".\config\route_variant_decisions.csv"
```

Estados permitidos:

- `PENDING`: todavía no existe una decisión.
- `APPROVED`: la relación fue confirmada con evidencia.
- `REJECTED`: se confirmó que no debe relacionarse.
- `NEEDS_EVIDENCE`: la evidencia actual no permite decidir.

Una fila `APPROVED` exige `reviewer`, `reviewed_at`, `valid_from`,
`evidence_reference`, `rationale` y uno de estos alcances:

- `RELATED_SERVICE_ONLY`: confirma relación, sin proponer remapeo.
- `CROSSWALK_OVERRIDE_CANDIDATE`: permite evaluar un override en una etapa
  posterior, pero todavía no lo aplica.

Los demás estados deben conservar `approved_scope=NONE`. La columna
`automatic_reassignment_allowed` debe permanecer siempre en `False`. Si cambia
el score, los destinos, el trazado o las excepciones después de una decisión,
el registro marca `candidate_evidence_changed=True` y obliga a revisar la
decisión nuevamente.

## 22. Auditar evidencia de las variantes

Construye un expediente separado sin modificar las decisiones:

```powershell
python -m redopt.cli audit-variant-evidence --period 2026-04 --reference-date 2026-04-13 --day-type LABORAL
```

El comando contrasta cada decisión con:

- códigos técnicos de la homologación de Etapas;
- códigos, unidades de negocio y vigencia del Programa de Operación;
- excepciones de oferta y demanda por período;
- vigencia declarada en `feed_info.txt`;
- fuentes oficiales registradas en
  `config/variant_evidence_sources.csv`.

Para abril de 2026 el resultado sigue siendo conservador, pero ya no por una
brecha GTFS:

- el snapshot operacional cubre el 13 de abril;
- el GTFS histórico `V161.20260314` comienza el 21 de marzo, cubre la fecha
  analizada y elimina la brecha temporal;
- `210e` y `210v` usan `1910e` y `1910v`, respectivamente;
- `506e` y `506v` usan `1506e` y `506v`, respectivamente;
- los códigos de demanda observados respaldan el servicio fuente, no el
  servicio destino.

Por lo anterior, las cuatro filas quedan recomendadas como
`NEEDS_EVIDENCE`. Esto no demuestra que el override sea falso; demuestra que
los datos actuales no autorizan aplicarlo. Se necesita una regla oficial
DTPM/AFC que vincule los códigos de Etapas con la variante destino en los
períodos cuestionados; el requisito de disponer de un GTFS temporalmente
alineado ya está resuelto.

Los resultados se guardan en:

```text
data/processed/route_variant_evidence_AAAA_MM_AAAA_MM_DD_tipo_dia.parquet
data/processed/route_variant_evidence_AAAA_MM_AAAA_MM_DD_tipo_dia.csv
reports/route_variant_evidence_AAAA_MM_AAAA_MM_DD_tipo_dia.json
```

`suggested_decision_status` es sólo una recomendación. El expediente conserva
`automatic_decision_allowed=False` y nunca edita
`config/route_variant_decisions.csv`.

## 23. Preparar solicitudes de evidencia

Convierte cada bloqueo del expediente en una solicitud concreta y priorizada:

```powershell
python -m redopt.cli prepare-evidence-requests --period 2026-04 --reference-date 2026-04-13 --day-type LABORAL --top 20
```

Los bloqueadores relacionados se agrupan para no duplicar gestiones. Por
ejemplo, `DISTINCT_OFFICIAL_TECHNICAL_SERVICES` y
`DEMAND_CODES_SUPPORT_SOURCE_NOT_TARGET` generan una sola solicitud
`TECHNICAL_SERVICE_ATTRIBUTION` por decisión. Cada solicitud contiene:

- identificador determinístico y decisión bloqueada;
- prioridad, responsable de la evidencia y artefacto requerido;
- pregunta exacta sobre recorrido, sentido, fecha y períodos;
- códigos bloqueadores que la originaron;
- abordajes y salidas involucrados, sin sumarlos repetidamente entre
  solicitudes;
- `human_review_required=True` y
  `automatic_decision_allowed=False`.

Para abril, las cuatro decisiones bloqueadas generan ocho solicitudes: cuatro
`HIGH` de atribución técnica DTPM/AFC y cuatro `MEDIUM` de validación de unidad
de negocio o destino. Los resultados se guardan en:

```text
data/processed/variant_evidence_requests_AAAA_MM_AAAA_MM_DD_tipo_dia.parquet
data/processed/variant_evidence_requests_AAAA_MM_AAAA_MM_DD_tipo_dia.csv
reports/variant_evidence_requests_AAAA_MM_AAAA_MM_DD_tipo_dia.json
```

La cola no se usa para registrar respuestas. Una fuente recibida debe
incorporarse al registro de fuentes, volver a auditarse y luego documentarse
en la decisión humana correspondiente.

## 24. Simular propuestas de override

Genera una propuesta separada y de sólo lectura:

```powershell
python -m redopt.cli propose-variant-overrides --period 2026-04 --reference-date 2026-04-13 --day-type LABORAL
```

El comando acepta exclusivamente decisiones activas y vigentes con:

```text
decision_status=APPROVED
approved_scope=CROSSWALK_OVERRIDE_CANDIDATE
candidate_evidence_changed=False
automatic_reassignment_allowed=False
```

La simulación opera por `recorrido + sentido + período`. Esto evita reemplazar
globalmente una variante que sí puede tener oferta válida en otros horarios.
Para cada propuesta calcula:

- recorrido fuente con demanda sin salidas;
- recorrido destino con salidas sin demanda observada;
- códigos técnicos actualmente homologados al recorrido fuente;
- abordajes promedio que se transferirían;
- abordajes por salida e intensidad de capacidad proyectados;
- revisor, evidencia, fundamento y vigencia de la decisión.

Los resultados se guardan en:

```text
data/processed/route_variant_override_proposals_AAAA_MM_AAAA_MM_DD_tipo_dia.parquet
data/processed/route_variant_override_proposals_AAAA_MM_AAAA_MM_DD_tipo_dia.csv
reports/route_variant_override_proposals_AAAA_MM_AAAA_MM_DD_tipo_dia.json
```

Estados del reporte:

- `BLOCKED_PENDING_GOVERNANCE`: hay decisiones pendientes y se genera una
  propuesta vacía.
- `NO_APPLICABLE_OVERRIDES`: no existen aprobaciones vigentes para evaluar.
- `READY_FOR_REVIEW`: existen filas simuladas que todavía requieren revisión.

Todas las filas mantienen `proposal_only=True` y
`automatic_application_allowed=False`. El comando no modifica
`stage_service_crosswalk`, los KPIs ni la demanda.

## 25. Auditar recorridos circulares

La clasificación se construye automáticamente junto con las tablas de red y
queda en `route_circularity.csv`. Para auditar el snapshot vigente al
13 de abril de 2026:

```powershell
python -m redopt.cli audit-circular-routes --reference-date 2026-04-13 --top 20
```

La regla conservadora exige una distancia de viaje de al menos `2 km` y,
además, que la primera y última parada coincidan o que estén separadas por no
más de `0,5 km` y representen como máximo `10 %` de la distancia total. Un
recorrido-sentido queda `CONFIRMED_CIRCULAR` cuando al menos `80 %` de sus
plantillas cumplen la regla. Los casos parciales quedan
`MIXED_PATTERN_REVIEW`.

En el snapshot `V161.20260314`, vigente para la fecha de análisis, se
clasificaron `734` recorrido-sentido: `102` circulares confirmados, cero
patrones mixtos y cero casos con geometría insuficiente. B03 sentido 0 tiene
`25/25` plantillas circulares y un cierre mediano de `0,0711 km`.

Esta etapa sólo diagnostica compatibilidad. Los circulares quedan con
`CIRCULAR_REVIEW_REQUIRED` y
`automatic_profile_model_change_allowed=False`; por seguridad no se fuerza un
perfil lineal ni se modifica demanda, oferta u homologaciones.

El modelo circular se activa en un comando separado y explícito. Para B03
sentido 0 elevó la cobertura de secuencia desde `75,6327 %` hasta `100 %`,
recuperó `1.229,9377` viajes OD diarios y obtuvo una ganancia de `24,3673`
puntos porcentuales, error de conservación `0` y sensibilidad al punto de
corte `0`.

## 26. Priorizar perfiles circulares

Antes de generar más perfiles uno por uno, audita toda la cartera circular:

```powershell
python -m redopt.cli audit-circular-load-readiness --day-type LABORAL --period 2026-04 --reference-date 2026-04-13 --top 20
```

El comando cruza circularidad, homologación de servicios, OD, homologación de
paradas, oferta y la secuencia del GTFS temporal. Para cada recorrido-sentido
calcula la cobertura lineal y circular, los viajes OD diarios recuperables, la
sensibilidad al punto de corte y una prioridad de implementación.

Un candidato queda `READY` cuando tiene:

- homologación operacional y demanda OD positiva;
- salidas programadas;
- al menos `98 %` de homologación de paradas;
- al menos `95 %` de cobertura de secuencia circular;
- sensibilidad al corte no mayor a `0,01` puntos porcentuales;
- una ganancia mínima de `5` puntos porcentuales frente al modelo lineal.

La prioridad `HIGH`, `MEDIUM` o `STANDARD` se asigna por los viajes OD
recuperables al día. En la corrida laboral del 13 de abril de 2026 se
clasificaron `88` candidatos `READY`: `16` de prioridad alta, `28` media y
`44` estándar. Los otros `14` casos quedaron explícitamente bloqueados o
en revisión.

Los archivos Parquet, CSV y JSON conservan el detalle y los umbrales. Todas
las filas mantienen `human_review_required=True` y
`automatic_profile_generation_allowed=False`: el ranking no crea perfiles,
no reemplaza la línea base y no modifica demanda, oferta u homologaciones.

## 27. Ejecutar el piloto circular

Para generar explícitamente los perfiles faltantes o desactualizados de los
cinco candidatos principales y evaluar el piloto:

```powershell
python -m redopt.cli circular-load-pilot --day-type LABORAL --period 2026-04 --reference-date 2026-04-13 --top 5 --generate
```

Sin `--generate`, el comando sólo evalúa los perfiles existentes. Usa
`--generate --force` únicamente cuando necesites regenerarlos aun si están
vigentes.

El piloto valida por separado:

- calidad del modelo: cobertura, ganancia circular, homologación, conservación,
  sensibilidad al corte, vigencia, cargas no negativas y tramo de cierre;
- revisión operacional: brechas de horario y carga estimada máxima por
  período.

La carga estimada se clasifica como monitoreo desde `85 %` y como revisión de
capacidad sobre `100 %`. No es una medición observada dentro de un bus, sino
una señal de planificación construida con OD promedio y oferta programada.

En el piloto laboral quedaron técnicamente aprobados los cinco perfiles:
C02, C03, C09, C13 y G24. C02 requiere revisión de capacidad por una carga
estimada de `100,60 %` en `PMA`; C13 queda en monitoreo con `88,13 %` en
`PTA1`; los otros tres permanecen bajo el umbral de monitoreo.

Los resultados mantienen `human_review_required=True` y
`automatic_network_rollout_allowed=False`. El piloto no modifica la oferta,
no reemplaza perfiles lineales y no extiende el modelo al resto de la red.

## 28. Simular escenarios de capacidad

Cuando el piloto detecte una carga sobre el umbral, simula demanda y salidas
sin modificar la oferta programada. Para C02 sentido 0:

```powershell
python -m redopt.cli simulate-route-capacity --route C02 --direction 0 --model circular --day-type LABORAL --period 2026-04 --target-load 85 --demand-changes=-10,0,10 --max-added-departures 12
```

El análisis selecciona el tramo con mayor límite superior IC95 de carga en
cada período y aplica:

```text
carga proyectada = demanda del tramo × factor de demanda
                    / ((salidas actuales + salidas agregadas)
                       × plazas promedio por salida)
```

La salida conserva dos requerimientos: `required_additional_departures` usa la
media y `uncertainty_adjusted_required_additional_departures` usa el límite
superior IC95. La factibilidad posterior utiliza el segundo. Si la grilla no
alcanza ese requerimiento, el comando informa `INSUFFICIENT_SCENARIO_RANGE` y
debe repetirse con un `--max-added-departures` mayor.

Estas cifras no constituyen un plan operacional aprobado: deben validarse
contra flota disponible, costos, tráfico, tiempos de ciclo y regularidad. Todas
las filas mantienen `proposal_only=True`,
`human_review_required=True` y
`automatic_supply_change_allowed=False`.

## 29. Evaluar la factibilidad operacional

Convierte las salidas recomendadas en frecuencia, intervalo, tiempo de ciclo,
flota incremental, horas-bus y vehículo-km. Para el escenario central de C02:

```powershell
python -m redopt.cli evaluate-capacity-feasibility --route C02 --direction 0 --model circular --day-type LABORAL --period 2026-04 --reference-date 2026-04-13 --demand-change 0 --recovery-minutes 10 --reserve-pct 15
```

La primera versión se limita deliberadamente a recorridos confirmados como
circulares. En ellos se aplica:

```text
tiempo de ciclo = tiempo de recorrido GTFS + recuperación
buses activos adicionales = salidas adicionales × tiempo de ciclo
                             / duración del período
buses con reserva = techo(buses activos × (1 + reserva porcentual))
```

La evaluación conserva el requerimiento calculado con la media, pero dimensiona
frecuencia, flota, horas-bus y vehículo-km mediante
`departure_requirement_basis=CI95_UPPER_BOUND`. De esta forma queda visible el
margen que proviene de variabilidad diaria y no se presenta como si fuera
demanda observada con certeza.

La evaluación queda en `REQUIRES_FLEET_AND_COST_INPUTS` mientras no se aporten
datos operacionales reales. `--available-spare-buses` debe provenir de la
asignación de flota. Los parámetros `--cost-per-bus-hour` y
`--cost-per-vehicle-km` deben informarse juntos y desde una fuente financiera
trazable; el sistema no inventa valores predeterminados. Aun con esos datos,
la factibilidad será condicional hasta construir y validar el horario.

## 30. Criterios de éxito

- Cero errores críticos en la validación.
- Catálogo de recorridos generado.
- Recorridos listables desde la terminal.
- Al menos un mapa interactivo generado.
- Tabla de Etapas agregada sin identificadores de tarjetas.
- Pares OD anonimizados con cobertura y exclusiones auditables.
- Comparación entre fuentes dentro de la tolerancia definida.
- Cobertura de demanda superior al 98 % en la homologación operacional.
- Demanda consultable por recorrido y sentido.
- Cero diferencias materiales entre frecuencia × duración y salidas oficiales.
- Oferta y demanda comparables por recorrido, sentido y período.
- Excepciones de oferta y demanda clasificadas y reconciliadas.
- Variantes puntuadas sin reasignación automática de demanda.
- Decisiones humanas versionadas, trazables y estructuralmente válidas.
- Evidencia temporal y técnica auditada sin decisión automática.
- Solicitudes de evidencia priorizadas y conciliadas con cada decisión
  bloqueada.
- Overrides simulados por período sin aplicación automática.
- Circularidad clasificada por recorrido-sentido sin cambiar perfiles
  automáticamente.
- Ranking de red reproducible con filtros de calidad y confianza.
- Perfil de carga con balance final cero y cobertura de secuencia explícita.
- Perfil circular con tramo de cierre, conservación por parada y sensibilidad
  nula al punto de corte.
- Cartera circular priorizada con reglas de calidad y aprobación humana.
- Piloto circular técnicamente validado y separado de la revisión de
  capacidad operacional.
- Escenarios de capacidad reproducibles sin modificar la oferta programada.
- Factibilidad operacional parametrizada con tiempo GTFS, frecuencia, flota,
  horas-bus y vehículo-km, sin aplicar cambios automáticos.
- Resultados reproducibles desde cero.

## 31. Siguiente etapa

Obtener para C02 la flota de reserva disponible y costos unitarios trazables.
Después se debe construir un horario tentativo para las tres salidas PMA,
comprobar solapamientos de buses, capacidad de terminal y sensibilidad a
tráfico. En paralelo, continúa pendiente la regla DTPM/AFC para atribuir los
códigos técnicos de `210v` y `506v`; esas decisiones deben permanecer como
`PENDING` o `NEEDS_EVIDENCE` hasta contar con respaldo verificable.
