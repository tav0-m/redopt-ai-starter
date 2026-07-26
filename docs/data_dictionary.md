# Diccionario inicial de datos

## routes.txt

| Campo | Uso |
|---|---|
| route_id | Clave del recorrido |
| route_short_name | Nombre público |
| route_long_name | Descripción |

## trips.txt

| Campo | Uso |
|---|---|
| trip_id | Viaje programado |
| route_id | Recorrido |
| service_id | Calendario |
| direction_id | Sentido |
| trip_headsign | Destino o leyenda pública del viaje |
| shape_id | Geometría, cuando existe |

## stops.txt

| Campo | Uso |
|---|---|
| stop_id | Código de parada |
| stop_name | Nombre |
| stop_lat | Latitud |
| stop_lon | Longitud |

## stop_times.txt

| Campo | Uso |
|---|---|
| trip_id | Viaje |
| arrival_time | Llegada programada |
| departure_time | Salida programada |
| stop_id | Parada |
| stop_sequence | Orden |

Las horas GTFS pueden superar 23:59:59 para servicios posteriores a medianoche.

## route_summary.csv

| Campo | Uso |
|---|---|
| scheduled_trips | Viajes programados presentes en el feed |
| median_stops | Mediana de paradas por viaje |
| median_duration_min | Duración programada mediana |
| first_departure_seconds | Primera salida expresada en segundos GTFS |
| last_arrival_seconds | Última llegada expresada en segundos GTFS |
| distance_km | Distancia mediana por recorrido y sentido |
| distance_coverage_pct | Porcentaje de viajes con distancia calculable |
| distance_source | `shape`, `stop_sequence`, `mixed` o `unavailable` |

La distancia usa primero la geometría de `shapes.txt`. Si una geometría no está
disponible, se aproxima mediante la secuencia de coordenadas de las paradas.

## route_direction_destinations.csv

| Campo | Uso |
|---|---|
| destination_raw | Texto original de `trip_headsign` |
| destination_clean | Destino normalizado para presentación y análisis |
| number_of_trips | Viajes programados hacia el destino |
| trip_share_pct | Participación del destino dentro del recorrido-sentido |
| destination_rank | Orden por cantidad de viajes |
| is_primary_destination | Identifica el destino con mayor oferta |
| destination_count | Número de destinos del recorrido-sentido |
| has_destination_variants | Indica si existen terminales o patrones alternativos |
| raw_destination_count | Variantes textuales agrupadas por la normalización |

La normalización conserva los acentos y elimina prefijos espurios como `©`.
El valor original se mantiene para trazabilidad.

## demand_boardings_AAAA_MM.parquet

| Campo | Uso |
|---|---|
| period | Período de referencia en formato `AAAA-MM` |
| day_type | `LABORAL`, `SABADO`, `DOMINGO` o `FESTIVO` |
| mode | `BUS`, `METRO` o `TREN` |
| stop_internal_id | Código interno del paradero o estación en DTPM |
| stop_id | Código público del paradero o nombre/código de estación |
| commune | Comuna asignada por la fuente |
| time_slot | Inicio del bloque de 30 minutos |
| half_hour_index | Índice entero entre 0 y 47 |
| average_boardings | Promedio de subidas del tipo de día |
| matched_to_gtfs | Para buses, indica coincidencia con alguna referencia GTFS oficial |
| matched_to_current_gtfs | Para buses, indica coincidencia específica con el GTFS vigente |
| gtfs_match_status | `CURRENT`, `HISTORICAL`, `UNASSIGNED`, `UNMATCHED` o `NOT_APPLICABLE` |
| gtfs_reference | `CURRENT` o identificador de la referencia histórica utilizada |

La fuente corresponde a transacciones registradas por medios de pago y no
incluye una estimación de evasión. Los días laborales se entregan como
promedio; sábado y domingo corresponden a sus días representativos.
`CURRENT` tiene prioridad sobre cualquier referencia histórica. `UNASSIGNED`
identifica códigos como `SIN_SIMIT`; `UNMATCHED` conserva códigos concretos
que no aparecen en ninguna referencia disponible. La ausencia en el feed
vigente puede reflejar cambios de red y no demuestra que el paradero sea
inválido.

## stage_boardings_AAAA_MM.parquet

| Campo | Uso |
|---|---|
| period | Período de referencia `AAAA-MM` |
| service_date | Fecha real de las etapas agregadas |
| day_type | `LABORAL`, `SABADO`, `DOMINGO` o `FESTIVO` |
| mode | `BUS`, `ZP`, `METRO`, `TREN` o `METROTREN` |
| operator_id | Identificador del operador en la fuente |
| contract_id | Contrato informado por la fuente |
| technical_service_code | Servicio y sentido operacional, sin homologar todavía a GTFS |
| stop_id | Parada o estación de subida informada |
| commune | Comuna de subida |
| time_slot | Inicio del bloque de 30 minutos |
| half_hour_index | Índice entero entre 0 y 47 |
| operating_period | Período operacional definido por DTPM |
| usable_for_route_assignment | Indica que servicio técnico y parada están presentes |
| observed_stage_records | Cantidad de registros de etapas agrupados |
| expanded_boardings | Suma de `fExpansionServicioPeriodoTS` |

La granularidad es fecha–modo–servicio técnico–parada–media hora. El pipeline
lee sólo las columnas necesarias y no persiste `id_etapa`,
`correlativo_viajes` ni `correlativo_etapas`. La Tabla de Etapas se deriva de
registros de pago y, al igual que la matriz agregada, no incorpora evasión.
