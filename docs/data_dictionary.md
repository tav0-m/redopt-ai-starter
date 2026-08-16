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

## gtfs_snapshot_inventory_AAAA_MM_DD.json

Inventario de feeds disponibles y selección temporal reproducible.

| Campo | Uso |
|---|---|
| reference_date | Fecha para la cual se necesita representar la red |
| snapshot_count | Cantidad de snapshots GTFS válidos encontrados |
| covering_snapshot_count | Snapshots cuya vigencia interna cubre la fecha |
| selected_snapshot | Feed con el inicio de vigencia más reciente que todavía cubre la fecha |
| feed_version | Versión declarada por el editor en `feed_info.txt` |
| feed_start_date / feed_end_date | Vigencia interna del feed |
| source_url / sha256 | URL oficial y huella del ZIP cuando están registradas |
| covers_reference_date | Indica cobertura temporal exacta |
| temporal_gap_days | Distancia a la vigencia; debe ser cero en el feed seleccionado |
| directory_date_matches_feed_start | Control de consistencia de la carpeta histórica |

Las tablas derivadas de un snapshot histórico se aíslan en
`data/processed/gtfs_snapshots/AAAA-MM-DD/`, donde la fecha corresponde a
`feed_start_date`.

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

## route_circularity.csv

Clasificación geométrica por `route_id + direction_id`. En snapshots
históricos se guarda dentro de
`data/processed/gtfs_snapshots/AAAA-MM-DD/`.

| Campo | Uso |
|---|---|
| scheduled_trip_templates | Plantillas programadas del recorrido-sentido |
| distinct_stop_patterns | Secuencias de parada diferentes |
| dominant_pattern_trip_templates / dominant_pattern_share_pct | Soporte del patrón representativo |
| median_trip_distance_km / distance_source | Distancia mediana y origen del cálculo |
| median_terminal_distance_km / p90_terminal_distance_km | Separación entre primera y última parada |
| median_closure_ratio_pct | Separación terminal / distancia del viaje × 100 |
| same_terminal_stop_trip_templates | Plantillas que repiten exactamente la parada inicial |
| circular_trip_templates / circular_trip_share_pct | Plantillas que cumplen la regla geométrica |
| reference_start_stop_* / reference_end_stop_* | Extremos del patrón dominante usados en el mapa |
| circularity_status | `CONFIRMED_CIRCULAR`, `MIXED_PATTERN_REVIEW`, `NON_CIRCULAR` o `INSUFFICIENT_GEOMETRY` |
| circularity_evidence | `HIGH`, `MEDIUM` o `LOW`, según soporte y consistencia |
| load_profile_model_status | Compatibilidad o revisión requerida antes de estimar carga |
| automatic_profile_model_change_allowed | Siempre `False`; impide alterar perfiles automáticamente |

La regla vigente requiere distancia mínima de `2 km`, separación terminal
máxima de `0,5 km`, razón de cierre máxima de `10 %` y al menos `80 %` de
plantillas circulares para confirmar el recorrido-sentido. La clasificación
es diagnóstica y no reasigna demanda ni cambia el modelo de carga.

## route_circularity_AAAA_MM_DD.json

Auditoría reproducible del snapshot seleccionado por fecha. Resume conteos por
estado, participación de plantillas circulares, umbrales empleados, versión y
vigencia del GTFS y una lista priorizada de circuitos. El campo
`automatic_profile_model_change_allowed` permanece en `False`.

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

## stage_od_AAAA_MM.parquet

| Campo | Uso |
|---|---|
| period / service_date / day_type | Período, fecha real y tipo de día |
| mode | `BUS` o `ZP` |
| technical_service_code | Servicio técnico común a subida y bajada |
| boarding_stop_id / alighting_stop_id | Códigos internos de origen y destino |
| boarding_time_slot / boarding_half_hour_index | Bloque de inicio del viaje |
| observed_stage_records | Cantidad de etapas anonimizadas agregadas |
| expanded_passenger_trips | Suma del factor de expansión de esas etapas |

La granularidad es fecha–servicio técnico–origen–destino–media hora de subida.
Sólo se incluyen etapas con bajada completa, tiempos válidos, servicio de
subida igual al de bajada y origen distinto del destino. Las etapas con cambio
de servicio se excluyen porque no existe evidencia suficiente para asignar el
tramo intermedio. El procesador selecciona columnas por nombre y no lee ni
persiste identificadores de tarjeta, viaje o etapa.

## stage_service_crosswalk_AAAA_MM_DD.parquet

| Campo | Uso |
|---|---|
| reference_date | Fecha usada para seleccionar el snapshot operacional |
| snapshot_sheet | Hoja histórica de frecuencias seleccionada |
| snapshot_valid_from | Inicio de vigencia inferido |
| snapshot_valid_to | Fin de vigencia inferido por el siguiente snapshot |
| technical_service_code | Código completo observado en Tabla de Etapas |
| parsed_base_ts_code | Componente base del Código TS |
| parsed_extension_code | Extensión operacional, cuando existe |
| parsed_pattern_code | Patrón técnico dentro del servicio |
| direction_code | `I` para ida o `R` para retorno |
| matched_ts_code | Código TS oficial finalmente utilizado |
| route_id | Código de usuario y recorrido comercial |
| direction_id | Sentido GTFS: `0` para ida y `1` para retorno |
| business_unit | Unidad de negocio o servicio |
| mapping_method | Regla oficial exacta o fallback controlado utilizado |
| matched_to_operations | Coincidencia con Parámetros o diccionario operacional |
| matched_to_current_gtfs | Recorrido presente en el catálogo GTFS usado para procesar la fecha |
| direction_in_current_gtfs | Recorrido-sentido presente en ese catálogo GTFS |
| observed_stage_records | Etapas observadas asociadas al código |
| expanded_boardings | Subidas expandidas asociadas al código |

La jerarquía prioriza el snapshot histórico de Parámetros, luego la extensión
exacta del diccionario operacional y finalmente el Código TS base oficial.
Nunca se unen servicios por distancia textual.

## operational_supply_AAAA_MM_DD.parquet

| Campo | Uso |
|---|---|
| reference_date | Fecha usada para seleccionar la oferta histórica |
| snapshot_sheet | Hoja de frecuencia que identifica el snapshot |
| snapshot_valid_from / snapshot_valid_to | Vigencia temporal inferida |
| business_unit | Unidad de negocio oficial |
| ts_code | Código técnico del Programa de Operación |
| route_id | Código de usuario o recorrido comercial |
| direction_code / direction_id | Sentido oficial `I/R` y equivalente GTFS `0/1` |
| service_type | Variante operacional informada por la fuente |
| day_type | `LABORAL`, `SABADO` o `DOMINGO` |
| period_code / period_order | Código y orden del período operacional |
| start_time / end_time | Límites horarios inclusivos publicados |
| start_minute / end_minute_exclusive | Límites numéricos usados en los cruces |
| duration_hours | Duración exacta del período |
| scheduled_frequency_buses_per_hour | Frecuencia oficial en buses por hora |
| scheduled_capacity_places_per_hour | Capacidad oficial en plazas por hora |
| scheduled_departures | Salidas oficiales del período |
| average_distance_km | Distancia promedio oficial del servicio |
| capacity_places_per_period | Plazas/hora multiplicadas por la duración |
| estimated_bus_capacity_places | Cociente capacidad/hora sobre frecuencia/hora |
| scheduled_vehicle_km | Salidas multiplicadas por distancia promedio |
| departure_balance_error | Diferencia entre salidas y frecuencia × duración |
| active_service | Indica oferta positiva en el período |
| matched_to_current_gtfs | Recorrido presente en el catálogo GTFS usado para procesar la fecha |
| direction_in_current_gtfs | Recorrido-sentido presente en ese catálogo GTFS |

La granularidad es fecha de referencia–servicio técnico–sentido–tipo de
día–período operacional. Los campos derivados preservan las variables fuente,
por lo que cada cálculo puede reconstruirse y auditarse.

## route_supply_demand_AAAA_MM_recorrido_tipo_dia.json

El reporte cruza los abordajes expandidos promedio con la oferta programada del
mismo recorrido, sentido, tipo de día y período. Incluye:

| Indicador | Definición |
|---|---|
| average_boardings | Abordajes expandidos divididos por los días observados |
| boardings_per_departure | Abordajes promedio / salidas programadas |
| boarding_capacity_intensity_pct | Abordajes promedio / plazas despachadas × 100 |
| boardings_per_vehicle_km | Abordajes promedio / kilómetros-vehículo programados |
| demand_without_scheduled_departures | Abordajes en períodos cuya oferta es cero |

`boarding_capacity_intensity_pct` no debe denominarse ocupación. Los abordajes
son transacciones acumuladas a lo largo del recorrido y no pasajeros
simultáneamente dentro del vehículo.

## network_kpis_AAAA_MM_AAAA_MM_DD_tipo_dia.parquet

La granularidad es recorrido–sentido–período operacional para un único tipo de
día y snapshot de oferta. Además de las métricas del cruce individual, incluye:

| Campo | Uso |
|---|---|
| service_days | Número de fechas usadas como denominador del promedio |
| destination | Destino principal del recorrido-sentido |
| technical_services | Cantidad de códigos TS cuya oferta se agregó |
| observed_service_days | Fechas con al menos un abordaje asignado a la fila |
| daily_boardings_std | Desviación estándar muestral de abordajes diarios, incluyendo ceros en fechas sin demanda asignada |
| average_boardings_standard_error | Error estándar de la media diaria |
| average_boardings_ci95_lower / average_boardings_ci95_upper | Intervalo t bilateral preliminar al 95 % para la media diaria |
| average_boardings_ci95_relative_width_pct | Ancho del IC95 relativo a la media; valores altos indican baja precisión |
| sampling_uncertainty_status | `ESTIMATED`, `ZERO_VARIANCE`, `INSUFFICIENT_SERVICE_DAYS` o `NO_OBSERVED_DEMAND` |
| high_confidence_average_boardings | Demanda vinculada por clave directa del snapshot |
| high_confidence_demand_share_pct | Participación de demanda con vínculo directo |
| mapping_confidence | `HIGH`, `MIXED`, `LOW` o `NO_OBSERVED_DEMAND` |
| diagnostic_status | Estado de comparabilidad entre demanda y oferta |
| boarding_capacity_intensity_ci95_lower_pct / boarding_capacity_intensity_ci95_upper_pct | Propagación del IC95 de demanda a la intensidad, manteniendo fija la oferta programada |

`HIGH` exige que toda la demanda de la fila provenga de
`PARAMETERS_EXACT` o `PARAMETERS_EXTENDED`. `MIXED` combina esos métodos con
diccionario o fallback. `LOW` contiene sólo reglas secundarias.

Estados de diagnóstico:

| Estado | Interpretación |
|---|---|
| COMPARABLE | Abordajes y salidas programadas mayores que cero |
| DEMAND_WITHOUT_SCHEDULED_DEPARTURES | Abordajes asignados a un período sin salidas |
| SUPPLY_WITHOUT_OBSERVED_BOARDINGS | Salidas programadas sin abordajes observados |
| INACTIVE | Oferta y demanda iguales a cero |

Las excepciones se conservan en el Parquet y se resumen en el reporte JSON.
No deben imputarse como sobreoferta o suboferta sin una auditoría adicional.

El IC95 usa la distribución diaria dentro del período y una t de Student. Se
publica desde cinco fechas de servicio. Es un intervalo de la **media de
abordajes**, no un intervalo predictivo de un bus ni una garantía de cobertura.
El reporte declara `empirical_calibration_available=false` hasta que existan
varios períodos futuros independientes para medir cobertura fuera de muestra.

## route_load_profile_AAAA_MM_recorrido_tipo_dia.parquet

La granularidad es recorrido–sentido–período operacional–tramo consecutivo de
una secuencia GTFS representativa.

| Campo | Uso |
|---|---|
| service_days | Fechas de demanda usadas en el promedio |
| gtfs_reference / pattern_id | Fuente y huella de la secuencia seleccionada |
| pattern_trip_templates / sequence_stops | Soporte programado y largo del patrón |
| profile_model | `LINEAR` o `CIRCULAR` |
| model_selection_method | `DEFAULT_SAFE_LINEAR` o `EXPLICIT_CIRCULAR` |
| circularity_status | Estado geométrico que habilita o bloquea el modelo circular |
| closing_segment_included | Indica si existe el arco última→primera |
| cut_stop_id | Primera parada usada sólo como referencia de presentación |
| sequence_coverage_pct | Demanda OD representable por el orden del modelo seleccionado |
| linear_baseline_sequence_coverage_pct | Cobertura del algoritmo lineal comparable |
| coverage_gain_pct_points | Ganancia frente a la línea base lineal |
| cut_sensitivity_max_coverage_delta_pct | Variación máxima al rotar el corte del circuito |
| from_stop_id / to_stop_id | Extremos públicos del tramo GTFS |
| average_boardings_at_from_stop | Subidas promedio asignadas al inicio del tramo |
| average_alightings_at_from_stop | Bajadas promedio asignadas a esa parada |
| average_passenger_crossings_per_day | Pasajeros simultáneos promedio que cruzan el tramo |
| daily_passenger_crossings_std | Desviación estándar de la carga diaria reconstruida |
| average_passenger_crossings_ci95_lower / average_passenger_crossings_ci95_upper | IC95 t preliminar de la carga media del tramo |
| sampling_uncertainty_status | `ESTIMATED`, `ZERO_VARIANCE`, `INSUFFICIENT_SERVICE_DAYS` o `NO_MAPPED_PASSENGERS` |
| empirical_calibration_available / calibration_status | Distingue intervalo calculado de cobertura validada fuera de muestra |
| scheduled_departures | Salidas programadas del período |
| average_places_per_departure | Plazas programadas / salidas |
| estimated_passengers_per_departure | Pasajeros del tramo / salidas |
| estimated_passengers_per_departure_ci95_lower / estimated_passengers_per_departure_ci95_upper | Propagación del IC95 por salida programada |
| estimated_load_factor_pct | Pasajeros del tramo / plazas programadas × 100 |
| estimated_load_factor_ci95_lower_pct / estimated_load_factor_ci95_upper_pct | Propagación del IC95 a la carga estimada |
| diagnostic_status | Comparabilidad de demanda mapeada y oferta |

El reporte JSON añade cobertura de homologación de paradas, cobertura
extremo a extremo, fechas usadas, máximo error de balance y el tramo de mayor
carga por período. `estimated_load_factor_pct` es un promedio sobre salidas
programadas, no el máximo observado de un vehículo. Si
`sequence_coverage_pct` es menor que 90 %, el perfil debe tratarse como
exploratorio hasta revisar variantes, circularidad o bajadas estimadas.

El perfil se reconstruye por separado para cada fecha de servicio, incluyendo
ceros cuando el recorrido-tramo no tiene flujo OD mapeado en una fecha del
corte. El IC95 se publica desde cinco fechas. Sigue siendo un intervalo de la
**media diaria reconstruida**, no una medición del máximo de un bus ni una
garantía operacional.

El modelo `CIRCULAR` usa distancia modular entre origen y destino, incorpora
un segmento adicional entre la última y la primera parada y comprueba
conservación local:

`carga_salida = carga_entrada + subidas - bajadas`.

Sólo puede ejecutarse para un recorrido-sentido `CONFIRMED_CIRCULAR` y nunca
reemplaza automáticamente el archivo lineal.

## capacity_scenarios_AAAA_MM_recorrido_sentido_modelo_tipo_dia.parquet

Simula cambios de demanda y salidas adicionales sobre el tramo cuyo límite
superior de carga IC95 es mayor en cada período.

| Campo | Uso |
|---|---|
| peak_selection_method | `MAX_CI95_UPPER_LOAD_FACTOR` |
| required_additional_departures | Salidas requeridas usando la carga media |
| uncertainty_adjusted_required_additional_departures | Salidas requeridas usando el límite superior IC95 |
| projected_peak_load_factor_ci95_upper_pct | Límite superior proyectado después de agregar salidas |
| uncertainty_target_met | El límite superior queda bajo el objetivo |
| scenario_grid_covers_uncertainty_requirements | El rango simulado incluye todos los requerimientos IC95 |

La factibilidad operacional usa `CI95_UPPER_BOUND` como base de
dimensionamiento, pero conserva el requerimiento por media para explicar el
margen incorporado. Como los intervalos todavía no están calibrados fuera de
muestra, todas las filas siguen siendo propuestas con revisión humana y sin
cambios automáticos de oferta.

Cuando una parada aparece varias veces, se selecciona el arco dirigido
positivo más corto. Un par con origen y destino idénticos y sin otra aparición
distinguible permanece excluido porque el GTFS no permite inferir si representa
un viaje completo alrededor del circuito.

## network_ranking_AAAA_MM_AAAA_MM_DD_tipo_dia_*.json

Ordena exclusivamente filas `COMPARABLE` que satisfacen el volumen mínimo y
el nivel de confianza solicitado. El ranking puede usar intensidad
abordajes/capacidad, abordajes por salida, abordajes por kilómetro-vehículo o
volumen promedio. Su posición es descriptiva y no constituye una decisión de
optimización.

## network_exceptions_AAAA_MM_AAAA_MM_DD_tipo_dia.parquet

Contiene únicamente filas `DEMAND_WITHOUT_SCHEDULED_DEPARTURES` y
`SUPPLY_WITHOUT_OBSERVED_BOARDINGS`, enriquecidas con causa probable,
evidencia, prioridad y acción sugerida. Las causas son señales diagnósticas;
no prueban déficit ni exceso de oferta.

Los campos `matched_to_reference_gtfs` y `direction_in_reference_gtfs`
describen el catálogo temporal seleccionado mediante `reference_date`.

## network_exception_cases_AAAA_MM_AAAA_MM_DD_tipo_dia.parquet

Consolida las excepciones por recorrido, sentido, tipo y causa para crear una
unidad de auditoría estable.

| Campo | Uso |
|---|---|
| case_id | Identificador determinístico del caso |
| review_workstream | `DATA_INTEGRATION_REVIEW`, `TEMPORAL_ALIGNMENT_REVIEW` o `DEMAND_COVERAGE_REVIEW` |
| exception_period_count / exception_periods | Cantidad y lista ordenada de períodos afectados |
| average_boardings | Suma de abordajes promedio de los períodos del caso |
| scheduled_departures | Suma de salidas programadas de los períodos del caso |
| audit_priority | Prioridad calculada sobre el impacto acumulado del caso |
| priority_threshold_multiple | Impacto dividido por el umbral `HIGH` de su unidad; permite ordenar subidas y salidas sin mezclarlas directamente |
| impact_share_of_route_direction_pct | Participación del impacto dentro del recorrido-sentido |
| operational_decision_ready | Siempre `False` hasta completar revisión humana |
| automatic_action_allowed | Contrato de seguridad; siempre `False` |

El archivo sirve como cola de trabajo y no como recomendación automática de
modificar frecuencias.

## route_variant_candidates_AAAA_MM_AAAA_MM_DD_tipo_dia.parquet

Cada fila compara dos recorridos de la misma familia y sentido. Incluye
contención ordenada y Jaccard de paradas, coincidencia de destinos, terminales,
códigos operacionales, unidad de negocio y excepciones complementarias.
`relation_score` prioriza revisión; `recommended_use` no modifica datos.

## config/route_variant_decisions.csv

Registro humano versionado de candidatos `REVIEW_VARIANT_CROSSWALK`.

| Campo | Uso |
|---|---|
| decision_id | Identificador determinístico del período, familia, par y sentido |
| decision_status | `PENDING`, `APPROVED`, `REJECTED` o `NEEDS_EVIDENCE` |
| approved_scope | `NONE`, `RELATED_SERVICE_ONLY` o `CROSSWALK_OVERRIDE_CANDIDATE` |
| reviewer / reviewed_at | Responsable y fecha de la revisión |
| valid_from / valid_to | Vigencia de una aprobación |
| evidence_reference | Referencia verificable usada para decidir |
| rationale | Fundamento de la decisión |
| active_candidate | El candidato sigue presente en la auditoría vigente |
| candidate_evidence_changed | La evidencia cambió después de revisar |
| automatic_reassignment_allowed | Contrato de seguridad; siempre `False` |

El registro no es un crosswalk corregido y ninguna fila se aplica
automáticamente.

## route_variant_evidence_AAAA_MM_AAAA_MM_DD_tipo_dia.parquet

Expediente reproducible que contrasta cada decisión activa con la homologación,
la oferta, los KPIs, la vigencia GTFS y el registro de fuentes oficiales.

| Campo | Uso |
|---|---|
| source_route_id / target_route_id | Dirección del posible ajuste analizado |
| source_supply_ts_codes / target_supply_ts_codes | Códigos técnicos oficiales de oferta |
| demand_matched_ts_codes | Códigos a los que está homologada la demanda |
| demand_codes_support_source | La demanda respalda el código del recorrido fuente |
| demand_codes_support_target | Existe soporte técnico explícito para el destino |
| official_technical_services_are_distinct | Los códigos oficiales de ambos servicios no coinciden |
| operations_snapshot_covers_reference_date | Vigencia operacional cubre la fecha analizada |
| gtfs_feed_covers_reference_date | El feed GTFS cubre la fecha analizada |
| gtfs_temporal_gap_days | Distancia entre la fecha y la vigencia GTFS |
| official_source_ids | Referencias de `config/variant_evidence_sources.csv` |
| evidence_blockers | Brechas que impiden completar la revisión |
| evidence_readiness | `NEEDS_EVIDENCE` o `READY_FOR_HUMAN_REVIEW` |
| suggested_decision_status | Recomendación, nunca una decisión aplicada |
| required_next_evidence | Evidencia adicional necesaria |
| automatic_decision_allowed | Contrato de seguridad; siempre `False` |

El expediente no modifica el registro humano. Una fila
`READY_FOR_HUMAN_REVIEW` todavía requiere que una persona documente y firme su
decisión.

## config/variant_evidence_sources.csv

Registro versionado de referencias oficiales DTPM y Red Movilidad. Incluye
editor, tipo de fuente, URL, fecha observada, alcance temporal y afirmación que
respalda. Las páginas de referencia no reemplazan una copia histórica del
GTFS ni una regla técnica de códigos AFC.

## variant_evidence_requests_AAAA_MM_AAAA_MM_DD_tipo_dia.parquet

Cola derivada del expediente de evidencia. Agrupa bloqueadores relacionados
para convertirlos en gestiones concretas sin duplicar solicitudes.

| Campo | Uso |
|---|---|
| request_id | Identificador determinístico de decisión y tipo de solicitud |
| decision_id | Decisión humana que permanece bloqueada |
| request_type | Evidencia técnica, temporal, operacional o documental requerida |
| blocker_codes / blocker_count | Brechas del expediente cubiertas por la solicitud |
| request_priority | `HIGH` o `MEDIUM`, según su capacidad para desbloquear la decisión |
| evidence_owner | Institución o equipo del que se requiere respuesta |
| required_artifact | Documento o tabla verificable que debe obtenerse |
| request_question | Pregunta exacta con recorrido, sentido, fecha y períodos |
| confirmed_average_boardings_without_supply | Impacto de demanda de la decisión, no sumable entre solicitudes de la misma decisión |
| confirmed_target_scheduled_departures | Impacto de oferta de la decisión, no sumable entre solicitudes de la misma decisión |
| evidence_status | `OPEN` mientras el expediente mantenga el bloqueo |
| human_review_required | Siempre `True` para solicitudes abiertas |
| automatic_decision_allowed | Contrato de seguridad; siempre `False` |

Una respuesta no se escribe directamente en este archivo derivado. Debe
registrarse como fuente oficial, regenerar el expediente y documentar la
decisión humana.

## route_variant_override_proposals_AAAA_MM_AAAA_MM_DD_tipo_dia.parquet

Simulación de posibles overlays de homologación. Cada fila corresponde a una
decisión aprobada, un sentido y un período operacional. No modifica el
crosswalk vigente.

| Campo | Uso |
|---|---|
| proposal_id | Identificador determinístico de decisión y período |
| source_route_id | Recorrido que actualmente concentra demanda sin oferta |
| proposed_route_id | Recorrido con oferta al que se propone evaluar la demanda |
| direction_id / period_code | Alcance temporal exacto de la simulación |
| source_technical_service_codes | Códigos técnicos homologados al recorrido fuente |
| current_source_average_boardings | Demanda promedio antes de la simulación |
| current_target_scheduled_departures | Salidas del recorrido destino |
| projected_average_boardings_transferred | Demanda que se simula transferir |
| projected_target_boardings_per_departure | Abordajes por salida simulados |
| projected_target_capacity_intensity_pct | Intensidad de capacidad simulada |
| proposal_status | Siempre `REVIEW_REQUIRED` cuando existe una propuesta |
| proposal_only | Contrato de seguridad; siempre `True` |
| automatic_application_allowed | Contrato de seguridad; siempre `False` |

Una propuesta sólo puede originarse en una decisión `APPROVED` con alcance
`CROSSWALK_OVERRIDE_CANDIDATE`, vigente y sin cambios posteriores en su
evidencia. El CSV equivalente facilita la revisión humana y el JSON resume el
impacto agregado.
