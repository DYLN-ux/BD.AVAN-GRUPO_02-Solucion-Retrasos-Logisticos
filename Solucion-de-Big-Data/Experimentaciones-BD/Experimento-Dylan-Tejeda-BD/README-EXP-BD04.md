# Experimentación de la solución Big Data: EXP-BD04

Diseño experimental, configuración y resultados del experimento que compara tres formatos de almacenamiento (CSV, Parquet y Delta) sobre la capa Silver de la solución Big Data
(Apache Spark en Databricks Free Edition, cómputo serverless).

## 1. Índice de experimentos

| Código | Experimento | Integrante | Carpeta | Estado |
|---|---|---|---|---|
| EXP-BD04 | Formato de almacenamiento: CSV vs Parquet vs Delta (×1, ×4 y ×8) | Dylan David Tejeda Lopez | `Experimento-Dylan-Tejeda-BD/` | Ejecutado (26/11/2026) |

> **Nota de nomenclatura:** este es el experimento 4 del informe (EXP-04). Internamente el notebook conserva el nombre de trabajo `EXP-BD-01` y las tablas de evidencia usan el prefijo `exp01_` / `tb_exp01_`. Todos los nombres técnicos de este README se escriben tal como aparecen en el notebook.

## 2. Entorno y reproducibilidad

| Elemento | Valor |
|---|---|
| Plataforma | Databricks Free Edition, cómputo serverless |
| Apache Spark | 4.2.0 |
| Dataset base | DataCoSupplyChainDataset.csv (180 519 filas) |
| Tabla de entrada (Silver ×1) | `silver_supply_chain` (Delta, workspace.default), 180 519 filas, 54 columnas, ya limpia y tipada |
| Almacenamiento de archivos de prueba | Volume `/Volumes/workspace/default/datacodatos/exp01` (CSV y Parquet) y tablas administradas (Delta) |
| Almacenamiento de resultados | Tablas Delta `tb_exp01_*` en workspace.default |
| Requisito previo | Ejecutar el notebook Medallion de la solución hasta crear `silver_supply_chain` (si se usa el notebook anterior, cambiar `TABLA_ORIGEN` a `tb_supply_chain`) |

Regla de medición: 1 corrida de calentamiento descartada + 5 repeticiones medidas por consulta, formato y escala; se reportan mediana, media, desviación estándar y coeficiente de variación (CV = desviación estándar muestral / media). En cada repetición el DataFrame se vuelve a construir desde el almacenamiento, de modo que el tiempo medido es extremo a extremo (leer el formato + ejecutar la consulta + traer el resultado con `.collect()`).

## 3. EXP-BD04 · Formato de almacenamiento

| Elemento | Diseño |
|---|---|
| Objetivo | Medir cómo cambia el rendimiento de la solución Big Data al guardar los mismos datos en distintos formatos (CSV, Parquet y Delta) a medida que crece el volumen, y determinar qué formato conviene para la capa de consumo de la arquitectura Medallion. |
| Objetivos específicos | (1) Comparar espacio en disco y tiempo de escritura. (2) Comparar tiempo de lectura completa y de las consultas Q1–Q4. (3) Comparar una consulta selectiva (con filtro). (4) Determinar el formato recomendado para la capa de consumo. |
| Hipótesis | **H1.** Parquet y Delta ocupan menos espacio que CSV. **H2.** Parquet y Delta responden Q1–Q4 en menos tiempo que CSV, por ser formatos columnares que solo leen las columnas necesarias. **H3.** Delta tiene un rendimiento similar al de Parquet, con una pequeña sobrecarga por su registro de transacciones. |
| Escenario | Spark en Databricks serverless, leyendo y escribiendo el mismo conjunto de datos en cuatro variantes de formato. |
| Datasets | **×1:** `silver_supply_chain` original (180 519 filas). **×4:** réplica sintética (722 076 filas). **×8:** réplica sintética (1 444 152 filas). Las réplicas se crean con `crossJoin` y desplazan `order_id` y `order_item_id` en 1 000 000 por réplica para mantener únicas las claves. Cada escala se guarda primero en una tabla base `exp01_base_{k}x`, de modo que el costo de generar la réplica queda fuera de los tiempos y los tres formatos se escriben desde exactamente los mismos datos. |
| Variables independientes | Formato de almacenamiento (CSV con esquema explícito, CSV con `inferSchema`, Parquet y Delta) y volumen de datos (×1, ×4 y ×8). |
| Variables dependientes | Tamaño en disco (MB) y número de archivos; tiempo de escritura (s); tiempo de lectura completa y de las consultas Q1–Q5 (s). |
| Métricas | Mediana, media, desviación estándar, CV, throughput de escritura (filas/s), % de reducción de tamaño frente a CSV y factor de aceleración frente a CSV con esquema explícito (> 1 = más rápido). |
| Consultas | **Lectura completa:** suma del hash de todas las columnas. **Q1:** indicadores globales. **Q2:** % tardías por modo de envío. **Q3:** tardías por región y categoría. **Q4:** tardías y ganancia por año y mes. **Q5:** consulta selectiva con filtro por mercado (LATAM) y modo de envío (First Class). |
| Alternativas | **CSV (esquema explícito):** se lee con el esquema de Silver. **CSV (inferSchema):** Spark infiere los tipos al leer (mide el costo de inferir). **Parquet:** formato columnar en el Volume. **Delta:** tabla administrada. |
| Controles | Mismo notebook y workspace, mismas definiciones de Q1–Q5 para todos los formatos, mismos datos de origen por escala, calentamiento descartado, 5 repeticiones, ejecución con `.collect()` en todos los casos. CSV se compara con esquema explícito para aislar el costo del formato; `inferSchema` se mide aparte. |
| Criterios de aceptación | (1) Parquet y Delta ocupan menos espacio que CSV (H1). (2) Parquet y Delta responden Q1–Q4 en menos tiempo que CSV (H2). (3) Medición estable: CV ≤ 10 % (≤ 15 % si la mediana es menor a 1 s). |
| Validación del dataset | Filas = k × 180 519 en las tres escalas (180 519; 722 076; 1 444 152) y 54 columnas. |
| Procedimiento | 1) Definir parámetros y registrar fecha y versión de Spark. 2) Crear las tablas base por escala desde Silver. 3) Escribir cada escala en CSV, Parquet y Delta midiendo tiempo y tamaño. 4) Medir lectura completa y consultas Q1–Q5 en cada formato y escala (calentamiento + 5 repeticiones). 5) Calcular comparaciones, estabilidad y verificar H1–H3. 6) Guardar los resultados como tablas de evidencia. |
| Resultado esperado | Parquet y Delta ocupan menos espacio y responden más rápido que CSV. Se reportan los resultados sin asumir que las hipótesis se cumplen. |
| Limitaciones | Cómputo serverless compartido sin control de nodos ni memoria; tiempo de escritura medido una sola vez (sin CV); escalas que son réplicas del mismo dato (exageran la compresión); CSV y Parquet se leen desde un Volume y Delta como tabla del catálogo; el tamaño cuenta solo archivos de datos, sin el registro de transacciones de Delta; cada formato generó un solo archivo, por lo que no se evaluó el salto de archivos (particionado u `OPTIMIZE` + `ZORDER`). |
| Evidencias | Notebook `Experimento_04_Formato_Almacenamiento` (.html), tablas Delta `tb_exp01_almacenamiento`, `tb_exp01_resultados`, `tb_exp01_comparacion` y `tb_exp01_hipotesis`, y los archivos generados en el Volume. |

## 4. Resultados

### 4.1 Validación

| Verificación | Resultado |
|---|---|
| Filas ×1 / ×4 / ×8 | 180 519 / 722 076 / 1 444 152 |
| Columnas | 54 en las tres escalas |
| Mediciones realizadas | 72 (3 escalas × 4 formatos × 6 consultas) |
| Casos que superan el umbral de CV | 0 de 72 |

### 4.2 Espacio en disco y tiempo de escritura

| Escala | Formato | Tamaño (MB) | Reducción vs CSV | Escritura (s) | Throughput de escritura (filas/s) |
|---|---|---|---|---|---|
| ×1 | CSV | 97.56 | n/a | 5.82 | 31 017 |
| ×1 | Parquet | 9.49 | 90.3 % | 1.74 | 103 747 |
| ×1 | Delta | 8.14 | 91.7 % | 3.80 | 47 505 |
| ×4 | CSV | 392.26 | n/a | 9.06 | 79 699 |
| ×4 | Parquet | 24.85 | 93.7 % | 2.16 | 334 294 |
| ×4 | Delta | 12.67 | 96.8 % | 4.03 | 179 175 |
| ×8 | CSV | 785.20 | n/a | 15.66 | 92 219 |
| ×8 | Parquet | 37.59 | 95.2 % | 2.77 | 521 355 |
| ×8 | Delta | 16.68 | 97.9 % | 4.75 | 304 032 |

Cada formato generó un solo archivo de datos en las tres escalas.

### 4.3 Tiempos de lectura y consultas (mediana en s)

El factor indica cuántas veces más rápido es el formato respecto a CSV con esquema explícito (> 1 = más rápido, < 1 = más lento).

**×1 (180 519 filas)**

| Consulta | CSV (explícito) | CSV (inferSchema) | Parquet | Delta | Parquet vs CSV | Delta vs CSV |
|---|---|---|---|---|---|---|
| Lectura completa | 1.267 | 2.036 | 0.944 | 0.680 | 1.34× | 1.86× |
| Q1 | 0.989 | 1.670 | 0.838 | 0.439 | 1.18× | 2.25× |
| Q2 | 0.963 | 1.677 | 0.818 | 0.422 | 1.18× | 2.28× |
| Q3 | 0.988 | 1.741 | 0.803 | 0.414 | 1.23× | 2.39× |
| Q4 | 0.985 | 1.735 | 0.819 | 0.391 | 1.20× | 2.52× |
| Q5 selectiva | 0.953 | 1.691 | 0.788 | 0.440 | 1.21× | 2.17× |

**×4 (722 076 filas)**

| Consulta | CSV (explícito) | CSV (inferSchema) | Parquet | Delta | Parquet vs CSV | Delta vs CSV |
|---|---|---|---|---|---|---|
| Lectura completa | 1.643 | 3.252 | 1.104 | 0.774 | 1.49× | 2.12× |
| Q1 | 1.210 | 2.728 | 0.728 | 0.463 | 1.66× | 2.61× |
| Q2 | 1.214 | 2.855 | 0.804 | 0.404 | 1.51× | 3.00× |
| Q3 | 1.229 | 2.660 | 0.779 | 0.410 | 1.58× | 3.00× |
| Q4 | 1.222 | 2.648 | 0.809 | 0.394 | 1.51× | 3.10× |
| Q5 selectiva | 1.244 | 2.750 | 0.847 | 0.391 | 1.47× | 3.18× |

**×8 (1 444 152 filas)**

| Consulta | CSV (explícito) | CSV (inferSchema) | Parquet | Delta | Parquet vs CSV | Delta vs CSV |
|---|---|---|---|---|---|---|
| Lectura completa | 2.448 | 5.116 | 1.264 | 0.935 | 1.94× | 2.62× |
| Q1 | 1.686 | 4.107 | 0.709 | 0.362 | 2.38× | 4.66× |
| Q2 | 1.694 | 4.027 | 0.747 | 0.389 | 2.27× | 4.35× |
| Q3 | 1.690 | 4.269 | 0.813 | 0.422 | 2.08× | 4.00× |
| Q4 | 1.672 | 4.143 | 0.746 | 0.387 | 2.24× | 4.32× |
| Q5 selectiva | 1.704 | 4.049 | 0.771 | 0.393 | 2.21× | 4.34× |

### 4.4 Resumen de Q1–Q4 por formato y volumen

| Escala | Formato | Mediana Q1–Q4 (s) | Peor consulta (s) | CV máx. (%) |
|---|---|---|---|---|
| ×1 | Delta | 0.418 | 0.439 | 8.9 |
| ×1 | Parquet | 0.819 | 0.838 | 9.0 |
| ×1 | CSV (explícito) | 0.986 | 0.989 | 10.9 |
| ×1 | CSV (inferSchema) | 1.706 | 1.741 | 8.6 |
| ×4 | Delta | 0.407 | 0.463 | 9.1 |
| ×4 | Parquet | 0.792 | 0.809 | 6.7 |
| ×4 | CSV (explícito) | 1.218 | 1.229 | 5.5 |
| ×4 | CSV (inferSchema) | 2.694 | 2.855 | 6.7 |
| ×8 | Delta | 0.388 | 0.422 | 6.2 |
| ×8 | Parquet | 0.747 | 0.813 | 5.4 |
| ×8 | CSV (explícito) | 1.688 | 1.694 | 5.9 |
| ×8 | CSV (inferSchema) | 4.125 | 4.269 | 5.4 |

Todas las consultas Q1–Q4 respondieron en menos de 5 s (máximo 4.269 s, CSV con `inferSchema` a ×8).

### 4.5 Verificación de hipótesis

| Escala | H1 Parquet ocupa menos | H1 Delta ocupa menos | H2 Parquet más rápido | H2 Delta más rápido | H3 Delta / Parquet (Q1–Q4) |
|---|---|---|---|---|---|
| ×1 | Sí | Sí | Sí | Sí | 0.51 |
| ×4 | Sí | Sí | Sí | Sí | 0.51 |
| ×8 | Sí | Sí | Sí | Sí | 0.52 |

### 4.6 Cumplimiento de los criterios

| Criterio | Resultado |
|---|---|
| H1: Parquet y Delta ocupan menos que CSV | Se cumple en las 3 escalas (reducción de 90.3 % a 97.9 %). |
| H2: Parquet y Delta responden Q1–Q4 más rápido que CSV | Se cumple en las 3 escalas. |
| H3: Delta similar a Parquet con pequeña sobrecarga | **No se cumple.** Delta fue aproximadamente el doble de rápido que Parquet en lectura (razón 0.51 a 0.52). |
| Estabilidad (CV ≤ 10 %, o ≤ 15 % si la mediana es < 1 s) | Se cumple en las 72 mediciones. CV promedio 4.9 % y máximo 13.5 %. |

## 5. Conclusión

- **Se cumplen H1 y H2, y no se cumple H3.** Frente a CSV, Parquet y Delta redujeron el espacio entre 90.3 % y 97.9 % y aceleraron las consultas hasta 2.4 veces (Parquet) y 4.7 veces (Delta) a ×8 el volumen.
- **El espacio se reduce mucho, pero parte de ese efecto viene de las réplicas.** A ×8, CSV ocupa 785.20 MB, Parquet 37.59 MB y Delta 16.68 MB. La reducción crece con el volumen porque las escalas repiten las mismas filas y los formatos columnares las comprimen muy bien; con datos reales la reducción sería menor.
- **Escribir en un formato columnar es más rápido que escribir CSV.** Parquet fue el más rápido (1.74 / 2.16 / 2.77 s), Delta quedó en medio (3.80 / 4.03 / 4.75 s) y CSV fue el más lento (5.82 / 9.06 / 15.66 s). Con 8 veces más datos, CSV tardó 2.7 veces más, Parquet 1.6 y Delta 1.25. Delta cuesta algo más que Parquet por su registro de transacciones.
- **La ventaja columnar es mayor cuando se leen pocas columnas.** A ×8, Parquet es 1.94 veces más rápido que CSV en la lectura completa y entre 2.08 y 2.38 veces en Q1–Q4. Delta pasa de 2.62 veces (lectura completa) a entre 4.00 y 4.66 veces (Q1–Q4).
- **La consulta selectiva (Q5) no mejoró más que las demás.** Cada formato generó un solo archivo y los datos no están ordenados ni particionados por mercado o modo de envío, así que Spark no tiene archivos que descartar. Queda abierta la prueba con particionado u `OPTIMIZE` + `ZORDER`.
- **`inferSchema` es costoso.** Inferir los tipos hizo la lectura 1.7 veces más lenta a ×1, 2.2 veces a ×4 y 2.4 veces a ×8 (Q1–Q4: 1.71 vs 0.99 s, 2.69 vs 1.22 s y 4.13 vs 1.69 s). Se recomienda usar siempre esquema explícito.
- **Escalabilidad:** al pasar de ×1 a ×8, Q1–Q4 en CSV (explícito) subió de 0.99 a 1.69 s y en CSV con `inferSchema` de 1.71 a 4.13 s, mientras que en Parquet (0.82 a 0.75 s) y Delta (0.42 a 0.39 s) se mantuvo prácticamente plano. Hasta 1.4 millones de filas, en esos formatos domina el costo fijo (planificación, metadatos y comunicación con el cómputo serverless) y no el volumen; no se puede extrapolar a volúmenes mayores.
- **Decisión:** Delta fue el mejor formato de lectura en las condiciones del experimento, aunque su escritura fue más lenta que la de Parquet, por lo que resulta el candidato para la capa de consumo (Gold). Parquet es la alternativa cuando se prioriza la velocidad de escritura.
- **Alcance de la conclusión:** aplica a datos replicados, una configuración serverless compartida y hasta 1.4 millones de filas. Delta se leyó como tabla del catálogo y CSV y Parquet desde un Volume, lo que puede favorecer a Delta en parte de la diferencia de lectura. Para confirmar el beneficio a mayor escala harían falta más volúmenes, varias corridas de escritura y la prueba de particionado.

## 6. Cómo reproducir

1. Importar el notebook en Databricks (Workspace → ⋮ → Import) y usar cómputo Serverless.
2. Ejecutar el notebook Medallion de la solución para crear `silver_supply_chain` (o cambiar `TABLA_ORIGEN` a `tb_supply_chain` si se usa el notebook anterior).
3. Verificar que exista la carpeta de trabajo `BASE_DIR` (`/Volumes/workspace/default/datacodatos/exp01`) o ajustarla a un Volume propio.
4. Ejecutar las celdas de `Experimento_04_Formato_Almacenamiento` en orden (parámetros, tablas base, escritura, medición, resultados, verificación de hipótesis y guardado). CSV a ×8 es el caso más lento; si demora demasiado, usar `ESCALAS = [1, 4]`.
5. Consultar los resultados en Catalog → workspace → default (`tb_exp01_almacenamiento`, `tb_exp01_resultados`, `tb_exp01_comparacion`, `tb_exp01_hipotesis`).
6. Ejecutar la celda de limpieza (comentada en el notebook) solo después de guardar las evidencias: elimina las tablas `exp01_base_{k}x` y `exp01_delta_{k}x` y la carpeta de prueba del Volume.
