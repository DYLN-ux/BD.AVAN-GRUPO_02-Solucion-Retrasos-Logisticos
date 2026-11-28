# Experimentaciones de la solución Big Data

Diseño experimental y configuraciones de los experimentos realizados sobre la solución Big Data
(Apache Spark en Databricks Free Edition, cómputo serverless).

## 1. Índice de experimentos

| Código | Experimento | Integrante | Carpeta | Estado |
|---|---|---|---|---|
| EXP-03 | Capas Medallion vs. tiempo de consulta (Bronze, Silver, Gold) | Luz Huanca | `Experimento-Luz-Huanca-BD/` | Ejecutado (25/11/2026) |

## 2. Entorno y reproducibilidad

| Elemento | Valor |
|---|---|
| Plataforma | Databricks Free Edition, cómputo serverless |
| Apache Spark | 4.2.0 |
| Python | 3.12.3 |
| Dataset base | DataCoSupplyChainDataset.csv (180 519 filas) |
| Tablas utilizadas | `bronze_supply_chain`, `silver_supply_chain`, `gold_kpi_modo_envio`, `gold_region_categoria` (Delta, workspace.default) |
| Almacenamiento de resultados | Tablas Delta `exp_capas_fichas`, `exp_capas_mediciones`, `exp_capas_resumen` |
| Requisito previo | Ejecutar el notebook de la solución para crear las capas Bronze, Silver y Gold |

Regla de medición: 1 corrida de calentamiento descartada + 5 repeticiones medidas;
mediana y coeficiente de variación (CV = desviación estándar muestral / media).

## 3. EXP-03 · Capas Medallion vs. tiempo de consulta

| Elemento | Diseño |
|---|---
| Objetivo | Comparar el tiempo de respuesta al contestar la misma pregunta desde Bronze, Silver y Gold. |
| Hipótesis | H1: Gold es la capa más rápida y Bronze la más lenta. H2: Bronze y Silver tienen tiempos parecidos. H3: la ventaja de Gold es mayor en P2 que en P1. H4: las tres capas devuelven el mismo resultado. |
| Escenario | Spark en Databricks serverless sobre tablas Delta. |
| Dataset | Real, sin réplica: 180 519 filas en Bronze y Silver; Gold con 4 filas (P1) y 691 filas (P2). |
| Variable independiente | Capa de consulta: Bronze, Silver, Gold. |
| Variables dependientes | Tiempo de consulta (s), veces más rápido que Bronze, CV (%). |
| Métricas | Mediana, media, desviación estándar, CV, razón T(Bronze)/T(capa). |
| Consultas | P1: % de entregas tardías por modo de envío. P2: entregas tardías por región y categoría. En Bronze y Silver se calcula la agregación; en Gold se lee la tabla ya calculada. |
| Controles | Mismo notebook y workspace, misma definición de P1 y P2 en Bronze y Silver, calentamiento descartado, 5 repeticiones, cada medición cierra con `collect()`. |
| Criterios de aceptación (propuestos) | CV ≤ 15 % (todas las medianas son < 1 s). Equivalencia de resultados entre capas (mismos grupos y mismo total). |
| Validación de resultados | P1: tabla comparativa de las tres capas (entregas y % por modo de envío). P2: 691 grupos y 98 977 entregas tardías en las tres capas. |
| Procedimiento | 1) Cargar las tablas y registrar metadatos. 2) Obtener ficha de cada tabla (filas, columnas, MB, archivos). 3) Definir P1 y P2 y las 6 pruebas. 4) Verificar equivalencia de resultados. 5) Medir (calentamiento + 5 repeticiones por prueba, 30 mediciones). 6) Calcular métricas. 7) Guardar `exp_capas_*`. |
| Limitaciones | Dataset pequeño (180 519 filas), una sola configuración serverless, cómputo compartido, orden fijo de ejecución (Bronze, Silver, Gold), una sola sesión de medición, equivalencia de P2 verificada por conteo y suma, no fila a fila. |
| Evidencias | Notebook EXP_Capas_Medallion (.ipynb y .html), tablas `exp_capas_*`. |

### 3.1 Fichas de las tablas

| Capa | Tabla | Filas | Columnas | MB | Archivos |
|---|---|---|---|---|---|
| Bronze | bronze_supply_chain | 180 519 | 55 | 8.05 | 2 |
| Silver | silver_supply_chain | 180 519 | 54 | 7.76 | 1 |
| Gold (P1) | gold_kpi_modo_envio | 4 | 7 | 0.00 | 1 |
| Gold (P2) | gold_region_categoria | 691 | 6 | 0.01 | 1 |

### 3.2 Resultados 

| Pregunta | Capa | Mediana (s) | Media (s) | Desv. (s) | CV (%) | Veces más rápido que Bronze |
|---|---|---|---|---|---|---|
| P1 modo de envío | Bronze | 0.396 | 0.390 | 0.011 | 2.7 | 1.00 |
| P1 modo de envío | Silver | 0.321 | 0.326 | 0.019 | 5.7 | 1.23 |
| P1 modo de envío | Gold | 0.296 | 0.300 | 0.012 | 3.8 | 1.34 |
| P2 región y categoría | Bronze | 0.388 | 0.398 | 0.038 | 9.6 | 1.00 |
| P2 región y categoría | Silver | 0.335 | 0.346 | 0.032 | 9.1 | 1.16 |
| P2 región y categoría | Gold | 0.302 | 0.304 | 0.008 | 2.7 | 1.28 |

### 3.3 Evaluación de hipótesis

| Hipótesis | Resultado | Sustento |
|---|---|---|
| H1: Gold más rápida, Bronze más lenta | Se cumple | En P1 y P2 el orden es Gold < Silver < Bronze. |
| H2: Bronze y Silver parecidos | Parcial | Silver es 14 % (P2) a 19 % (P1) más rápida que Bronze. En P2 los CV (9.6 % y 9.1 %) hacen que los rangos se acerquen. Sin umbral definido, no se puede concluir con firmeza. |
| H3: ventaja de Gold mayor en P2 | No se cumple | Gold es 1.34× más rápida en P1 y 1.28× en P2: la ventaja es ligeramente mayor en P1. |
| H4: mismo resultado en las tres capas | Se cumple | P1 idéntica en las tres capas; P2 con 691 grupos y 98 977 entregas tardías en cada una. |

Criterio CV ≤ 15 %: cumplido en las 6 pruebas (máximo 9.6 %).

### 3.4 Interpretación

- Gold fue la capa más rápida y Bronze la más lenta en P1 y P2 (H1 se cumple), pero la diferencia es de solo ~0.1 s.
- Silver quedó en medio, entre 14 % y 19 % más rápida que Bronze (H2 parcial).
- La ventaja de Gold no fue mayor en P2 (1.28×) que en P1 (1.34×), así que H3 no se cumple. Probablemente hay un costo fijo de ~0.3 s en serverless con tan pocos datos.
- Las tres capas dan el mismo resultado (H4 se cumple), y todas las mediciones son estables (CV ≤ 9.6 %).
- Con 180 519 filas la capa casi no cambia el tiempo. Habría que probar con más volumen para ver una ventaja mayor.

## 4. Cómo reproducir
1. Importar el notebook en Databricks (Workspace → ⋮ → Import) y usar cómputo Serverless.
2. Ejecutar el notebook de la solución para crear Bronze, Silver y Gold.
3. Ejecutar las celdas del experimento en orden.
4. Consultar los resultados en Catalog → workspace → default (`exp_capas_*`).