# Experimentación de la solución Big Data: EXP-BD01

Diseño experimental, configuración y resultados del experimento que compara dos arquitecturas de consulta (Silver vs Gold, arquitectura Medallion) sobre la solución Big Data
(Apache Spark en Databricks Free Edition, cómputo serverless).

## 1. Índice de experimentos

| Código | Experimento | Integrante | Carpeta | Estado |
|---|---|---|---|---|
| EXP-BD01 | Arquitectura Medallion: consulta desde Silver vs lectura desde Gold (×1 y ×10) | [Nombre del integrante] | `[Carpeta-del-experimento]/` | Ejecutado (24/11/2026) |

## 2. Entorno y reproducibilidad

| Elemento | Valor |
|---|---|
| Plataforma | Databricks Free Edition, cómputo serverless |
| Apache Spark | 4.2.0 |
| Python | 3.12.3 |
| Dataset base | DataCoSupplyChainDataset.csv (180 519 filas) |
| Tabla procesada (Silver ×1) | `tb_supply_chain` (Delta, workspace.default), 180 519 filas |
| Almacenamiento de resultados | Volume `/Volumes/workspace/default/datos` y tablas Delta |
| Requisito previo | Ejecutar el notebook de la solución para crear `tb_supply_chain` |

Regla de medición: 1 corrida de calentamiento descartada + 5 repeticiones medidas por consulta y alternativa; se reportan mediana y coeficiente de variación (CV = desviación estándar muestral / media).

## 3. EXP-BD01 · Silver vs Gold

| Elemento | Diseño |
|---|---|
| Objetivo | Evaluar si cambiar la arquitectura de consulta reduce el tiempo de respuesta (calcular los indicadores Q1–Q4 desde la tabla limpia **Silver** cada vez, o leerlos precalculados desde tablas **Gold**) y estimar cuántas consultas se necesitan para amortizar el costo de construir Gold. |
| Hipótesis | Leer los indicadores desde tablas Gold reduce el tiempo de respuesta respecto a calcularlos desde Silver, con resultados idénticos y mediciones estables (CV ≤ 15 %). |
| Escenario | Spark en Databricks serverless sobre tablas Delta. |
| Datasets | **×1:** `tb_supply_chain` original (180 519 filas). **×10:** réplica sintética (1 805 190 filas) creada con `explode(sequence(1, k))`, desplazando `order_id` en 1 000 000 por réplica para mantener única la clave (`order_id`, `order_item_id`). |
| Variables independientes | Alternativa de consulta (Silver o Gold) y volumen (×1, ×10). |
| Variables dependientes | Tiempo de consulta (s), tiempo de construcción de Gold (s). |
| Métricas | Mediana, media, desviación estándar, mínimo, máximo, CV, % de mejora de Gold frente a Silver, ahorro por consulta (s) y consultas para amortizar (= construcción de Gold / ahorro por consulta). |
| Consultas | Q1 indicadores globales; Q2 % tardías por modo de envío; Q3 tardías por región y categoría; Q4 tardías y ganancia por año y mes. |
| Alternativas | **Silver:** la consulta se calcula sobre la tabla limpia en cada ejecución. **Gold:** la consulta se precalcula una vez y se guarda como tabla `exp_bd01_gold_q{n}_x{k}`; la medición lee esa tabla. |
| Controles | Mismo notebook y workspace, mismas definiciones de Q1–Q4 para Silver y Gold, calentamiento descartado, 5 repeticiones, ejecución con `.collect()` en todos los casos. |
| Criterios de aceptación | (1) Resultados de Gold idénticos a los de Silver. (2) Medición estable: CV ≤ 15 %. (3) Mejora en tiempo de Gold respecto a Silver. |
| Validación del dataset | Filas = k × 180 519 y 0 claves duplicadas en ×1 y ×10. |
| Procedimiento | 1) Crear la tabla Silver ×10 a partir de `tb_supply_chain`. 2) Verificar filas y unicidad de claves. 3) Construir las tablas Gold de Q1–Q4 para cada volumen y medir el tiempo de construcción. 4) Validar que Gold sea idéntico a Silver. 5) Medir Q1–Q4 en ambas alternativas (calentamiento + 5 repeticiones). 6) Calcular métricas, estabilidad, mejora y amortización. 7) Graficar y guardar resultados. |
| Resultado esperado | Gold responde más rápido que Silver. Se reportan los resultados sin asumir que la hipótesis se cumple. |
| Limitaciones | Datos replicados (misma distribución), una sola configuración serverless con cómputo compartido, solo dos volúmenes (×1 y ×10), tiempos de consulta muy cortos (menos de 1 s) donde el costo fijo de Spark pesa mucho, y no se mide el costo de mantener Gold actualizado. |
| Evidencias | Notebook `EXP_BD01_Medallion_Silver_vs_Gold` (.html), CSV `exp_bd01_mediciones`, `exp_bd01_resumen` y `exp_bd01_amortizacion` en el Volume, y las tablas Delta con los mismos nombres. |

## 4. Resultados

### 4.1 Validación

| Verificación | Resultado |
|---|---|
| Filas ×1 / ×10 | 180 519 / 1 805 190 |
| Claves duplicadas ×1 / ×10 | 0 / 0 |
| Gold idéntico a Silver (Q1–Q4, ×1 y ×10) | Sí |

### 4.2 Tiempos de consulta (mediana en s, CV en %)

**×1 (180 519 filas)**

| Consulta | Silver mediana | Silver CV | Gold mediana | Gold CV | Mejora de Gold |
|---|---|---|---|---|---|
| Q1 | 0.4698 | 18.81 (no estable) | 0.3619 | 19.98 (no estable) | 23.0 % |
| Q2 | 0.4757 | 2.78 | 0.3696 | 5.93 | 22.3 % |
| Q3 | 0.4835 | 9.77 | 0.3253 | 7.97 | 32.7 % |
| Q4 | 0.4506 | 3.46 | 0.3342 | 4.16 | 25.8 % |

**×10 (1 805 190 filas)**

| Consulta | Silver mediana | Silver CV | Gold mediana | Gold CV | Mejora de Gold |
|---|---|---|---|---|---|
| Q1 | 0.3852 | 4.29 | 0.3350 | 21.59 (no estable) | 13.0 % |
| Q2 | 0.4171 | 5.10 | 0.3310 | 5.91 | 20.6 % |
| Q3 | 0.4055 | 4.55 | 0.3272 | 6.34 | 19.3 % |
| Q4 | 0.3790 | 4.60 | 0.3152 | 7.54 | 16.8 % |

### 4.3 Costo de construir Gold y amortización

| Volumen | Consulta | Construcción de Gold (s) | Ahorro por consulta (s) | Consultas para amortizar |
|---|---|---|---|---|
| ×1 | Q1 | 1.80 | 0.1079 | 16.7 |
| ×1 | Q2 | 1.75 | 0.1061 | 16.5 |
| ×1 | Q3 | 1.82 | 0.1582 | 11.5 |
| ×1 | Q4 | 1.74 | 0.1164 | 14.9 |
| ×10 | Q1 | 1.89 | 0.0502 | 37.6 |
| ×10 | Q2 | 1.96 | 0.0861 | 22.8 |
| ×10 | Q3 | 1.87 | 0.0783 | 23.9 |
| ×10 | Q4 | 1.92 | 0.0638 | 30.1 |

### 4.4 Cumplimiento de los criterios

| Criterio | Resultado |
|---|---|
| Gold idéntico a Silver | Se cumple en las 8 combinaciones consulta-volumen. |
| CV ≤ 15 % | Se cumple en 13 de 16 series. No cumplen: Silver ×1 Q1 (18.81 %), Gold ×1 Q1 (19.98 %) y Gold ×10 Q1 (21.59 %). |
| Mejora de Gold frente a Silver | Gold tiene menor mediana en las 8 combinaciones (13.0 % a 32.7 %). |

## 5. Conclusión

- **La hipótesis se cumple, con matices.** Gold devolvió resultados idénticos a Silver y fue más rápido en las 8 combinaciones (entre 13.0 % y 32.7 % de reducción de la mediana).
- **La mejora absoluta es pequeña.** El ahorro por consulta va de 0.05 s a 0.16 s, porque con estos volúmenes todas las consultas tardan menos de 0.5 s y el costo fijo de Spark domina el tiempo.
- **Silver no se hizo más lento al pasar de ×1 a ×10.** Sus medianas en ×10 (0.38 a 0.42 s) fueron incluso algo menores que en ×1 (0.45 a 0.48 s). El tiempo de consulta no depende del volumen en este rango, lo que debilita el argumento de que Gold ayude más cuando los datos crecen. Con 1.8 millones de filas aún no se observa esa ventaja.
- **Construir Gold se amortiza con pocas consultas.** La construcción cuesta entre 1.74 s y 1.96 s por tabla y se recupera con 11.5 a 16.7 consultas en ×1 y con 22.8 a 37.6 en ×10 (más consultas en ×10 porque el ahorro por consulta es menor mientras el costo de construcción casi no cambia).
- **Q1 no cumple el criterio de estabilidad** en tres de sus cuatro series, así que su mejora (23.0 % en ×1 y 13.0 % en ×10) debe tomarse con cautela. Las demás consultas sí son estables.
- **Alcance de la conclusión:** aplica a datos replicados, una configuración serverless compartida y solo dos volúmenes. No se midió el costo de mantener Gold actualizado cuando cambian los datos de Silver. Para confirmar el beneficio a mayor escala se necesitarían más volúmenes (por ejemplo ×50 o ×100) y más repeticiones en Q1.

## 6. Cómo reproducir

1. Importar el notebook en Databricks (Workspace → ⋮ → Import) y usar cómputo Serverless.
2. Ejecutar el notebook de la solución para crear `tb_supply_chain`.
3. Ejecutar las celdas de `EXP_BD01_Medallion_Silver_vs_Gold` en orden (preparación, construcción de Gold, medición, evaluación, gráfico y guardado).
4. Descargar los CSV desde Catalog → workspace → default → datos.
