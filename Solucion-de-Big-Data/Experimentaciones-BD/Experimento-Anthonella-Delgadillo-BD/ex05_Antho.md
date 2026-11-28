# EXP-05 — Optimización en Apache Spark (Particionamiento y Caché)

**Responsable:** Yobanka Anthonella Delgadillo Zelaya  
**Entorno:** Databricks (Apache Spark / PySpark) — Proyecto BI y Big Data (`DataCo Supply Chain`)

---

## 1. Descripción del Experimento
Evalúa el impacto de aplicar **particionamiento** (`repartition`) y **caché en memoria** (`cache()`) sobre los tiempos de respuesta de una consulta analítica agregada (`groupBy` por categoría de producto) en Spark, comparando la ejecución sin optimizar frente a la primera materialización y las consultas repetitivas en caché.

---

## 2. Pasos de Ejecución
1. **Preparación:** Cargar los datos limpios de la capa `Silver` en Databricks y limpiar la caché previa (`spark.catalog.clearCache()`).
2. **Línea base:** Ejecutar la consulta de agregación por `categoria` sin particionar ni cachear y medir el tiempo.
3. **Optimización (1.ª corrida):** Aplicar `repartition(4, "categoria").cache()` y ejecutar la primera consulta para materializar datos en memoria.
4. **Optimización (2.ª corrida):** Reejecutar la misma consulta analítica leyendo directamente desde caché y comparar resultados.

---

## 3. Resultados Obtenidos

| Escenario | Configuración | Tiempo (s) | Variación vs. Base |
| :--- | :--- | :---: | :---: |
| **Base (sin optimizar)** | Lectura directa + `groupBy("categoria")` | `2.2507 s` | Línea base |
| **Optimizado (1.ª corrida)** | `repartition(4, "categoria")` + `.cache()` | `5.3098 s` | `+135.9%` (costo de *shuffle* y carga) |
| **Optimizado (2.ª corrida)** | Consulta repetitiva desde caché | `0.6511 s` | **`-71.1%` (ahorro de tiempo)** |

*Los resultados agregados fueron 100% idénticos en los tres escenarios.*

---

## 4. Conclusión
* Aplicar `repartition` y `cache()` tiene un **costo inicial** en la primera ejecución (`5.3098 s`) por el movimiento de datos y escritura en memoria, por lo que no conviene en consultas de un solo uso.
* En **consultas repetitivas**, leer desde caché reduce el tiempo a **`0.6511 s`** (**71.1% más rápido** que la base), siendo recomendable para capas intermedias o vistas consultadas de forma recurrente.