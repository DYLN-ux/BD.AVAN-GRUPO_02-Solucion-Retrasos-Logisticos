# Análisis de retrasos en entregas: solución de Inteligencia de Negocios y Big Data

![SQL Server](https://img.shields.io/badge/BI-SQL%20Server-CC2927?logo=microsoftsqlserver&logoColor=white)
![Power BI](https://img.shields.io/badge/BI-Power%20BI-F2C811?logo=powerbi&logoColor=black)
![Databricks](https://img.shields.io/badge/Big%20Data-Databricks-FF3621?logo=databricks&logoColor=white)
![Spark](https://img.shields.io/badge/Apache%20Spark-4.2.0-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Medallion-00ADD4)

Proyecto final del curso **Base de Datos Avanzadas y Big Data** (Universidad Privada del Norte, período 2026-2).
El repositorio contiene **dos soluciones que responden las mismas preguntas de negocio con los mismos datos**: una solución de **Inteligencia de Negocios (BI)** con SQL Server y Power BI, y una solución **Big Data** con Apache Spark en Databricks, además de los experimentos que comparan su comportamiento.

---

## Tabla de contenido

1. [Propósito y problema de negocio](#1-propósito-y-problema-de-negocio)
2. [Los datos](#2-los-datos)
3. [Estructura del repositorio](#3-estructura-del-repositorio)
4. [Solución de Inteligencia de Negocios (BI)](#4-solución-de-inteligencia-de-negocios-bi)
5. [Solución Big Data](#5-solución-big-data)
6. [Experimentación](#6-experimentación)
7. [Resultados principales](#7-resultados-principales)
8. [Requisitos y dependencias](#8-requisitos-y-dependencias)
9. [Cómo reproducir el proyecto](#9-cómo-reproducir-el-proyecto)
10. [Uso responsable de inteligencia artificial](#10-uso-responsable-de-inteligencia-artificial)
11. [Licencias](#11-licencias)
12. [Equipo y control de versiones](#12-equipo-y-control-de-versiones)

---

## 1. Propósito y problema de negocio

Las entregas fuera de plazo afectan la satisfacción del cliente, los costos logísticos y la reputación de la empresa. **DataCo Global** necesita saber cuántos envíos llegan tarde, dónde y por qué se concentran los retrasos, y cómo evolucionan en el tiempo.

**Objetivo general.** Analizar los retrasos en los envíos de DataCo Global con herramientas de Inteligencia de Negocios y Big Data, para conocer los principales factores relacionados con el incumplimiento de los tiempos establecidos.

**Objetivos específicos**

- Organizar la información de pedidos, productos, fechas, ubicaciones y tipo de envío.
- Preparar y limpiar los datos para que puedan usarse en el análisis.
- Identificar los envíos con retraso y calcular indicadores sobre su comportamiento.
- Crear un panel que muestre los retrasos por tipo de envío, producto, ubicación y periodo.
- Encontrar patrones relacionados con los retrasos.
- Usar herramientas de Big Data para procesar los datos y observar su comportamiento con distintos procesos y volúmenes.

### Preguntas de negocio

Ambas soluciones responden las mismas preguntas, lo que permite compararlas:

| Código | Pregunta |
|---|---|
| **Q1** | ¿Cuántas entregas son tardías y cuál es el promedio de días reales frente a los programados? |
| **Q2** | ¿Qué modo de envío concentra más retrasos? |
| **Q3** | ¿En qué región de destino y categoría de producto se concentran los retrasos? |
| **Q4** | ¿Cómo evolucionan las entregas tardías y la ganancia por año y mes? |

### Vista general

```mermaid
flowchart TB
    CSV["DataCoSupplyChainDataset.csv<br/>180,519 filas · 53 columnas"]
    CSV --> BI["Solución BI<br/>SQL Server + Power BI"]
    CSV --> BD["Solución Big Data<br/>Databricks + Spark + Delta"]
    BI --> R["Reconciliación de Q1 y Q2 (CA-03)<br/>y comparación BI vs. Big Data (EXP-03)"]
    BD --> R
```

No existe un flujo automático entre ambas soluciones: cada una se alimenta directamente del mismo CSV. Los puntos de integración son el dataset de origen, la reconciliación de los indicadores y el experimento comparativo.

---

## 2. Los datos

**Fuente:** *DataCo SMART SUPPLY CHAIN FOR BIG DATA ANALYSIS* (Constante, Silva y Pereira), descargado de [Kaggle](https://www.kaggle.com/datasets/shashwatwork/dataco-smart-supply-chain-for-big-data-analysis). Original en [Mendeley Data](https://doi.org/10.17632/8gx2fvg2k6.5).

| Característica | Valor |
|---|---|
| Archivo | `DataCoSupplyChainDataset.csv` (≈ 91.5 MB) |
| Registros | 180,519 (cada fila es un ítem de pedido) |
| Columnas | 53 |
| Pedidos únicos / clientes únicos | 65,752 / 20,652 |
| Periodo de pedidos | enero de 2015 a enero de 2018 |
| Codificación | ISO-8859-1 |
| Variable de retraso | `Late_delivery_risk` (1 = entrega tardía) |

> **Nota sobre privacidad.** El CSV incluye nombres, ciudades y calles de clientes; el correo y la contraseña vienen enmascarados. En la solución Big Data, la capa **Bronze** conserva los datos tal como llegan y la capa **Silver** elimina las columnas personales, de modo que Silver, Gold y el dashboard no exponen datos personales.

> **Nota sobre la definición de "tardía".** `Late_delivery_risk` no coincide exactamente con la regla "días reales > días programados": ambas definiciones difieren en 4,423 filas. El proyecto usa `Late_delivery_risk` y documenta la diferencia.

### Indicadores calculados

Entregas tardías · Total de entregas · Porcentaje de entregas tardías · Promedio de días reales · Promedio de días programados · Ventas · Ganancia total.

---

## 3. Estructura del repositorio

```text
BD.AVAN-GRUPO_02-Solucion-Retrasos-Logisticos/
│
├── README.md                                  Esta guía
│
├── SCRIPTS/                                   Solución BI: scripts SQL Server
│   ├── SCRIPT - Implementacion_SQLServer.sql      Crea DW_Entregas, dimensiones y tabla de hechos
│   ├── ETL_Proceso_Corregido.sql                  Carga CSV → staging → dimensiones → hechos
│   └── Pruebas_DW_Entregas.sql                    Consultas Q1–Q4 y mediciones de rendimiento
│
├── Dashboard - PowerBI/                       Solución BI: tablero
│   └── Dashboard_Ventas.pbix                      Dashboard conectado a DW_Entregas
│
├── Resultados/                                Mediciones y tablas de resultados (Excel)
├── Evidencias/                                Capturas y evidencia de ejecución
│   └── EVIDENCIA BASE DE DATOS.zip
│
└── Solucion-de-Big-Data/                      Solución Big Data
    ├── CSV-Datos-DataCo/                          Dataset DataCoSupplyChainDataset.csv
    ├── Análisis Exploratorio de Datos (EDA)/      Reporte del EDA generado con Genie (PDF)
    ├── Cuaderno-Solucion-Databricks/              Notebook Medallion (.ipynb) y su versión ejecutada
    ├── Dashboard-BigData-Databricks/              Captura del dashboard de Databricks
    ├── Experimentos/                              Notebooks de los experimentos de Big Data
    └── Procedimiento-Reproducible/                Instructivo paso a paso (Word)
```

---

## 4. Solución de Inteligencia de Negocios (BI)

### 4.1 En qué consiste

Un **almacén de datos dimensional** en SQL Server (`DW_Entregas`) alimentado por un proceso **ETL**, y un **dashboard en Power BI** conectado a ese almacén. Permite consultar los indicadores desde distintas perspectivas (cliente, producto, ubicación, tiempo y transporte).

```mermaid
flowchart LR
    A["CSV original"] --> B[("Staging<br/>SQL Server")]
    B --> C["ETL<br/>ETL_Proceso_Corregido.sql"]
    C --> D[("DW_Entregas<br/>modelo en estrella")]
    D --> E["Power BI<br/>Dashboard_Ventas.pbix"]
    D --> F["Consultas Q1–Q4<br/>Pruebas_DW_Entregas.sql"]
```

### 4.2 Modelo dimensional

Esquema en estrella. La granularidad de `Hechos_Entregas` es el **ítem de pedido** (`OrderId` + `OrderItemId`).

| Tabla | Tipo | Contenido principal |
|---|---|---|
| `Hechos_Entregas` | Hechos | Cantidad, ventas, ganancia, días reales y programados de envío, condición de entrega tardía |
| `Dimension_Cliente` | Dimensión | Nombre, apellido, segmento, ciudad y país |
| `Dimension_Producto` | Dimensión | Producto, categoría, departamento y precio |
| `Dimension_Ubicacion` | Dimensión | Ciudad, estado, país y región |
| `Dimension_Tiempo` | Dimensión | Fecha, día, mes, trimestre y año |
| `Dimension_Transporte` | Dimensión | Modo de envío, estado de la entrega y atributos relacionados |

### 4.3 Archivos de la solución BI

| Archivo | Para qué sirve |
|---|---|
| `SCRIPTS/SCRIPT - Implementacion_SQLServer.sql` | Crea la base `DW_Entregas`, las cinco dimensiones, la tabla de hechos y sus relaciones |
| `SCRIPTS/ETL_Proceso_Corregido.sql` | Carga el CSV a staging y luego a dimensiones y hechos; registra tiempos y cantidades |
| `SCRIPTS/Pruebas_DW_Entregas.sql` | Ejecuta las consultas Q1–Q4 con calentamiento y cinco mediciones (EXP-1.1) |
| `Dashboard - PowerBI/Dashboard_Ventas.pbix` | Dashboard de Power BI; sus tiempos de respuesta se miden con Performance Analyzer (EXP-1.2) |
| `Resultados/` | Tablas de mediciones con media, mediana, desviación estándar y coeficiente de variación |
| `Evidencias/EVIDENCIA BASE DE DATOS.zip` | Capturas de la carga, la reconciliación y las pruebas |

### 4.4 Cómo se valida

- **CA-01:** completitud de la carga (staging vs. tabla de hechos).
- **CA-02:** unicidad de la clave (`OrderId`, `OrderItemId`).
- Consulta `LEFT JOIN` para detectar registros de staging no cargados, y un checksum de consistencia.

---

## 5. Solución Big Data

### 5.1 En qué consiste

Una solución en **Databricks con Apache Spark** que implementa la **arquitectura Medallion** (Bronze → Silver → Gold) sobre tablas **Delta**. Parte del mismo CSV que la solución BI y entrega indicadores, gráficos y un dashboard, además de los experimentos de rendimiento y escalabilidad.

```mermaid
flowchart LR
    A["CSV"] --> V["Volume de<br/>Unity Catalog"]
    V --> BR[("Bronze<br/>bronze_supply_chain")]
    BR --> SI[("Silver<br/>silver_supply_chain")]
    SI --> GO[("Gold<br/>22 tablas gold_*")]
    GO --> DS["Dashboard<br/>de Databricks"]
    GO --> NB["Tablas y gráficos<br/>del notebook"]
    SI --> EX["Experimentos<br/>EXP-02 · EXP-04"]
```

### 5.2 Capas Medallion

| Capa | Tabla(s) | Qué hace |
|---|---|---|
| **Bronze** | `bronze_supply_chain` | Ingesta el CSV tal como llega (con codificación ISO-8859-1), renombra columnas a `snake_case` y agrega `source_file` e `ingest_ts` para trazabilidad |
| **Silver** | `silver_supply_chain` | Limpia y valida: elimina columnas personales y vacías, quita espacios sobrantes, estandariza país y estado, convierte fechas y tipos, filtra con reglas de validez, evita duplicados y agrega banderas de calidad |
| **Gold** | 22 tablas `gold_*` | Resume los indicadores de negocio (Q1–Q4 y análisis por modo de envío, mercado, región, categoría, segmento, tiempo e impacto en ventas y ganancia), listos para graficar |

### 5.3 Archivos de la solución Big Data

| Carpeta / archivo | Para qué sirve |
|---|---|
| `Solucion-de-Big-Data/CSV-Datos-DataCo/` | Dataset de entrada |
| `Solucion-de-Big-Data/Análisis Exploratorio de Datos (EDA)/` | Reporte del análisis exploratorio generado con Genie de Databricks |
| `Solucion-de-Big-Data/Cuaderno-Solucion-Databricks/Solucion_BigData_DataCo_Medallion.ipynb` | Notebook principal. Se importa a Databricks y se ejecuta por partes |
| `Solucion-de-Big-Data/Dashboard-BigData-Databricks/` | Captura del dashboard (3 contadores y 5 gráficos) |
| `Solucion-de-Big-Data/Experimentos/` | Notebooks de los experimentos de formato de almacenamiento y de UDF vs. funciones nativas |
| `Solucion-de-Big-Data/Procedimiento-Reproducible/` | Instructivo paso a paso para replicar la solución |

### 5.4 Contenido del notebook principal

| Parte | Contenido |
|---|---|
| 1–2 | Identificación de los datos, arquitectura y preparación del entorno |
| 3 | Capa Bronze |
| 4 | Capa Silver, registro de la limpieza y reporte de calidad Bronze vs. Silver |
| 5 | Operaciones con DataFrames de la guía de laboratorio (`filter`, `select`, `join`, `union`, `describe`, `sample`, `struct`…) |
| 6 | Capa Gold |
| 7 | Indicadores: 22 tablas listas para graficar con las visualizaciones de Databricks |
| 8 | Reconciliación con la solución BI (CA-03) |
| 9 | Experimento de escalabilidad EXP-02 |
| 10 | Partición entrenamiento/prueba y modelo opcional |
| 11 | Limpieza de tablas auxiliares y lista de evidencias |

### 5.5 Dashboard

![Dashboard de Databricks](Solucion-de-Big-Data/Dashboard-BigData-Databricks/Dashboard-Databricks-BigData.png)

---

## 6. Experimentación

| Código | Experimento | Qué evalúa |
|---|---|---|
| **EXP-1.1** | Consultas SQL (BI) | Tiempo de Q1–Q4 sobre `DW_Entregas` en SQL Server |
| **EXP-1.2** | Dashboard (BI) | Tiempo de actualización y de respuesta de Power BI |
| **EXP-02** | Escalabilidad (Big Data) | Tiempo de Q1–Q4 en Spark al crecer el volumen de 1× a 16× |
| **EXP-03** | Comparativo BI vs. Big Data | Latencia de Q1–Q4 en ambas soluciones (no es una comparación equivalente: distinto hardware y motor) |
| **EXP-04** | Formato de almacenamiento (Big Data) | CSV, Parquet y Delta: espacio, escritura, lectura y consultas a 1×, 4× y 8× |

Todos los experimentos siguen el mismo protocolo: **una ejecución de calentamiento descartada y cinco mediciones**, con mediana, desviación estándar y coeficiente de variación (CV).

---

## 7. Resultados principales

**Retrasos (idénticos en BI y Big Data, reconciliados con tolerancia 0.01):**

| Indicador | Valor |
|---|---|
| Total de entregas | 180,519 |
| Entregas tardías | 98,977 (**54.83 %**) |
| Días reales / programados (promedio) | 3.50 / 2.93 |

| Modo de envío | % de entregas tardías |
|---|---|
| First Class | 95.32 |
| Second Class | 76.63 |
| Same Day | 45.74 |
| Standard Class | 38.07 |

Los modos de envío más rápidos (First Class y Second Class) tienen la peor puntualidad, lo que sugiere que los plazos prometidos son poco realistas o que hay un problema en la gestión de las promesas de entrega.

**Calidad de los datos (Big Data, Bronze → Silver):** completitud del 100 % (180,519 filas), 0 claves duplicadas, filas con espacios sobrantes de 21,131 a 0, y estandarización de la variante "EE. UU." en 111,146 registros.

**Formato de almacenamiento (EXP-04, a 8× el volumen):**

| Formato | Tamaño | Mediana de Q1–Q4 |
|---|---|---|
| CSV (esquema explícito) | 785.20 MB | 1.69 s |
| Parquet | 37.59 MB | 0.75 s |
| Delta | 16.68 MB | 0.39 s |

Parquet y Delta ocupan entre un 90 % y un 98 % menos que CSV y responden más rápido. Estas cifras son del entorno de prueba (Databricks Free, cómputo serverless) y no deben extrapolarse a otros volúmenes; el análisis completo está en el informe.

---

## 8. Requisitos y dependencias

**Solución BI**

- SQL Server (la versión utilizada está registrada en el informe, Tabla 6) y SQL Server Management Studio (SSMS).
- Power BI Desktop.
- Windows, con el CSV ubicado en `C:\ETL\`.

**Solución Big Data**

- Cuenta gratuita de **Databricks Free Edition** (cómputo *serverless*; Apache Spark 4.2.0 en la ejecución del equipo).
- Un navegador con conexión a internet. **No se instala nada en la computadora local.**
- Las librerías usadas (PySpark, pandas y MLlib) ya vienen incluidas en Databricks.

---

## 9. Cómo reproducir el proyecto

El informe detalla el procedimiento completo en la sección 4.6. Aquí va el resumen.

<details>
<summary><b>Solución BI (resumen)</b></summary>

1. Descargar el repositorio y el dataset (carpeta `Solucion-de-Big-Data/CSV-Datos-DataCo/` o Kaggle) y ubicar el CSV en `C:\ETL\`. Verificar 180,519 filas y 53 columnas, y conservar una copia original.
2. Ejecutar `SCRIPTS/SCRIPT - Implementacion_SQLServer.sql` para crear `DW_Entregas`.
3. Ejecutar `SCRIPTS/ETL_Proceso_Corregido.sql` y registrar el tiempo y los registros cargados en cada etapa.
4. Reconciliar staging contra hechos (CA-01 y CA-02).
5. Ejecutar `SCRIPTS/Pruebas_DW_Entregas.sql` (Q1–Q4, 1 calentamiento y 5 mediciones).
6. Abrir `Dashboard - PowerBI/Dashboard_Ventas.pbix`, conectarlo a `DW_Entregas` y actualizar el modelo.

</details>

<details>
<summary><b>Solución Big Data (resumen)</b></summary>

1. Crear una cuenta en Databricks Free Edition.
2. Descargar el notebook `Solucion_BigData_DataCo_Medallion.ipynb` y el CSV.
3. En **Catalog → workspace → default**, crear un **Volume** llamado `datos` y subir el CSV.
4. Importar el notebook a Databricks y conectarlo a **Serverless**.
5. Ejecutar las Partes 1 a 8 **celda por celda** (no usar "Run all").
6. Crear los gráficos con el **+** de cada tabla y armar el dashboard.
7. Verificar los resultados esperados: Bronze con 180,519 filas y 55 columnas, Silver con 54 columnas, 22 tablas Gold y reconciliación con BI en `True`.
8. (Opcional) Ejecutar EXP-02 y los notebooks de `Experimentos/`.

El instructivo completo, con los resultados esperados de cada paso, está en `Solucion-de-Big-Data/Procedimiento-Reproducible/`.

</details>

---

## 10. Uso responsable de inteligencia artificial

Se usaron herramientas de IA como apoyo, y todo su resultado fue ejecutado, revisado y contrastado por el equipo:

- **Genie de Databricks:** análisis exploratorio de datos (EDA) y reporte en PDF. Sus cifras se contrastaron con el CSV y se corrigieron las imprecisiones encontradas.
- **Claude (Anthropic):** apoyo en el perfilado, el plan de pruebas, el código de los notebooks de Databricks, el diagrama de arquitectura y borradores de texto.

La declaración completa (herramientas, propósito, verificación, privacidad y limitaciones) está en la sección 5.7 y el Anexo I del informe.

---

## 11. Licencias

| Elemento | Licencia |
|---|---|
| Dataset original (Mendeley Data, v5) | CC BY 4.0 |
| Copia del dataset en Kaggle (la usada en este proyecto) | CC0 1.0 |
| Código del proyecto (scripts SQL y notebooks) | Desarrollado con fines académicos para el curso |

---

## 12. Equipo y control de versiones

**Curso:** Base de Datos Avanzadas y Big Data · NRC 26049 · Período 2026-2
**Docente:** Victor Isaac Chavez Bardales
**Carrera:** Ingeniería de Sistemas Computacionales, Facultad de Ingeniería (Lima, Los Olivos)

| Integrantes |
|---|
| Bello Julca, Kelly Fernanda |
| Coronado Benites, Hade Heli |
| Delgadillo Zelaya, Yobanka Anthonella |
| Huanca Cajahuaringa, Luz Lorena |
| Tejeda Lopez, Dylan David |

**Control de versiones:** Git con la rama `main` como versión de trabajo. Cada entregable queda identificado por el hash de su commit y los resultados se referencian con códigos de evidencia (`E-01`, `E-02`…) usados en el informe, los anexos y este repositorio.
