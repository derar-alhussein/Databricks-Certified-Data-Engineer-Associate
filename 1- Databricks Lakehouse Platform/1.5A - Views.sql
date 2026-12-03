-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 👁️ Aula 1.5A — Views (Stored, Temp & Global Temp)
-- MAGIC
-- MAGIC - **📚 Obsidian (`Ctrl+O`):** [[Aula 1.5 - Views (Stored, Temp & Global Temp)]] · [[3-DEA]] · [[Atlas/Tecnologia/Databricks/Views|Views]] · [[Revisão-{1~5}-DEA]]
-- MAGIC - **⚡ Lembrete-Relâmpago:**
-- MAGIC   - **Stored View (`CREATE VIEW`):** persiste no Metastore/Catálogo (`isTemporary = false`), visível entre sessões e clusters.
-- MAGIC   - **Temporary View (`CREATE TEMP VIEW`):** existe só na **SparkSession** atual (morre se der detach/restart no notebook ou trocar de notebook).
-- MAGIC   - **Global Temporary View (`CREATE GLOBAL TEMP VIEW`):** fica no schema reservado `global_temp.<nome>`, compartilhada entre notebooks no **mesmo cluster clássico**, e morre ao reiniciar o cluster.
-- MAGIC - **🎯 Prova (`main`) vs. Free Edition (`serverless-mode`):** **Global Temp Views NÃO são suportadas em Serverless Compute** (por isso estão comentadas abaixo), **mas caem na prova**! Memorize: consulta sempre com `global_temp.<view>` e `SHOW TABLES IN global_temp`.
-- MAGIC
-- MAGIC -- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Preparing Sample Data

-- COMMAND ----------

--USE CATALOG hive_metastore;

CREATE TABLE IF NOT EXISTS smartphones
(id INT, name STRING, brand STRING, year INT);

INSERT INTO smartphones
VALUES (1, 'iPhone 14', 'Apple', 2022),
      (2, 'iPhone 13', 'Apple', 2021),
      (3, 'iPhone 6', 'Apple', 2014),
      (4, 'iPad Air', 'Apple', 2013),
      (5, 'Galaxy S22', 'Samsung', 2022),
      (6, 'Galaxy Z Fold', 'Samsung', 2022),
      (7, 'Galaxy S9', 'Samsung', 2016),
      (8, '12 Pro', 'Xiaomi', 2022),
      (9, 'Redmi 11T Pro', 'Xiaomi', 2022),
      (10, 'Redmi Note 11', 'Xiaomi', 2021)

-- COMMAND ----------

SHOW TABLES

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Creating Stored Views

-- COMMAND ----------

CREATE VIEW view_apple_phones
AS  SELECT * 
    FROM smartphones 
    WHERE brand = 'Apple';

-- COMMAND ----------

SELECT * FROM view_apple_phones;

-- COMMAND ----------

SHOW TABLES;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## Creating Temporary Views

-- COMMAND ----------

CREATE TEMP VIEW temp_view_phones_brands
AS  SELECT DISTINCT brand
    FROM smartphones;

SELECT * FROM temp_view_phones_brands;

-- COMMAND ----------

SHOW TABLES;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## Creating Global Temporary Views

-- COMMAND ----------

-- Note: GLOBAL TEMPORARY VIEW is not supported on serverless compute.

--CREATE GLOBAL TEMP VIEW global_temp_view_latest_phones
--AS SELECT * FROM smartphones
--    WHERE year > 2020
--    ORDER BY year DESC;

-- COMMAND ----------

--SELECT * FROM global_temp.global_temp_view_latest_phones;

-- COMMAND ----------

--SHOW TABLES;

-- COMMAND ----------

--SHOW TABLES IN global_temp;

-- COMMAND ----------

SHOW TABLES
