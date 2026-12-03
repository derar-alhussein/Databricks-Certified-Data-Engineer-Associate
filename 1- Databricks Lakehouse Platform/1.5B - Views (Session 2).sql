-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 👁️ Aula 1.5B — Views (Session 2: Testando Escopo Entre Notebooks)
-- MAGIC
-- MAGIC - **📚 Obsidian (`Ctrl+O`):** [[Aula 1.5 - Views (Stored, Temp & Global Temp)]] · [[Atlas/Tecnologia/Databricks/Views|Views]]
-- MAGIC - **⚡ Lembrete-Relâmpago:** Em outro notebook (nova **SparkSession**), `SHOW TABLES` ainda enxerga a **Stored View** (`view_apple_phones`), **não** enxerga a `TEMP VIEW`, e em clusters clássicos enxergaria a `GLOBAL TEMP VIEW` via `global_temp.<view>`.
-- MAGIC
-- MAGIC -- COMMAND ----------

--USE CATALOG hive_metastore;

-- COMMAND ----------

SHOW TABLES;

-- COMMAND ----------

--SHOW TABLES IN global_temp;

-- COMMAND ----------

--SELECT * FROM global_temp.global_temp_view_latest_phones;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## Dropping Views

-- COMMAND ----------

DROP TABLE smartphones;

DROP VIEW view_apple_phones;
--DROP VIEW global_temp.global_temp_view_latest_phones;

-- COMMAND ----------


