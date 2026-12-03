-- Databricks notebook source
-- MAGIC %md
-- MAGIC # ⚡ Aula 1.3 — Advanced Delta Lake Features (Time Travel, `OPTIMIZE`, `ZORDER`, `VACUUM`)
-- MAGIC
-- MAGIC - **📚 Obsidian (`Ctrl+O`):** [[Aula 1.3 - Advanced Delta Lake Features]] · [[2-DEA]] · [[Delta File Layout - OPTIMIZE, ZORDER and Small Files Compaction]] · [[Delta Lake]] · [[Revisão-{1~5}-DEA]]
-- MAGIC - **⚡ Lembrete-Relâmpago:**
-- MAGIC   - **Time Travel:** `VERSION AS OF n` ou `tabela@vn` (e `TIMESTAMP AS OF '...'`); `RESTORE TABLE t TO VERSION AS OF n` reverte o estado criando uma nova versão no log.
-- MAGIC   - **`OPTIMIZE` + `ZORDER BY`:** compacta arquivos pequenos (~1 GB alvo) e co-localiza colunas para **data skipping** (estatísticas min/max nas **32 primeiras colunas** por padrão).
-- MAGIC   - **`VACUUM`:** remove fisicamente arquivos Parquet antigos fora da retenção padrão de **7 dias** (`168 hours`) — após `VACUUM`, Time Travel para essas versões antigas falha!
-- MAGIC - **🎯 Prova (`main`) vs. Free Edition (`serverless-mode`):** Na prova, `VACUUM ... RETAIN 0 HOURS` exige `SET spark.databricks.delta.retentionDurationCheck.enabled = false`. No Serverless, `spark.conf` é bloqueado e usa-se `ALTER TABLE ... SET TBLPROPERTIES ('delta.deletedFileRetentionDuration'='interval 0 hours')`.
-- MAGIC
-- MAGIC -- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## Delta Time Travel

-- COMMAND ----------

--USE CATALOG hive_metastore

-- COMMAND ----------

DESCRIBE HISTORY employees

-- COMMAND ----------

SELECT * 
FROM employees VERSION AS OF 4

-- COMMAND ----------

SELECT * FROM employees@v4

-- COMMAND ----------

DELETE FROM employees

-- COMMAND ----------

SELECT * FROM employees

-- COMMAND ----------

DESCRIBE HISTORY employees

-- COMMAND ----------

RESTORE TABLE employees TO VERSION AS OF 6

-- COMMAND ----------

SELECT * FROM employees

-- COMMAND ----------

DESCRIBE HISTORY employees

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## OPTIMIZE Command
-- MAGIC > 📚 **Obsidian:** [[Delta File Layout - OPTIMIZE, ZORDER and Small Files Compaction]] — `OPTIMIZE` resolve o *small file problem*; `ZORDER BY` ordena fisicamente os dados via curvas de preenchimento para pular arquivos na leitura.
-- MAGIC
-- MAGIC -- COMMAND ----------

DESCRIBE DETAIL employees

-- COMMAND ----------

-- Note: The following command has no effect in this case, as an optimization operation was automatically executed on the table in version 6.
OPTIMIZE employees
ZORDER BY id

-- COMMAND ----------

DESCRIBE DETAIL employees

-- COMMAND ----------

DESCRIBE HISTORY employees

-- COMMAND ----------

--%fs ls '/path/to/employees'

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## VACUUM Command
-- MAGIC > 📚 **Obsidian:** [[Aula 1.3 - Advanced Delta Lake Features]] · [[Revisão-{1~5}-DEA]] — Retenção padrão = **7 dias**. Nunca rode `VACUUM 0 HOURS` em produção (risco de quebrar leituras concorrentes e perder Time Travel).
-- MAGIC
-- MAGIC -- COMMAND ----------

VACUUM employees

-- COMMAND ----------

--%fs ls '/path/to/employees'

-- COMMAND ----------

VACUUM employees RETAIN 0 HOURS

-- COMMAND ----------

-- Note: The retentionDurationCheck configuration is not available on Serverless compute
-- SET spark.databricks.delta.retentionDurationCheck.enabled = false;

-- Instead, use table properties
ALTER TABLE employees SET TBLPROPERTIES ('delta.deletedFileRetentionDuration'='interval 0 hours')

-- COMMAND ----------

VACUUM employees RETAIN 0 HOURS

-- COMMAND ----------

--%fs ls '/path/to/employees'

-- COMMAND ----------

-- Note: You may still see results due to a cached version of the table in the serverless compute environment
SELECT * FROM employees@v1

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## Dropping Tables

-- COMMAND ----------

DROP TABLE employees

-- COMMAND ----------

SELECT * FROM employees

-- COMMAND ----------

--%fs ls '/path/to/employees'
