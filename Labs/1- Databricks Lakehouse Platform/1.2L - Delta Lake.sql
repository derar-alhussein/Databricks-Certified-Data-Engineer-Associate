-- Databricks notebook source
-- MAGIC %md
-- MAGIC
-- MAGIC ## Lab: Delta Lake
-- MAGIC - **📚 Obsidian (`Ctrl+O`):** [[Aula 1.2 - Understanding Delta Tables]] · [[2-DEA]] · [[Delta Lake]] · [[Delta Internals - Delta Log Transactions, JSON Commits and Parquet Checkpoints]]
-- MAGIC - **Protocolo 3 Níveis:** 1) Escreva à mão (~2 min) → 2) Abra `<details>` ou busque a `[[Nota]]` no Obsidian → 3) Registre dúvidas em `[[Guia - Curso Derar Pratico]]`.
-- MAGIC
-- MAGIC -- COMMAND ----------

-- MAGIC %md
-- MAGIC #### Creating a Delta Table 
-- MAGIC
-- MAGIC Run the cell below to create the **persons** Delta Table, and apply some operations on it.

-- COMMAND ----------

--USE CATALOG hive_metastore;

CREATE OR REPLACE TABLE persons
  (id INT, name STRING, age INT);

INSERT INTO persons
VALUES 
  (1, "Tom", 18),
  (2, "Kumar", 25);

INSERT INTO persons
VALUES 
  (3, "Ali", 50),
  (4, "Sandra", 35);

INSERT INTO persons
VALUES 
  (5, "Eric", 28),
  (6, "Salma", 42);

UPDATE persons 
SET age = age + 10
WHERE id = 1;

DELETE FROM persons
WHERE name = "Eric";

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### Q1 - Querying Delta Lake table
-- MAGIC
-- MAGIC Query the data in the **persons** table using **SELECT** statement
-- MAGIC
-- MAGIC > 📚 **Revisar:** [[Aula 1.2 - Understanding Delta Tables]]
-- MAGIC > <details><summary>💡 Dica Nível 1 (Sem Spoiler)</summary>Consulta SQL padrão selecionando todas as colunas da tabela criada na célula anterior.</details>

-- COMMAND ----------

--------------------

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### Q2 - Checking table history
-- MAGIC
-- MAGIC Review the history of the table transactions using the **DESCRIBE HISTORY** command
-- MAGIC
-- MAGIC > 📚 **Revisar:** [[Delta Internals - Delta Log Transactions, JSON Commits and Parquet Checkpoints]] · [[2-DEA]]
-- MAGIC > <details><summary>💡 Dica Nível 1 (Sem Spoiler)</summary>Comando de 2 palavras-chave + nome da tabela que lê as versões registradas no <code>_delta_log</code>.</details>

-- COMMAND ----------

--------------------

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### Q3- Checking table metadata
-- MAGIC
-- MAGIC Review the basic metadata information of the table using the **DESCRIBE DETAIL** command
-- MAGIC
-- MAGIC > 📚 **Revisar:** [[Aula 1.2 - Understanding Delta Tables]] · [[Delta Lake]]
-- MAGIC > <details><summary>💡 Dica Nível 1 (Sem Spoiler)</summary>Comando que mostra <code>format</code>, <code>location</code>, <code>numFiles</code> e <code>sizeInBytes</code> da tabela.</details>

-- COMMAND ----------

--------------------
