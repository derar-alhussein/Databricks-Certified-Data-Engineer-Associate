-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 🧱 Aula 1.2 — Understanding Delta Tables & `_delta_log`
-- MAGIC
-- MAGIC - **📚 Obsidian (`Ctrl+O`):** [[Aula 1.2 - Understanding Delta Tables]] · [[2-DEA]] · [[Delta Lake]] · [[Delta Internals - Delta Log Transactions, JSON Commits and Parquet Checkpoints]] · [[Delta Mutability - UPDATE Internals, Copy-on-Write and Deletion Vectors]]
-- MAGIC - **⚡ Lembrete-Relâmpago:**
-- MAGIC   - No Databricks Runtime moderno, `CREATE TABLE` já usa **Delta Lake por padrão** (não precisa escrever `USING DELTA`).
-- MAGIC   - Toda escrita/update gera um arquivo JSON sequencial em `_delta_log/` (`000000...json`) com garantias **ACID** e **OCC** ([[Concurrency Control - Optimistic Concurrency Control (OCC) vs Table Locking]]).
-- MAGIC   - `DESCRIBE DETAIL` mostra metadados físicos (`format`, `location`, `numFiles`, `sizeInBytes`); `DESCRIBE HISTORY` mostra o log de versões.
-- MAGIC - **🎯 Prova (`main`) vs. Free Edition (`serverless-mode`):** No Free Edition não existe `hive_metastore` nem `%fs ls` em Managed Tables do Unity Catalog (o `USE CATALOG hive_metastore` e `%fs` abaixo estão comentados por isso).
-- MAGIC
-- MAGIC -- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Creating Delta Lake Tables

-- COMMAND ----------

CREATE TABLE employees
  (id INT, name STRING, salary DOUBLE);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ## Catalog Explorer
-- MAGIC
-- MAGIC Check the created **employees** table in the **Catalog** explorer.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Inserting Data

-- COMMAND ----------

INSERT INTO employees
VALUES 
  (1, "Adam", 3500.0),
  (2, "Sarah", 4020.5);

INSERT INTO employees
VALUES
  (3, "John", 2999.3),
  (4, "Thomas", 4000.3);

INSERT INTO employees
VALUES
  (5, "Anna", 2500.0);

INSERT INTO employees
VALUES
  (6, "Kim", 6200.3)

-- COMMAND ----------

SELECT * FROM employees

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Exploring Table Metadata
-- MAGIC > 📚 **Obsidian:** [[Delta Internals - Delta Log Transactions, JSON Commits and Parquet Checkpoints]] — Compare `numFiles` antes e depois de `INSERT` / `UPDATE`.
-- MAGIC
-- MAGIC -- COMMAND ----------

DESCRIBE DETAIL employees

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Exploring Table Directory

-- COMMAND ----------

--%fs ls '/path/to/employees'

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Updating Table
-- MAGIC > 📚 **Obsidian:** [[Delta Mutability - UPDATE Internals, Copy-on-Write and Deletion Vectors]] — Em tabelas Delta sem Deletion Vectors, `UPDATE` funciona por **Copy-on-Write**: reescreve o arquivo Parquet afetado em um novo arquivo e marca o antigo como removido no `_delta_log`.
-- MAGIC
-- MAGIC -- COMMAND ----------

UPDATE employees 
SET salary = salary + 100
WHERE name LIKE "A%"

-- COMMAND ----------

SELECT * FROM employees

-- COMMAND ----------

--%fs ls '/path/to/employees'

-- COMMAND ----------

DESCRIBE DETAIL employees

-- COMMAND ----------

SELECT * FROM employees

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Exploring Table History
-- MAGIC > 📚 **Obsidian:** [[Delta Internals - Delta Log Transactions, JSON Commits and Parquet Checkpoints]] — Cada transação (inclusive `CREATE`, `INSERT`, `UPDATE`) vira uma versão (`version`) consultável com `DESCRIBE HISTORY`.
-- MAGIC
-- MAGIC -- COMMAND ----------

DESCRIBE HISTORY employees

-- COMMAND ----------

--%fs ls '/path/to/employees/_delta_log'

-- COMMAND ----------

--%fs head '/path/to/employees/_delta_log/00000000000000000005.json'

-- COMMAND ----------


