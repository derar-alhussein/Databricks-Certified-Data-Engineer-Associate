-- Databricks notebook source
-- MAGIC %md
-- MAGIC ## Lab: Databases and Tables on Databricks
-- MAGIC - **📚 Obsidian (`Ctrl+O`):** [[Aula 1.4 - Databases and Tables on Databricks]] · [[3-DEA]] · [[Metastore]] · [[Storage Underlying]] · [[Volumes, External Locations e Storage Credentials no Unity Catalog]]
-- MAGIC - **Protocolo 3 Níveis:** 1) Escreva à mão (~2 min) → 2) Abra `<details>` ou busque a `[[Nota]]` no Obsidian → 3) Registre dúvidas em `[[Guia - Curso Derar Pratico]]`.
-- MAGIC - **⚠️ Nota Free Edition:** Se você **não** tiver um bucket S3 + External Location configurados, pule a célula `CREATE CATALOG demo_cat` e pratique **Q1 (`movies_managed`)**, **Q4 (drop managed)** e **Q5 (`CREATE SCHEMA db_cinema`)** direto no catálogo padrão (`workspace`). External Tables (`Q2`, `Q3`, `Q6`) ficam para revisão teórica no Obsidian.
-- MAGIC
-- MAGIC -- COMMAND ----------

-- MAGIC %md
-- MAGIC To create external tables in Databricks Express or Free Edition, you first need to set up a connection to an Amazon S3 bucket to store the table data.
-- MAGIC
-- MAGIC - Step 1: Create an S3 bucket in your AWS account
-- MAGIC - Step 2: Configure [External Location](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/external-locations#-option-1-create-an-external-location-for-an-s3-bucket-using-an-aws-cloudformation-template) object in this workspace to connect your S3 bucket to Databricks
-- MAGIC - Step 3: In the cells below, replace _&lt;BUCKET&gt;_ with the name of your S3 bucket, and then proceed to run them.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### Setting the default catalog
-- MAGIC
-- MAGIC Run the cell below to create and set the current catalog

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS demo_cat
MANAGED LOCATION 's3://<BUCKET>';

USE CATALOG demo_cat;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### Q1 - Creating managed table
-- MAGIC
-- MAGIC In the default database, create a managed table named **movies_managed** that has the following schema:
-- MAGIC
-- MAGIC
-- MAGIC | Column Name | Column Type |
-- MAGIC | --- | --- |
-- MAGIC | title | STRING |
-- MAGIC | category | STRING |
-- MAGIC | length | FLOAT |
-- MAGIC | release_date | DATE |
-- MAGIC
-- MAGIC > 📚 **Revisar:** [[Aula 1.4 - Databases and Tables on Databricks]] · [[3-DEA]]
-- MAGIC > <details><summary>💡 Dica Nível 1 (Sem Spoiler)</summary>Use DDL SQL padrão <code>CREATE TABLE ... (...)</code> <b>sem</b> cláusula <code>LOCATION</code>.</details>

-- COMMAND ----------

--------------------

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Review the extended metadata information of the table, and verify that:
-- MAGIC 1. The table type is Managed
-- MAGIC 1. The table is located under the default hive directory

-- COMMAND ----------

DESCRIBE EXTENDED movies_managed

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### Q2 - Creating external table
-- MAGIC
-- MAGIC In the default database, create an external Delta table named **actors_external**, and located under the directory:
-- MAGIC **s3://&lt;BUCKET&gt;/external_storage/actors_external**
-- MAGIC
-- MAGIC The schema for the table:
-- MAGIC
-- MAGIC | Column Name | Column Type |
-- MAGIC | --- | --- |
-- MAGIC | actor_id | INT |
-- MAGIC | name | STRING |
-- MAGIC | nationality | STRING |
-- MAGIC
-- MAGIC > 📚 **Revisar:** [[Volumes, External Locations e Storage Credentials no Unity Catalog]] · [[3-DEA]]
-- MAGIC > <details><summary>💡 Dica Nível 1 (Sem Spoiler)</summary>Mesma sintaxe de criação de tabela, adicionando a cláusula que aponta o caminho físico no cloud storage.</details>

-- COMMAND ----------

--------------------

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### Q3- Checking table metadata
-- MAGIC
-- MAGIC Review the extended metadata information of the table, and verify that:
-- MAGIC 1. The table type is External
-- MAGIC 1. The table is located under the directory: **s3://&lt;BUCKET&gt;/external_storage/actors_external**

-- COMMAND ----------

DESCRIBE EXTENDED actors_external

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### Q4- Dropping manged table
-- MAGIC
-- MAGIC Drop the manged table **movies_managed** 
-- MAGIC
-- MAGIC > 📚 **Revisar:** [[Aula 1.4 - Databases and Tables on Databricks]] · [[3-DEA]]
-- MAGIC > <details><summary>💡 Dica Nível 1 (Sem Spoiler)</summary>Comando DDL de remoção de tabela (lembre: em Managed Table apaga metadados + arquivos; em External Table apaga só os metadados).</details>

-- COMMAND ----------

--------------------

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Check that the directory of the managed table has been deleted
-- MAGIC

-- COMMAND ----------

-- MAGIC %fs ls 'dbfs:/user/hive/warehouse/movies_managed'

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### Q4- Drop external table
-- MAGIC
-- MAGIC Drop the external table **actors_external** 

-- COMMAND ----------

DROP TABLE actors_external

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Check that the directory of the external table has **Not** been deleted

-- COMMAND ----------

-- MAGIC %fs ls 'dbfs:/mnt/demo/actors_external'

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### Q5- Creating new schema
-- MAGIC
-- MAGIC Create a new schema named **db_cinema**
-- MAGIC
-- MAGIC > 📚 **Revisar:** [[3-DEA]] · [[Metastore]]
-- MAGIC > <details><summary>💡 Dica Nível 1 (Sem Spoiler)</summary><code>CREATE SCHEMA</code> e <code>CREATE DATABASE</code> são equivalentes.</details>

-- COMMAND ----------

--------------------

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Use the new schema to create the below **movies** table
-- MAGIC
-- MAGIC > <details><summary>💡 Dica Nível 1 (Sem Spoiler)</summary>Qual comando DDL define o schema ativo da sessão antes de criar a tabela?</details>

-- COMMAND ----------

--------------------


CREATE TABLE movies
  (title STRING, category STRING, length INT, release_date DATE);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### Q6- Creating new schema in custom location
-- MAGIC
-- MAGIC Create a new schema named **cinema_custom** in the directory: **s3://&lt;BUCKET&gt;/custom_schemas**
-- MAGIC
-- MAGIC > 📚 **Revisar:** [[Aula 1.4 - Databases and Tables on Databricks]] · [[Unity Catalog]]
-- MAGIC > <details><summary>💡 Dica Nível 1 (Sem Spoiler)</summary>No Unity Catalog (Free Edition), schemas usam <code>MANAGED LOCATION '...'</code>; no Hive Metastore legado (prova <code>main</code>), usa-se <code>LOCATION '...'</code>.</details>

-- COMMAND ----------

--------------------

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Use the new schema to create the below **movies** table

-- COMMAND ----------

USE cinema_custom;

CREATE TABLE movies
  (title STRING, category STRING, length INT, release_date DATE);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC Finally, review the extended metadata information of the table **movies**, and verify that:
-- MAGIC
-- MAGIC 1. The table type is Managed
-- MAGIC 1. The table is located in the new database defined under the custom location

-- COMMAND ----------

DESCRIBE EXTENDED movies
