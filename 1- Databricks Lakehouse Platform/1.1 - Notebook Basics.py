# Databricks notebook source
# MAGIC %md
# MAGIC # 📓 Aula 1.1 — Notebook Basics, Magic Commands & `dbutils`
# MAGIC
# MAGIC - **📚 Obsidian (`Ctrl+O`):** [[Aula 1.1 - Notebook Basics & dbutils]] · [[1-DEA]] · [[dbutils]] · [[Control Plane]] · [[Data Plane]]
# MAGIC - **⚡ Lembrete-Relâmpago:**
# MAGIC   - Magic commands (`%sql`, `%python`, `%md`, `%fs`, `%sh`) sempre vão na **1ª linha** da célula e valem só para aquela célula.
# MAGIC   - `%run ../Includes/Setup` executa o outro notebook **no mesmo escopo de sessão** (variáveis e funções definidas lá ficam disponíveis aqui).
# MAGIC   - `dbutils.fs.ls()` devolve objetos Python (`FileInfo`), diferente de `%fs ls` que só imprime na UI.
# MAGIC - **🎯 Prova (`main`) vs. Free Edition (`serverless-mode`):** No Free Edition não use `dbfs:/` raiz para gravar arquivos próprios — prefira **Volumes** (`/Volumes/...`). Na prova, `%fs` e `dbutils.fs` ainda aparecem em questões de exploração.
# MAGIC
# MAGIC # COMMAND ----------

print("Hello World!")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT "Hello world from SQL!"

# COMMAND ----------

# MAGIC %md
# MAGIC # Title 1
# MAGIC ## Title 2
# MAGIC ### Title 3
# MAGIC
# MAGIC text with a **bold** and *italicized* in it.
# MAGIC
# MAGIC Ordered list
# MAGIC 1. first
# MAGIC 1. second
# MAGIC 1. third
# MAGIC
# MAGIC Unordered list
# MAGIC * coffee
# MAGIC * tea
# MAGIC * milk
# MAGIC
# MAGIC
# MAGIC Images:
# MAGIC ![Associate-badge](https://www.databricks.com/wp-content/uploads/2022/04/associate-badge-eng.svg)
# MAGIC
# MAGIC And of course, tables:
# MAGIC
# MAGIC | user_id | user_name |
# MAGIC |---------|-----------|
# MAGIC |    1    |    Adam   |
# MAGIC |    2    |    Sarah  |
# MAGIC |    3    |    John   |
# MAGIC
# MAGIC Links (or Embedded HTML): <a href="https://docs.databricks.com/notebooks/notebooks-manage.html" target="_blank"> Managing Notebooks documentation</a>

# COMMAND ----------

# MAGIC %md
# MAGIC > 📚 **Obsidian:** [[Aula 1.1 - Notebook Basics & dbutils]] · [[1-DEA]] — `%run` injeta variáveis/funções no escopo atual (use `./` para mesma pasta ou `../` para subir).
# MAGIC
# MAGIC # COMMAND ----------

# MAGIC %run ../Includes/Setup

# COMMAND ----------

print(full_name)

# COMMAND ----------

# MAGIC %md
# MAGIC > 📚 **Obsidian:** [[dbutils]] · [[Storage Underlying]] — `dbutils.help()` / `dbutils.fs.help()` listam comandos; `display(dbutils.fs.ls(...))` renderiza em tabela interativa.
# MAGIC
# MAGIC # COMMAND ----------

# MAGIC %fs ls '/databricks-datasets'

# COMMAND ----------

dbutils.help()

# COMMAND ----------

dbutils.fs.help()

# COMMAND ----------

files = dbutils.fs.ls('/databricks-datasets')
print(files)

# COMMAND ----------

display(files)
