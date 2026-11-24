# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.finance;
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.finance.raw;

# COMMAND ----------

display(dbutils.fs.ls("/Volumes/workspace/finance/raw/prices"))