# Databricks notebook source
# 01_bronze
# Purpose: load the raw CSV files into Delta tables, unchanged.
# Input:   CSV folders "transactions" and "customers".
# Output:  bronze_transactions, bronze_customers (plus a loaded_at timestamp).
# Rule:    No cleaning here. Bronze keeps data exactly as it arrived,
#          so later layers can always be rebuilt from it.

# COMMAND ----------

from pyspark.sql.functions import current_timestamp

base_path = "/Volumes/workspace/bank_demo/files"

df=spark.read.option("header",True).csv(base_path+"/transactions")

bronze_df=df.withColumn("Loaded_at",current_timestamp())

bronze_df.write.mode("overwrite").option("header",True).saveAsTable("workspace.bank_demo.bronze_transactions")

# COMMAND ----------

cus_df=spark.read.option("header",True).csv(base_path +"/customers")
bronz_customer_df=cus_df.withColumn("Loaded_at_c",current_timestamp())

bronz_customer_df.write.mode("overwrite").option("header",True).option("overwriteSchema",True).saveAsTable("workspace.bank_demo.bronze_customer")