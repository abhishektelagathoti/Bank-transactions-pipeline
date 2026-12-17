# Databricks notebook source
# 03_gold
# Purpose: build business-ready tables from the clean silver data.
# Input:   silver_transactions, silver_customers.
# Output:  gold_customer_summary, gold_large_transactions.
# Steps:   LEFT JOIN transactions to customers on customer_id,
#          group to get transaction counts and totals,
#          flag transactions above large_limit.
# Check:   Total amount here should equal the silver transactions total.

# COMMAND ----------

from pyspark.sql import functions as F

silver=spark.table("workspace.bank_demo.silver_transactions")
silver_cus=spark.table("workspace.bank_demo.silver_customers")

large_limit=100000

summary_gold=silver.join(silver_cus,on="customer_id",how="left")

summury=(
    summary_gold.groupBy("customer_id","customer_name","city").agg(
    F.sum("amount").alias("total_amount"),
    F.count("txn_id").alias("txn_count")
 )
)

flagged=summary_gold.filter(F.col("amount") > large_limit)

summury.write.mode("overwrite").option("header",True).option("overwriteSchema",True).saveAsTable("workspace.bank_demo.gold_summury_transactions")
flagged.write.mode("overwrite").option("header",True).option("overwriteSchema",True).saveAsTable("workspace.bank_demo.gold_large_transactions")

display(spark.table("workspace.bank_demo.gold_summury_transactions"))
display(spark.table("workspace.bank_demo.gold_large_transactions"))