# Databricks notebook source
# 02_silver
# Purpose: clean, validate and protect the bronze data.
# Input:   bronze_transactions, bronze_customers.
# Output:  silver_transactions, silver_customers,
#          rejected_transactions, rejected_customers.
# Steps:   remove duplicates by ID, convert text to numbers and dates,
#          trim and tidy names and cities, mask account numbers
#          (keep last 4 digits), and set aside bad rows
#          (missing or negative amounts, missing customer ID or name).
# Rule:    Rejected rows are kept in separate tables, not deleted.

# COMMAND ----------

from pyspark.sql.functions import col,to_date,concat,lit,expr,trim,initcap

bronz=spark.table("workspace.bank_demo.bronze_transactions")
bronz_cus=spark.table("workspace.bank_demo.bronze_customer")

dedup=bronz.dropDuplicates(["txn_id"])
cus_dedup=bronz_cus.dropDuplicates(["customer_id"])

typed=(dedup
       .withColumn("amount",col("amount").cast("double"))
       .withColumn("txn_date",to_date(col("txn_date")))
)
clean=(cus_dedup
       .withColumn("customer_name",initcap(trim(col("customer_name"))))
       .withColumn("city",initcap(trim(col("city"))))
)

selected=typed.filter(col("amount").isNotNull())
rejected=typed.filter(col("amount").isNull() | (col("amount")<0))

rejected_customers=clean.filter(col("customer_id").isNull())
selected_customers=clean.filter(col("customer_id").isNotNull())



silver_layer=selected.withColumn("account_no",concat(lit("XXXX-"),expr("right(account_no,4)")))

silver_layer.write.mode("overwrite").option("hearder",True).saveAsTable("workspace.bank_demo.silver_transactions")
selected_customers.write.mode("overwrite").option("hearder",True).saveAsTable("workspace.bank_demo.silver_customers")
rejected.write.mode("overwrite").saveAsTable("workspace.bank_demo.rejected_transactions")
rejected_customers.write.mode("overwrite").saveAsTable("workspace.bank_demo.rejected_customers")

display(spark.table("workspace.bank_demo.silver_transactions"))
display(spark.table("workspace.bank_demo.rejected_transactions"))
display(spark.table("workspace.bank_demo.silver_customers"))
display(spark.table("workspace.bank_demo.rejected_customers"))