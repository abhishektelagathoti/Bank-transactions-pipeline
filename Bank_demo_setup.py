# Databricks notebook source
# Bank_demo_setup
# Purpose: create the schema and volume, and generate FAKE bank data
#          (transactions and customers) as CSV files.
# Output:  CSV folders "transactions" and "customers" in the volume.
# Note:    Practice data only. Includes deliberate problems (duplicates,
#          missing and negative amounts, messy names) for later cleaning.
#          Run once; not part of the scheduled Job.

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.bank_demo")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.bank_demo.files")
base_path="volumes/workspace/bank_demo/files"

# COMMAND ----------

data = [
    ("T001", "C001", "FAKE-1111", 500, "2026-12-01"),
    ("T002", "C002", "FAKE-2222", 1200, "2026-12-01"),
    ("T002", "C002", "FAKE-2222", 1200, "2026-12-01"),
    ("T003", "C003", "FAKE-3333", None, "2026-12-02"),
    ("T004", "C001", "FAKE-1111", 950000, "2026-12-02"),
]
columns = ["txn_id", "customer_id", "account_no", "amount", "txn_date"]

customers = [
    ("C001", "Asha Rao", "Mumbai"),
    ("C002", "Ravi Iyer", "Chennai"),
    ("C003", "Meera Shah", "Delhi"),
    (None,"abhi","guntur")
]
customer_columns=["customer_id","customer_name","city"]

# COMMAND ----------

base_path = "/Volumes/workspace/bank_demo/files"
df=spark.createDataFrame(data,columns)
customer_df=spark.createDataFrame(customers,customer_columns)

df.write.mode("overwrite").option("header",True).csv(base_path+"/transactions")
customer_df.write.mode("overwrite").option("header",True).csv(base_path + "/customers")