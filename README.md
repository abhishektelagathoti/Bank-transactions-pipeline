Bank Transactions Pipeline

A practice data engineering project built on fake bank data. It cleans raw transactions and customer records, protects account numbers and flags unusual payments.

Layers

Bronze: raw CSV data saved as Delta tables, unchanged, with a load timestamp.
Silver: removes duplicates, converts types, tidies names and cities, masks account numbers, and sets aside bad rows (missing or negative amounts, missing customer details) in separate rejected tables.
Gold: joins transactions with customers to give customer summaries and a list of large transactions.

Tools: Databricks, PySpark, Delta tables, Databricks Jobs

Run order: 00_setup (once), then 01_bronze, 02_silver, 03_gold as a Job.

Note: All data is made up for learning. No real customer or client data is used.

Next step: move the pipeline to Azure, with Data Factory bringing in the files.
