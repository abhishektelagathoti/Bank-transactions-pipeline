## Bank Transactions Pipeline

A practice data engineering project built on fake bank data. It cleans raw transactions and customer records, protects account numbers and flags unusual payments.

Layers
It follows **medallion architecture**
- Bronze: raw CSV data saved as Delta tables, unchanged, with a load timestamp.
- Silver: removes duplicates, converts types, tidies names and cities, masks account numbers, and sets aside bad rows (missing or negative amounts, missing customer details) in separate rejected tables.
- Gold: joins transactions with customers to give customer summaries and a list of large transactions.

Tools: Databricks, PySpark, Delta tables, Databricks Jobs

Run order: Bank_demo_setup (once), then Bank_demo_bronze, Bank_demo_silver, Bank_demo_gold as a Job.

Note: All data is made up for learning. No real customer or client data is used.

