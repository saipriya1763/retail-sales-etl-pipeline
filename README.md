# End-to-End Retail Sales Data Engineering Pipeline

An automated ETL pipeline implementing the **Medallion Architecture (Bronze → Silver → Gold + Quarantine)** using **Python, PySpark/Databricks, Snowflake SQL, and Unix Shell Scripting**.

## Architecture & Workflow

```text
Raw CSV Feeds (Customers, Products, Sales)
   │
   ▼
Bronze Layer  ──► Raw immutable data + UTC ingestion timestamps & source lineage
   │
   ▼
Silver Layer  ──► Deduplication, date normalization, amount & FK validation
   ├──► Quarantine Layer  ──► Rejected rows with explicit rejection_reason tags
   └──► Gold Layer        ──► Star-schema Dimensions/Facts + store aggregations
                               │
                               ▼
                    Snowflake SQL / Warehouse & ETL_AUDIT_LOG Reconciliation
