# End-to-End Retail Sales Data Engineering Pipeline

Medallion ETL pipeline (Bronze -> Silver -> Gold + Quarantine) built with Python, PySpark/Databricks, Snowflake SQL, and Unix Shell Scripting.

## Run & Test

`ash
python src/etl_pipeline.py --batch-date 2026_12_15 --simulate-failure
python src/etl_pipeline.py --batch-date 2026_12_16
python -m pytest -v
`
