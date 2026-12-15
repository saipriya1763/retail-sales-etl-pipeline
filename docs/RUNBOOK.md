# Operational Runbook: Retail Sales ETL Pipeline
- Bronze (`data/bronze/`): Raw CSVs with `_ingested_at` and `_source_file`.
- Silver (`data/silver/` & `data/quarantine/`): Deduplicated, date-normalized, and validated records; bad rows quarantined with `rejection_reason`.
- Gold (`data/gold/`): Star-schema tables (`DIM_CUSTOMERS`, `DIM_PRODUCTS`, `FACT_SALES`), aggregations, and `ETL_AUDIT_LOG` reconciliation.
