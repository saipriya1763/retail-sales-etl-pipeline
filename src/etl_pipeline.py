import os, sys, json, time, sqlite3, logging, argparse
from datetime import datetime, timezone
import pandas as pd

os.makedirs("logs", exist_ok=True)
log_filename = f"logs/pipeline_{datetime.now().strftime('%Y%m%d')}.log"
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(log_filename, encoding="utf-8"),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger("RetailETL")

WATERMARK_FILE = "logs/watermark_state.json"
WAREHOUSE_DB = "data/gold/snowflake_local_sim.db"

def load_watermark():
    if os.path.exists(WATERMARK_FILE):
        with open(WATERMARK_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    return {"last_processed_batch": None, "processed_files": []}

def save_watermark(state):
    with open(WATERMARK_FILE, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2)

def standardize_date(val):
    if pd.isna(val):
        return None
    s = str(val).strip()
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%d-%m-%Y", "%Y/%m/%d"):
        try:
            return datetime.strptime(s, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return None

def ingest_bronze(batch_date, incremental=False):
    logger.info(f"[BRONZE] Starting raw ingestion for batch: {batch_date}")
    watermark = load_watermark()
    raw_files = {
        "customers": f"data/raw/customers_{batch_date}.csv",
        "products": f"data/raw/products_{batch_date}.csv",
        "sales": f"data/raw/sales_{batch_date}.csv"
    }
    for name, path in raw_files.items():
        if not os.path.exists(path):
            raise FileNotFoundError(f"Missing source file: {path}")
        if incremental and path in watermark["processed_files"]:
            logger.info(f"[BRONZE] Skipping already processed file: {path}")

    ingest_ts = datetime.now(timezone.utc).isoformat()
    bronze_dfs = {}
    for name, path in raw_files.items():
        df = pd.read_csv(path)
        df["_ingested_at"] = ingest_ts
        df["_source_file"] = os.path.basename(path)
        bronze_out = f"data/bronze/{name}_bronze_{batch_date}.csv"
        df.to_csv(bronze_out, index=False)
        bronze_dfs[name] = df
        logger.info(f"[BRONZE] Landed {len(df)} raw records -> {bronze_out}")
    return bronze_dfs, raw_files

def transform_and_validate_silver(bronze_dfs, batch_date):
    logger.info("[SILVER] Starting data cleaning, standardization & quality validation")
    dq_metrics = {
        "batch_date": batch_date,
        "execution_timestamp": datetime.now(timezone.utc).isoformat(),
        "tables": {}
    }

    cust = bronze_dfs["customers"].copy()
    raw_cust_count = len(cust)
    cust = cust.drop_duplicates(subset=["customer_id"], keep="first")
    cust["email"] = cust["email"].fillna("unknown@retail.local")
    cust["signup_date"] = cust["signup_date"].apply(standardize_date)
    cust_valid = cust[cust["customer_id"].notna()].copy()
    cust_valid.to_csv(f"data/silver/customers_silver_{batch_date}.csv", index=False)
    dq_metrics["tables"]["customers"] = {
        "raw_count": raw_cust_count,
        "valid_count": len(cust_valid),
        "duplicates_removed": raw_cust_count - len(cust)
    }

    prod = bronze_dfs["products"].copy()
    raw_prod_count = len(prod)
    prod = prod.drop_duplicates(subset=["product_id"], keep="first")
    prod_valid = prod[(prod["product_id"].notna()) & (prod["unit_price"] > 0)].copy()
    prod_valid.to_csv(f"data/silver/products_silver_{batch_date}.csv", index=False)
    dq_metrics["tables"]["products"] = {
        "raw_count": raw_prod_count,
        "valid_count": len(prod_valid),
        "rejected_count": raw_prod_count - len(prod_valid)
    }

    sales = bronze_dfs["sales"].copy()
    raw_sales_count = len(sales)
    sales["transaction_date"] = sales["transaction_date"].apply(standardize_date)

    dup_mask = sales.duplicated(subset=["transaction_id"], keep="first")
    duplicates_df = sales[dup_mask].copy()
    duplicates_df["rejection_reason"] = "DUPLICATE_TRANSACTION_ID"

    dedup_sales = sales[~dup_mask].copy()
    valid_cust_ids = set(cust_valid["customer_id"])
    valid_prod_ids = set(prod_valid["product_id"])

    def get_rejection_reason(row):
        if pd.isna(row["transaction_id"]) or pd.isna(row["customer_id"]) or pd.isna(row["product_id"]):
            return "MISSING_MANDATORY_KEY"
        if row["quantity"] <= 0 or row["total_amount"] <= 0:
            return "INVALID_NEGATIVE_OR_ZERO_AMOUNT"
        if row["customer_id"] not in valid_cust_ids:
            return "ORPHAN_CUSTOMER_FK"
        if row["product_id"] not in valid_prod_ids:
            return "ORPHAN_PRODUCT_FK"
        if pd.isna(row["transaction_date"]):
            return "INVALID_DATE_FORMAT"
        return None

    dedup_sales["rejection_reason"] = dedup_sales.apply(get_rejection_reason, axis=1)
    invalid_rules_df = dedup_sales[dedup_sales["rejection_reason"].notna()].copy()
    valid_sales = dedup_sales[dedup_sales["rejection_reason"].isna()].drop(columns=["rejection_reason"]).copy()

    quarantine_df = pd.concat([duplicates_df, invalid_rules_df], ignore_index=True)
    quarantine_path = f"data/quarantine/sales_rejected_{batch_date}.csv"
    quarantine_df.to_csv(quarantine_path, index=False)

    silver_sales_path = f"data/silver/sales_silver_{batch_date}.csv"
    valid_sales.to_csv(silver_sales_path, index=False)

    dq_metrics["tables"]["sales"] = {
        "raw_count": raw_sales_count,
        "valid_count": len(valid_sales),
        "quarantined_count": len(quarantine_df),
        "duplicates_removed": len(duplicates_df),
        "rule_violations": len(invalid_rules_df)
    }
    logger.info(f"[SILVER] Sales validated: {len(valid_sales)} valid | {len(quarantine_df)} quarantined -> {quarantine_path}")
    return cust_valid, prod_valid, valid_sales, dq_metrics

def build_gold_and_load_warehouse(cust_df, prod_df, sales_df, batch_date, simulate_failure=False):
    logger.info("[GOLD] Building star-schema fact & dimension tables")
    if simulate_failure:
        logger.error("[CRITICAL] Simulated Warehouse Connection Timeout during Gold Load!")
        raise RuntimeError("Simulated Snowflake Warehouse Timeout (Error Code: SF-503)")

    fact_sales = (
        sales_df
        .merge(cust_df[["customer_id", "customer_name", "city"]], on="customer_id", how="inner")
        .merge(prod_df[["product_id", "product_name", "category", "unit_price"]], on="product_id", how="inner")
    )
    agg_store_sales = (
        fact_sales
        .groupby(["transaction_date", "store_id", "city", "category"], as_index=False)
        .agg(
            total_orders=("transaction_id", "count"),
            total_units=("quantity", "sum"),
            gross_revenue=("total_amount", "sum")
        )
    )
    fact_sales.to_csv(f"data/gold/fact_retail_sales_{batch_date}.csv", index=False)
    agg_store_sales.to_csv(f"data/gold/agg_store_category_sales_{batch_date}.csv", index=False)

    conn = sqlite3.connect(WAREHOUSE_DB)
    cur = conn.cursor()
    cur.execute("CREATE TABLE IF NOT EXISTS DIM_CUSTOMERS (customer_id TEXT PRIMARY KEY, customer_name TEXT, email TEXT, city TEXT, signup_date TEXT)")
    cur.execute("CREATE TABLE IF NOT EXISTS DIM_PRODUCTS (product_id TEXT PRIMARY KEY, product_name TEXT, category TEXT, unit_price REAL)")
    cur.execute("CREATE TABLE IF NOT EXISTS FACT_SALES (transaction_id TEXT PRIMARY KEY, customer_id TEXT, product_id TEXT, store_id TEXT, city TEXT, category TEXT, quantity INTEGER, total_amount REAL, transaction_date TEXT)")
    cur.execute("CREATE TABLE IF NOT EXISTS ETL_AUDIT_LOG (run_id TEXT PRIMARY KEY, batch_date TEXT, status TEXT, silver_sales_count INTEGER, warehouse_loaded_count INTEGER, reconciliation_match BOOLEAN, completed_at TEXT)")

    for _, r in cust_df.iterrows():
        cur.execute("INSERT OR REPLACE INTO DIM_CUSTOMERS VALUES (?, ?, ?, ?, ?)", (r["customer_id"], r["customer_name"], r["email"], r["city"], r["signup_date"]))
    for _, r in prod_df.iterrows():
        cur.execute("INSERT OR REPLACE INTO DIM_PRODUCTS VALUES (?, ?, ?, ?)", (r["product_id"], r["product_name"], r["category"], r["unit_price"]))
    for _, r in fact_sales.iterrows():
        cur.execute("INSERT OR REPLACE INTO FACT_SALES VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", (r["transaction_id"], r["customer_id"], r["product_id"], r["store_id"], r["city"], r["category"], int(r["quantity"]), float(r["total_amount"]), r["transaction_date"]))

    cur.execute("SELECT COUNT(*) FROM FACT_SALES WHERE transaction_date = ?", (batch_date.replace("_", "-"),))
    wh_count = cur.fetchone()[0]
    silver_count = len(sales_df)
    recon_ok = (wh_count == silver_count)

    run_id = f"RUN_{batch_date}_{int(time.time())}"
    cur.execute("INSERT INTO ETL_AUDIT_LOG VALUES (?, ?, ?, ?, ?, ?, ?)", (run_id, batch_date, "SUCCESS" if recon_ok else "RECON_MISMATCH", silver_count, wh_count, recon_ok, datetime.now(timezone.utc).isoformat()))
    conn.commit()
    conn.close()
    logger.info(f"[RECONCILIATION] Silver Count={silver_count} | Warehouse Count={wh_count} | Match={recon_ok}")
    return fact_sales, agg_store_sales, recon_ok

def main():
    parser = argparse.ArgumentParser(description="End-to-End Retail Sales ETL Pipeline")
    parser.add_argument("--batch-date", default="2026_12_15")
    parser.add_argument("--simulate-failure", action="store_true")
    parser.add_argument("--max-retries", type=int, default=2)
    args = parser.parse_args()

    attempt = 0
    while attempt <= args.max_retries:
        try:
            attempt += 1
            logger.info(f"=== Starting ETL Pipeline Execution (Attempt {attempt}/{args.max_retries + 1}) ===")
            bronze_dfs, raw_files = ingest_bronze(args.batch_date, incremental=False)
            cust_df, prod_df, sales_df, dq_metrics = transform_and_validate_silver(bronze_dfs, args.batch_date)
            should_fail = args.simulate_failure and (attempt == 1)
            build_gold_and_load_warehouse(cust_df, prod_df, sales_df, args.batch_date, simulate_failure=should_fail)

            dq_report_path = f"logs/dq_report_{args.batch_date}.json"
            with open(dq_report_path, "w", encoding="utf-8") as f:
                json.dump(dq_metrics, f, indent=2)

            state = load_watermark()
            state["last_processed_batch"] = args.batch_date
            for p in raw_files.values():
                if p not in state["processed_files"]:
                    state["processed_files"].append(p)
            save_watermark(state)
            logger.info(f"=== Pipeline Completed Successfully! DQ Report saved to {dq_report_path} ===")
            sys.exit(0)
        except Exception as e:
            logger.error(f"Attempt {attempt} failed: {e}")
            if attempt <= args.max_retries:
                logger.info("Retrying in 2 seconds...")
                time.sleep(2)
            else:
                logger.critical("Max retries exhausted. Pipeline execution FAILED.")
                sys.exit(1)

if __name__ == "__main__":
    main()
