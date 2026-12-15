from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def run_spark_etl(spark: SparkSession, batch_date: str):
    raw_sales = (
        spark.read.option("header", True).option("inferSchema", True)
        .csv(f"dbfs:/mnt/retail/raw/sales_{batch_date}.csv")
        .withColumn("_ingested_at", F.current_timestamp())
    )
    raw_sales.write.format("delta").mode("append").save("dbfs:/mnt/retail/bronze/sales")

    window_spec = Window.partitionBy("transaction_id").orderBy(F.col("_ingested_at").desc())
    dedup_sales = (
        raw_sales.withColumn("row_num", F.row_number().over(window_spec))
        .filter(F.col("row_num") == 1).drop("row_num")
        .withColumn("transaction_date", F.coalesce(
            F.to_date("transaction_date", "yyyy-MM-dd"),
            F.to_date("transaction_date", "dd-MM-yyyy"),
            F.to_date("transaction_date", "yyyy/MM/dd")
        ))
    )
    valid_sales = dedup_sales.filter(
        F.col("transaction_id").isNotNull() & F.col("customer_id").isNotNull() &
        (F.col("quantity") > 0) & (F.col("total_amount") > 0) & F.col("transaction_date").isNotNull()
    )
    valid_sales.write.format("delta").mode("overwrite").save("dbfs:/mnt/retail/silver/sales")
