"""Gold: cluster Spark writes analytics-ready CSV to S3A."""
import sys, os, time
from pyspark.sql import SparkSession, functions as F
sys.path.insert(0, "/opt/nexus")
from common.config import get_spark_config, get_spark_master_url, load_dataset_catalog

BUCKET = os.getenv("NEXUS_WAREHOUSE_BUCKET", os.getenv("NEXUS_BUCKET", "nexus-lakehouse"))
SILVER_DIR = os.getenv("NEXUS_SILVER_ROOT", f"s3a://{BUCKET}/lake/silver/tpcdi")
GOLD_DIR = os.getenv("NEXUS_GOLD_ROOT", f"s3a://{BUCKET}/lake/gold/tpcdi")

builder = SparkSession.builder.appName("NEXUS-Gold").master(get_spark_master_url()).config("spark.driver.memory", "4g")
for key, value in get_spark_config().items():
    builder = builder.config(key, value)
spark = builder.getOrCreate()

tables = sorted(load_dataset_catalog().get("datasets", {}))
print(f"GOLD: {len(tables)} tables\n")

total = 0
for table_name in sorted(tables):
    t0 = time.time()
    df = spark.read.parquet(f"{SILVER_DIR}/{table_name}/batch_id=medallion-v1")
    row_count = df.count()
    
    out_dir = f"{GOLD_DIR}/{table_name}/batch_id=medallion-v1"
    df.coalesce(1).write.mode("overwrite").option("header", "true").csv(out_dir)
    
    elapsed = time.time() - t0
    total += row_count
    print(f"  {table_name:40s} {row_count:>8,} ({elapsed:.1f}s)")

print(f"\nGOLD DONE: {total:,} records")
spark.stop()
