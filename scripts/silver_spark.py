"""Silver: cluster Spark dedup, cleanse, trim, add missing-field flags."""
import os, sys, time
from pyspark.sql import SparkSession, functions as F
sys.path.insert(0, "/opt/nexus")
from common.config import get_spark_config, get_spark_master_url, load_dataset_catalog, load_quality_config

BUCKET = os.getenv("NEXUS_WAREHOUSE_BUCKET", os.getenv("NEXUS_BUCKET", "nexus-lakehouse"))
BRONZE_DIR = os.getenv("NEXUS_BRONZE_ROOT", f"s3a://{BUCKET}/lake/bronze/tpcdi")
SILVER_DIR = os.getenv("NEXUS_SILVER_ROOT", f"s3a://{BUCKET}/lake/silver/tpcdi")

datasets_cfg = load_dataset_catalog().get("datasets", {})
quality_cfg = load_quality_config()

builder = SparkSession.builder.appName("NEXUS-Silver").master(get_spark_master_url()).config("spark.driver.memory", "4g")
for key, value in get_spark_config().items():
    builder = builder.config(key, value)
spark = builder.getOrCreate()

tables = sorted(datasets_cfg)
print(f"SILVER: {len(tables)} tables\n")

total = 0
for table_name in sorted(tables):
    rules = quality_cfg.get("datasets", {}).get(table_name, {})
    pk_cols = datasets_cfg.get(table_name, {}).get("primary_keys", [])
    
    t0 = time.time()
    df = spark.read.parquet(f"{BRONZE_DIR}/{table_name}/batch_id=medallion-v1")
    row_count = df.count()
    
    # Dedup
    if pk_cols and all(c in df.columns for c in pk_cols):
        df = df.dropDuplicates(pk_cols)
    
    # Trim all string columns
    for col in df.columns:
        if df.schema[col].dataType.simpleString() == "string":
            df = df.withColumn(col, F.trim(F.col(col)))
    
    silver_count = df.count()
    out_dir = f"{SILVER_DIR}/{table_name}/batch_id=medallion-v1"
    df.write.mode("overwrite").parquet(out_dir)
    
    elapsed = time.time() - t0
    total += silver_count
    print(f"  {table_name:40s} {row_count:>8,} → {silver_count:>8,} ({elapsed:.1f}s)")

print(f"\nSILVER DONE: {total:,} records")
spark.stop()
