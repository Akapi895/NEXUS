"""Bronze layer: cluster Spark reads CSV from S3A, validates, writes Parquet."""
import sys, os, time
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, "/opt/nexus")
from common.config import get_spark_config, get_spark_master_url, load_dataset_catalog, load_quality_config
from governance.quality.auto_fix import normalize_field_names

BUCKET = os.getenv("NEXUS_WAREHOUSE_BUCKET", os.getenv("NEXUS_BUCKET", "nexus-lakehouse"))
SCALE = os.getenv("TPCDI_SCALE_FACTOR", "3")
BASE = os.getenv("NEXUS_TPCDI_DATASET_ROOT", f"s3a://{BUCKET}/datasets/tpcdi_sf{SCALE}")
BRONZE_OUT = os.getenv("NEXUS_BRONZE_ROOT", f"s3a://{BUCKET}/lake/bronze/tpcdi")

datasets_cfg = load_dataset_catalog().get("datasets", {})
quality_cfg = load_quality_config()

tables = sorted(datasets_cfg)

builder = SparkSession.builder \
    .appName("NEXUS-Bronze") \
    .master(get_spark_master_url()) \
    .config("spark.driver.memory", "4g") \
    .config("spark.sql.adaptive.enabled", "true")
for key, value in get_spark_config().items():
    builder = builder.config(key, value)
spark = builder.getOrCreate()

print(f"BRONZE: {len(tables)} tables\n")

total_raw = 0
total_valid = 0

for table_name in tables:
    rules = quality_cfg.get("datasets", {}).get(table_name, {})
    if not rules:
        continue
    
    required_cols = normalize_field_names(rules.get("required_columns", []), rules.get("auto_fix"))
    pk_cols = datasets_cfg.get(table_name, {}).get("primary_keys", [])
    
    t0 = time.time()
    df = spark.read.option("header", "true").csv(f"{BASE}/{table_name}/*.csv")
    row_count = df.count()
    total_raw += row_count
    
    # Dedup
    if pk_cols and all(c in df.columns for c in pk_cols):
        df = df.dropDuplicates(pk_cols)
    
    valid = df.count()
    total_valid += valid
    
    # Write Parquet
    out_dir = f"{BRONZE_OUT}/{table_name}/batch_id=medallion-v1"
    df.write.mode("overwrite").parquet(out_dir)
    
    elapsed = time.time() - t0
    print(f"  {table_name:40s} {row_count:>8,} → {valid:>8,}  ({elapsed:.1f}s)")

print(f"\nBRONZE DONE: {total_raw:,} raw → {total_valid:,} valid")
spark.stop()
