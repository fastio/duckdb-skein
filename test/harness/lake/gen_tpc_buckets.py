# Turns the Parquet files of $WAREHOUSE/_staging (<table>_<n>.parquet, as test/bench/gen_tpc_large.py writes them)
# into the Iceberg tables local.db.lineitem and local.db.orders, both in BUCKETS buckets of their order key: what a
# join or an aggregation by that key reads without an exchange (skein_iceberg_bucket_distribution).
#
#   mkdir -p <warehouse>/_staging && ln <data>/tpch/lineitem_*.parquet <data>/tpch/orders_*.parquet <warehouse>/_staging/
#   WAREHOUSE_DIR=<warehouse> GEN_SCRIPT=gen_tpc_buckets.py SPARK_MEM=5g test/harness/lake/gen_lake.sh
#
# test/bench/bucket_distribution.py times queries over the two tables.
import os
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("gen_tpc_buckets").getOrCreate()
staging = os.path.join(os.environ["WAREHOUSE"], "_staging")
buckets = int(os.environ.get("BUCKETS", "16"))
for name, key in (("orders", "o_orderkey"), ("lineitem", "l_orderkey")):
    table = f"local.db.{name}"
    frame = spark.read.parquet(os.path.join(staging, f"{name}_*.parquet"))
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    frame.createOrReplaceTempView("staged")
    spark.sql(
        f"""CREATE TABLE {table} USING iceberg PARTITIONED BY (bucket({buckets}, {key}))
            TBLPROPERTIES ('format-version'='2', 'write.distribution-mode'='hash') AS SELECT * FROM staged"""
    )
    print(f"{table}: {spark.table(table).count()} rows in {buckets} buckets of {key}", flush=True)
