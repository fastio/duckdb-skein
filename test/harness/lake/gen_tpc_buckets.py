# Turns the Parquet files of $WAREHOUSE/_staging (<table>_<n>.parquet, as test/bench/gen_tpc_large.py writes them)
# into Iceberg tables of local.db, in the layouts that joins and aggregations read without an exchange, or would:
#
#   orders, lineitem   BUCKETS (16) buckets of their order key (skein_iceberg_bucket_distribution); the default
#   orders8            orders in 8 buckets of its order key: half as many as lineitem
#   orders_plain       orders with no partitions
#   lineitem_day       lineitem with a partition per l_shipdate
#   lineitem_flag      lineitem with a partition per l_returnflag: three, one of them half of the rows
#
#   mkdir -p <warehouse>/_staging && ln <data>/tpch/lineitem_*.parquet <data>/tpch/orders_*.parquet <warehouse>/_staging/
#   WAREHOUSE_DIR=<warehouse> GEN_SCRIPT=gen_tpc_buckets.py SPARK_MEM=5g test/harness/lake/gen_lake.sh [table...]
#
# test/bench/bucket_distribution.py times queries over the tables.
import os
import sys
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("gen_tpc_buckets").getOrCreate()
staging = os.path.join(os.environ["WAREHOUSE"], "_staging")
buckets = int(os.environ.get("BUCKETS", "16"))
LAYOUTS = {
    "orders": ("orders", f"bucket({buckets}, o_orderkey)"),
    "lineitem": ("lineitem", f"bucket({buckets}, l_orderkey)"),
    "orders8": ("orders", "bucket(8, o_orderkey)"),
    "orders_plain": ("orders", None),
    "lineitem_day": ("lineitem", "l_shipdate"),
    "lineitem_flag": ("lineitem", "l_returnflag"),
}
for name in sys.argv[1:] or ["orders", "lineitem"]:
    source, partition = LAYOUTS[name]
    table = f"local.db.{name}"
    frame = spark.read.parquet(os.path.join(staging, f"{source}_*.parquet"))
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    frame.createOrReplaceTempView("staged")
    partitioned = f"PARTITIONED BY ({partition})" if partition else ""
    # (no fanout: a task writes the files of its partitions one after the other, whatever their number)
    spark.sql(
        f"""CREATE TABLE {table} USING iceberg {partitioned}
            TBLPROPERTIES ('format-version'='2', 'write.distribution-mode'='hash',
                'write.spark.fanout.enabled'='false') AS SELECT * FROM staged"""
    )
    print(f"{table}: {spark.table(table).count()} rows, {partition or 'no partitions'}", flush=True)
