# Turns the Parquet files of $WAREHOUSE/_staging into Iceberg tables local.db.<file name>, several data files each.
import os, sys
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("gen_tpc").getOrCreate()
staging = os.path.join(os.environ["WAREHOUSE"], "_staging")
for name in sorted(os.listdir(staging)):
    if not name.endswith(".parquet"):
        continue
    table = f"local.db.{name[:-len('.parquet')]}"
    frame = spark.read.parquet(os.path.join(staging, name))
    rows = frame.count()
    files = 1 if rows < 1000 else 4
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    frame.repartition(files).writeTo(table).using("iceberg").tableProperty("format-version", "2").create()
    print(f"{table}: {rows} rows, {files} file(s)", flush=True)
