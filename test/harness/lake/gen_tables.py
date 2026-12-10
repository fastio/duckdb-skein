# Generates the lake fixture of the test harness with Spark 4.0.1 + Iceberg 1.10.0 (hadoop catalog on local fs).
# Usage: lake/gen_lake.sh [table ...]   (no args = all)
import os, sys
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("gen").getOrCreate()
WH = os.environ["WAREHOUSE"]
sql = spark.sql
MOR = "'write.delete.mode'='merge-on-read','write.update.mode'='merge-on-read','write.merge.mode'='merge-on-read'"


def ids(lo, hi, files=1, extra=""):
    return f"""SELECT /*+ COALESCE({files}) */ id, CAST(id % 4 AS INT) AS region,
        concat('name-', lpad(CAST(id AS STRING), 8, '0')) AS name, CAST(id AS DOUBLE) * 1.5 AS amount {extra}
        FROM range({lo}, {hi}) """


def pos_tables(name, partitioned, granularity, version=2):
    t = f"local.db.{name}"
    sql(f"DROP TABLE IF EXISTS {t} PURGE")
    part = "PARTITIONED BY (region)" if partitioned else ""
    sql(
        f"""CREATE TABLE {t} (id BIGINT, region INT, name STRING, amount DOUBLE) USING iceberg {part}
        TBLPROPERTIES ('format-version'='{version}', {MOR}, 'write.delete.granularity'='{granularity}',
                       'write.distribution-mode'='none')"""
    )
    # A: two data files (per partition when partitioned)
    spark.range(0, 1000).repartition(2).createOrReplaceTempView("r")
    sql(
        f"""INSERT INTO {t} SELECT id, CAST(id % 4 AS INT), concat('name-', lpad(CAST(id AS STRING), 8, '0')),
            CAST(id AS DOUBLE) * 1.5 FROM r"""
    )
    sql(f"DELETE FROM {t} WHERE id % 10 = 0")  # D1: crosses all partitions / files
    sql(f"INSERT INTO {t} {ids(1000, 2000)}")  # B
    sql(f"DELETE FROM {t} WHERE id % 7 = 0")  # D2: hits A and B
    sql(f"DELETE FROM {t} WHERE id BETWEEN 100 AND 120 OR id BETWEEN 1500 AND 1510")  # D3
    sql(f"INSERT INTO {t} {ids(2000, 2500)}")  # C: no delete applies
    sql(f"UPDATE {t} SET amount = -1 WHERE id % 97 = 0")  # MoR update: delete + new data file in one commit


def gen_pos_unpart():
    pos_tables("pos_unpart", False, "partition")


def gen_pos_unpart_file():
    pos_tables("pos_unpart_file", False, "file")


def gen_pos_part():
    pos_tables("pos_part", True, "partition")


def gen_pos_part_file():
    pos_tables("pos_part_file", True, "file")


def gen_dv_v3():
    pos_tables("dv_v3", True, "file", version=3)
    pos_tables("dv_v3_unpart", False, "file", version=3)


def gen_dv_upgrade():
    # v2 table with position deletes, upgraded to v3, then deleted again: the DV has to absorb
    # the old position deletes of the same data file.
    t = "local.db.dv_upgrade"
    sql(f"DROP TABLE IF EXISTS {t} PURGE")
    sql(
        f"""CREATE TABLE {t} (id BIGINT, region INT, name STRING, amount DOUBLE) USING iceberg
        TBLPROPERTIES ('format-version'='2', {MOR}, 'write.delete.granularity'='partition',
                       'write.distribution-mode'='none')"""
    )
    spark.range(0, 1000).repartition(2).createOrReplaceTempView("r")
    sql(
        f"""INSERT INTO {t} SELECT id, CAST(id % 4 AS INT), concat('name-', lpad(CAST(id AS STRING), 8, '0')),
            CAST(id AS DOUBLE) * 1.5 FROM r"""
    )
    sql(f"DELETE FROM {t} WHERE id % 10 = 0")
    sql(f"INSERT INTO {t} {ids(1000, 2000)}")
    sql(f"DELETE FROM {t} WHERE id % 7 = 0")
    sql(f"ALTER TABLE {t} SET TBLPROPERTIES ('format-version'='3')")
    sql(f"DELETE FROM {t} WHERE id < 50")  # only touches some files of A -> DVs for those
    sql(f"INSERT INTO {t} {ids(2000, 2500)}")


def gen_part_evo():
    # unpartitioned -> identity(region) -> + bucket(4, id); deletes written under every spec
    t = "local.db.part_evo"
    sql(f"DROP TABLE IF EXISTS {t} PURGE")
    sql(
        f"""CREATE TABLE {t} (id BIGINT, region INT, name STRING, amount DOUBLE) USING iceberg
        TBLPROPERTIES ('format-version'='2', {MOR}, 'write.delete.granularity'='partition',
                       'write.distribution-mode'='none')"""
    )
    sql(f"INSERT INTO {t} {ids(0, 1000, 2)}")
    sql(f"DELETE FROM {t} WHERE id % 10 = 0")  # spec 0 delete
    sql(f"ALTER TABLE {t} ADD PARTITION FIELD region")
    sql(f"INSERT INTO {t} {ids(1000, 2000)}")
    sql(f"DELETE FROM {t} WHERE id % 7 = 0")  # spec 0 + spec 1 deletes
    sql(f"ALTER TABLE {t} ADD PARTITION FIELD bucket(4, id)")
    sql(f"INSERT INTO {t} {ids(2000, 3000)}")
    sql(f"DELETE FROM {t} WHERE id % 11 = 0")  # spec 0 + 1 + 2 deletes
    sql(f"ALTER TABLE {t} DROP PARTITION FIELD region")
    sql(f"INSERT INTO {t} {ids(3000, 3500)}")
    sql(f"DELETE FROM {t} WHERE id % 13 = 0")


def gen_schema_evo():
    t = "local.db.schema_evo"
    sql(f"DROP TABLE IF EXISTS {t} PURGE")
    sql(
        f"""CREATE TABLE {t} (id INT, region INT, name STRING, amount FLOAT, dec DECIMAL(9,2)) USING iceberg
        PARTITIONED BY (region) TBLPROPERTIES ('format-version'='3', {MOR})"""
    )
    sql(
        f"""INSERT INTO {t} SELECT CAST(id AS INT), CAST(id % 4 AS INT), concat('n', id), CAST(id AS FLOAT) / 3,
            CAST(id AS DECIMAL(9,2)) FROM range(0, 100)"""
    )
    sql(f"ALTER TABLE {t} RENAME COLUMN name TO label")
    sql(f"ALTER TABLE {t} ALTER COLUMN id TYPE BIGINT")
    sql(f"ALTER TABLE {t} ALTER COLUMN amount TYPE DOUBLE")
    sql(f"ALTER TABLE {t} ALTER COLUMN dec TYPE DECIMAL(18,2)")
    try:
        sql(f"ALTER TABLE {t} ADD COLUMN flag INT DEFAULT 42")
        print("ADD COLUMN ... DEFAULT: ok")
    except Exception as e:
        print("ADD COLUMN ... DEFAULT failed:", str(e)[:400])
        sql(f"ALTER TABLE {t} ADD COLUMN flag INT")
    sql(f"ALTER TABLE {t} ADD COLUMN name STRING")  # re-add a column with the old name (new field id)
    sql(
        f"""INSERT INTO {t} SELECT id, CAST(id % 4 AS INT), concat('n', id), CAST(id AS DOUBLE) / 3,
            CAST(id AS DECIMAL(18,2)), 7, concat('new', id) FROM range(100, 200)"""
    )
    sql(f"ALTER TABLE {t} DROP COLUMN dec")
    sql(
        f"""INSERT INTO {t} SELECT id, CAST(id % 4 AS INT), concat('n', id), CAST(id AS DOUBLE) / 3,
            NULL, concat('new', id) FROM range(200, 250)"""
    )
    sql(f"DELETE FROM {t} WHERE id % 9 = 0")


def gen_add_files():
    # plain Parquet written by Spark's native writer (no field ids), registered with add_files
    src_u = f"file://{WH}/_ext/plain_unpart"
    src_p = f"file://{WH}/_ext/plain_hive"
    spark.conf.set("spark.sql.parquet.fieldId.write.enabled", "false")
    sql(ids(0, 1000, 2)).write.mode("overwrite").parquet(src_u)
    sql(ids(0, 1000, 1)).write.mode("overwrite").partitionBy("region").parquet(src_p)

    t = "local.db.addfiles_unpart"
    sql(f"DROP TABLE IF EXISTS {t} PURGE")
    sql(
        f"""CREATE TABLE {t} (id BIGINT, region INT, name STRING, amount DOUBLE) USING iceberg
            TBLPROPERTIES ('format-version'='2', {MOR})"""
    )
    sql(f"CALL local.system.add_files(table => 'db.addfiles_unpart', source_table => '`parquet`.`{src_u}`')").show(
        truncate=False
    )
    sql(f"INSERT INTO {t} {ids(1000, 1100)}")  # native Iceberg file next to the imported ones
    sql(f"ALTER TABLE {t} RENAME COLUMN name TO label")  # rename after import: name-mapping must keep 'name'
    sql(f"DELETE FROM {t} WHERE id % 10 = 0")

    t = "local.db.addfiles_part"
    sql(f"DROP TABLE IF EXISTS {t} PURGE")
    sql(
        f"""CREATE TABLE {t} (id BIGINT, region INT, name STRING, amount DOUBLE) USING iceberg
            PARTITIONED BY (region) TBLPROPERTIES ('format-version'='2', {MOR})"""
    )
    sql(f"CALL local.system.add_files(table => 'db.addfiles_part', source_table => '`parquet`.`{src_p}`')").show(
        truncate=False
    )
    sql(f"INSERT INTO {t} {ids(1000, 1100)}")
    for t in ("addfiles_unpart", "addfiles_part"):
        sql(f"SHOW TBLPROPERTIES local.db.{t}").show(truncate=False)


def gen_stats():
    # truncated string/binary bounds
    t = "local.db.stats_trunc"
    sql(f"DROP TABLE IF EXISTS {t} PURGE")
    sql(f"""CREATE TABLE {t} (id BIGINT, s STRING, b BINARY) USING iceberg TBLPROPERTIES ('format-version'='2')""")
    sql(
        f"""INSERT INTO {t} SELECT /*+ COALESCE(1) */ id,
            concat('prefix-0123456789-', lpad(CAST(id AS STRING), 6, '0')),
            CAST(concat('prefix-0123456789-', lpad(CAST(id AS STRING), 6, '0')) AS BINARY) FROM range(0, 100)"""
    )
    # every value shares the same first 16 characters and ends in max code points
    sql(
        f"""INSERT INTO {t} SELECT /*+ COALESCE(1) */ id, concat(repeat('z', 16), CAST(id AS STRING)),
            CAST(concat(repeat('z', 16), CAST(id AS STRING)) AS BINARY) FROM range(100, 200)"""
    )
    # first 16 code points are all U+10FFFF: the upper bound cannot be truncated+incremented
    sql(
        f"""INSERT INTO {t} SELECT /*+ COALESCE(1) */ id, concat(repeat(decode(unhex('F48FBFBF'), 'UTF-8'), 16), CAST(id AS STRING)),
            CAST(concat(repeat(decode(unhex('F48FBFBF'), 'UTF-8'), 16), CAST(id AS STRING)) AS BINARY) FROM range(200, 300)"""
    )
    # all bytes 0xFF in the first 16 bytes of the binary column
    sql(
        f"""INSERT INTO {t} SELECT /*+ COALESCE(1) */ id, 'short', unhex(concat(repeat('FF', 16), lpad(hex(id), 4, '0'))) FROM range(300, 400)"""
    )
    sql(f"INSERT INTO {t} SELECT /*+ COALESCE(1) */ id, 'short', CAST('short' AS BINARY) FROM range(400, 500)")

    t = "local.db.stats_nan"
    sql(f"DROP TABLE IF EXISTS {t} PURGE")
    sql(f"CREATE TABLE {t} (id BIGINT, d DOUBLE, f FLOAT) USING iceberg TBLPROPERTIES ('format-version'='2')")
    sql(
        f"INSERT INTO {t} SELECT /*+ COALESCE(1) */ id, CAST(id AS DOUBLE), CAST(id AS FLOAT) FROM range(0, 100)"
    )  # no NaN
    sql(
        f"""INSERT INTO {t} SELECT /*+ COALESCE(1) */ id, IF(id % 10 = 0, double('NaN'), CAST(id AS DOUBLE)),
            IF(id % 10 = 0, float('NaN'), CAST(id AS FLOAT)) FROM range(100, 200)"""
    )  # some NaN
    sql(f"INSERT INTO {t} SELECT /*+ COALESCE(1) */ id, double('NaN'), float('NaN') FROM range(200, 300)")  # all NaN
    sql(
        f"""INSERT INTO {t} SELECT /*+ COALESCE(1) */ id, IF(id % 2 = 0, double('Infinity'), double('-Infinity')),
            IF(id % 2 = 0, float('Infinity'), NULL) FROM range(300, 400)"""
    )
    sql(f"INSERT INTO {t} SELECT /*+ COALESCE(1) */ id, IF(id % 2 = 0, 0.0D, -0.0D), NULL FROM range(400, 500)")

    for mode in ("none", "counts", "truncate(4)", "full"):
        n = "stats_" + mode.replace("(", "").replace(")", "")
        t = f"local.db.{n}"
        sql(f"DROP TABLE IF EXISTS {t} PURGE")
        sql(
            f"""CREATE TABLE {t} (id BIGINT, s STRING, d DOUBLE) USING iceberg
                TBLPROPERTIES ('format-version'='2', 'write.metadata.metrics.default'='{mode}')"""
        )
        sql(
            f"""INSERT INTO {t} SELECT /*+ COALESCE(1) */ id, IF(id % 5 = 0, NULL, concat('value-', lpad(CAST(id AS STRING), 6, '0'))),
                IF(id % 3 = 0, double('NaN'), CAST(id AS DOUBLE)) FROM range(0, 100)"""
        )
        sql(
            f"""INSERT INTO {t} SELECT /*+ COALESCE(1) */ id, concat('value-', lpad(CAST(id AS STRING), 6, '0')),
                CAST(id AS DOUBLE) FROM range(100, 200)"""
        )

    t = "local.db.stats_promo"
    sql(f"DROP TABLE IF EXISTS {t} PURGE")
    sql(f"CREATE TABLE {t} (id INT, f FLOAT, dec DECIMAL(9,2)) USING iceberg TBLPROPERTIES ('format-version'='2')")
    sql(
        f"INSERT INTO {t} SELECT /*+ COALESCE(1) */ CAST(id AS INT), CAST(id AS FLOAT) + 0.1, CAST(id AS DECIMAL(9,2)) FROM range(0, 100)"
    )
    sql(f"ALTER TABLE {t} ALTER COLUMN id TYPE BIGINT")
    sql(f"ALTER TABLE {t} ALTER COLUMN f TYPE DOUBLE")
    sql(f"ALTER TABLE {t} ALTER COLUMN dec TYPE DECIMAL(18,2)")
    sql(
        f"INSERT INTO {t} SELECT /*+ COALESCE(1) */ id + 5000000000, CAST(id AS DOUBLE) + 0.1, CAST(id AS DECIMAL(18,2)) FROM range(100, 200)"
    )


def gen_eq_base():
    # Base tables for the hand-written commits of handcraft.py (Spark cannot write equality deletes).
    # spec 0 = unpartitioned, spec 1 = identity(region)
    for name in ("eq_unpart", "eq_part"):
        t = f"local.db.{name}"
        sql(f"DROP TABLE IF EXISTS {t} PURGE")
        sql(
            f"""CREATE TABLE {t} (id BIGINT, region INT, name STRING, amount DOUBLE) USING iceberg
            TBLPROPERTIES ('format-version'='2', {MOR}, 'write.distribution-mode'='none')"""
        )
        sql(f"INSERT INTO {t} {ids(0, 1000, 2)}")
        if name != "eq_unpart":
            sql(f"ALTER TABLE {t} ADD PARTITION FIELD region")
        sql(
            f"""INSERT INTO {t} SELECT /*+ COALESCE(1) */ id, CAST(id % 4 AS INT),
                IF(id % 50 = 0, NULL, concat('name-', lpad(CAST(id AS STRING), 8, '0'))), CAST(id AS DOUBLE) * 1.5
                FROM range(1000, 2000)"""
        )


def many(name, files_per_commit, commits, rows_per_file=20):
    t = f"local.db.{name}"
    sql(f"DROP TABLE IF EXISTS {t} PURGE")
    sql(
        f"""CREATE TABLE {t} (id BIGINT, k INT, name STRING, amount DOUBLE, d DATE, ts TIMESTAMP, cat STRING,
            qty INT, price DECIMAL(12,2), flag BOOLEAN) USING iceberg
            TBLPROPERTIES ('format-version'='2', 'write.distribution-mode'='none', {MOR},
                           'commit.manifest-merge.enabled'='false')"""
    )
    n = files_per_commit * rows_per_file
    for c in range(commits):
        df = spark.range(c * n, (c + 1) * n, 1, files_per_commit).selectExpr(
            "id",
            "CAST(id % 1000 AS INT) k",
            "concat('name-', id) name",
            "id * 1.5 amount",
            "date_add(DATE'2020-01-01', CAST(id % 2000 AS INT)) d",
            "timestamp_seconds(1600000000 + id) ts",
            "concat('cat', id % 50) cat",
            "CAST(id % 100 AS INT) qty",
            "CAST(id AS DECIMAL(12,2)) price",
            "id % 2 = 0 flag",
        )
        df.writeTo(t).append()
        print(name, "commit", c, flush=True)


def gen_many_10k():
    many("many_10k", 10000, 1)


def gen_many_10k_m100():
    many("many_10k_m100", 100, 100)


def gen_many_100k():
    many("many_100k", 10000, 10)


def gen_ndv():
    # The distinct counts of the columns as a statistics file of theta sketches: of every column, of one, of none,
    # and of a snapshot that is no longer the current one
    def table(name):
        t = f"local.db.{name}"
        sql(f"DROP TABLE IF EXISTS {t} PURGE")
        sql(f"CREATE TABLE {t} (id BIGINT, k INT, s STRING) USING iceberg TBLPROPERTIES ('format-version'='2')")
        sql(
            f"""INSERT INTO {t} SELECT /*+ REPARTITION(2) */ id, CAST(id % 50 AS INT),
                concat('s', CAST(id % 300 AS STRING)) FROM range(0, 20000)"""
        )
        return t

    table("ndv_all")
    sql("CALL local.system.compute_table_stats(table => 'db.ndv_all')")
    table("ndv_some")
    sql("CALL local.system.compute_table_stats(table => 'db.ndv_some', columns => array('k'))")
    table("ndv_none")
    t = table("ndv_stale")
    sql("CALL local.system.compute_table_stats(table => 'db.ndv_stale')")
    sql(
        f"""INSERT INTO {t} SELECT /*+ COALESCE(1) */ id, CAST(id % 50 AS INT),
            concat('s', CAST(id % 300 AS STRING)) FROM range(20000, 21000)"""
    )


def gen_buckets():
    # Tables whose files are in buckets of a column (bucket[N] partition fields): two with the same buckets of the
    # same key, which join without an exchange, and those that must not: other counts, another type, a table that
    # got its buckets after its first files. Orders 0..19999 and three items each for the orders 1000..20999, so
    # that both sides have rows without a match; some rows have no key.
    def orders(name, partitioning):
        t = f"local.db.{name}"
        sql(f"DROP TABLE IF EXISTS {t} PURGE")
        sql(
            f"""CREATE TABLE {t} (o_id BIGINT, cust INT, region STRING, total DOUBLE) USING iceberg
                {partitioning} TBLPROPERTIES ('format-version'='2')"""
        )
        return t

    def fill_orders(t, begin, end):
        sql(
            f"""INSERT INTO {t} SELECT CASE WHEN id % 997 = 0 THEN NULL ELSE id END, CAST(id % 211 AS INT),
                concat('r', CAST(id % 5 AS STRING)), CAST(id % 1000 AS DOUBLE) / 4 FROM range({begin}, {end})"""
        )

    def items(name, partitioning):
        t = f"local.db.{name}"
        sql(f"DROP TABLE IF EXISTS {t} PURGE")
        sql(
            f"""CREATE TABLE {t} (o_id BIGINT, line INT, qty INT, tag STRING) USING iceberg
                {partitioning} TBLPROPERTIES ('format-version'='2')"""
        )
        sql(
            f"""INSERT INTO {t} SELECT CASE WHEN id % 991 = 0 THEN NULL ELSE 1000 + id DIV 3 END, CAST(id % 3 AS INT),
                CAST(id % 17 AS INT), concat('t', CAST(id % 40 AS STRING)) FROM range(0, 60000)"""
        )
        return t

    fill_orders(orders("bkt_orders", "PARTITIONED BY (bucket(8, o_id))"), 0, 20000)
    items("bkt_items", "PARTITIONED BY (bucket(8, o_id))")
    items("bkt_items4", "PARTITIONED BY (bucket(4, o_id))")
    items("bkt_items_plain", "")
    # buckets next to another partition field
    fill_orders(orders("bkt_orders_region", "PARTITIONED BY (region, bucket(8, o_id))"), 0, 20000)
    # the first files are in no bucket
    t = orders("bkt_orders_evo", "")
    fill_orders(t, 0, 10000)
    sql(f"ALTER TABLE {t} ADD PARTITION FIELD bucket(8, o_id)")
    fill_orders(t, 10000, 20000)
    # keys of another type, in as many buckets
    for name in ("bkt_codes", "bkt_codes2"):
        t = f"local.db.{name}"
        sql(f"DROP TABLE IF EXISTS {t} PURGE")
        sql(
            f"""CREATE TABLE {t} (code STRING, v INT) USING iceberg PARTITIONED BY (bucket(8, code))
                TBLPROPERTIES ('format-version'='2')"""
        )
        sql(
            f"""INSERT INTO {t} SELECT concat('c', CAST(id % 3000 AS STRING)), CAST(id AS INT)
                FROM range(0, {9000 if name == "bkt_codes" else 5000})"""
        )


ALL = [
    "pos_unpart",
    "pos_unpart_file",
    "pos_part",
    "pos_part_file",
    "dv_v3",
    "dv_upgrade",
    "part_evo",
    "schema_evo",
    "add_files",
    "stats",
    "eq_base",
    "ndv",
    "buckets",
]
sql("CREATE NAMESPACE IF NOT EXISTS local.db")
todo = sys.argv[1:] or ALL
for name in todo:
    print("=== generating", name, flush=True)
    globals()["gen_" + name]()
    print("=== done", name, flush=True)
print("spark", spark.version)
