#!/bin/bash
# Generates the Iceberg lake fixture with Spark in a container, under test/lake/warehouse of the storage (see
# test/storage.sh).
#
#   lake/gen_lake.sh                 all tables of gen_tables.py
#   lake/gen_lake.sh pos_part ...    only these
#
# WAREHOUSE_DIR selects another warehouse directory. The tables with many files (many_10k, ...) are not part of the
# default set and go to warehouse_big next to it, so the fixture every test iterates over stays small:
#   WAREHOUSE_DIR=<storage>/test/lake/warehouse_big lake/gen_lake.sh many_10k
#
# GEN_SCRIPT selects another generator script of this directory (gen_tpc.sh uses it).
#
# The warehouse is bind-mounted at the same absolute path as on the host, so the absolute paths recorded in the
# Iceberg metadata are valid on both sides (and for every skein node started on this machine).
set -euo pipefail
LAKE="$(cd "$(dirname "$0")" && pwd)"
source "$LAKE/../../storage.sh"
SPARK_IMAGE="${SPARK_IMAGE:-apache/spark:4.0.1}"
ICEBERG_JAR_URL="https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.0_2.13/1.10.0/iceberg-spark-runtime-4.0_2.13-1.10.0.jar"
JAR="$SKEIN_LAKE/jars/iceberg-spark-runtime-4.0_2.13-1.10.0.jar"
WH="${WAREHOUSE_DIR:-$SKEIN_LAKE/warehouse}"

mkdir -p "$WH" "$SKEIN_LAKE/jars"
if [ ! -s "$JAR" ]; then
	echo "downloading $(basename "$JAR")"
	curl -fsSL -o "$JAR.tmp" "$ICEBERG_JAR_URL"
	mv "$JAR.tmp" "$JAR"
fi

docker run --rm --user 0 \
	-v "$WH:$WH" -v "$LAKE:/work:ro" -v "$JAR:/jars/iceberg.jar:ro" \
	-e WAREHOUSE="$WH" \
	"$SPARK_IMAGE" /opt/spark/bin/spark-submit \
	--master "local[${SPARK_CORES:-8}]" --driver-memory "${SPARK_MEM:-4g}" \
	--jars /jars/iceberg.jar \
	--conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
	--conf spark.sql.catalog.local=org.apache.iceberg.spark.SparkCatalog \
	--conf spark.sql.catalog.local.type=hadoop \
	--conf spark.sql.catalog.local.warehouse="file://$WH" \
	--conf spark.sql.catalog.spark_catalog=org.apache.iceberg.spark.SparkSessionCatalog \
	--conf spark.sql.catalog.spark_catalog.type=hadoop \
	--conf spark.sql.catalog.spark_catalog.warehouse="file://$WH/_sc" \
	--conf spark.sql.shuffle.partitions=4 \
	--conf spark.ui.enabled=false \
	--conf spark.sql.session.timeZone=UTC \
	"/work/${GEN_SCRIPT:-gen_tables.py}" "$@" 2>&1 | grep -v -E ' (INFO|WARN) |^SLF4J|^WARNING:|^Using Spark|^Setting default'

# On Linux what the container wrote belongs to its user, root: handed back, for what is written here next
if [ "$(uname -s)" = Linux ] && [ "$(id -u)" != 0 ]; then
	docker run --rm --user 0 -v "$WH:$WH" --entrypoint chown "$SPARK_IMAGE" -R "$(id -u):$(id -g)" "$WH"
fi

# Spark cannot write equality deletes: they are committed by hand on the base tables it just made.
if [ "${GEN_SCRIPT:-gen_tables.py}" = gen_tables.py ] && [ -d "$WH/db/eq_unpart" ] &&
	{ [ $# -eq 0 ] || [[ " $* " == *" eq_base "* ]]; }; then
	"$LAKE/../.venv/bin/python" "$LAKE/handcraft.py" "$WH"
fi
