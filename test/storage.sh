# Where the build and the data the tests generate live, sourced by the scripts under test/.
#
#   .storage/skein                     in the repository; build/ and vcpkg/ may be links to another disk
#     build/<type>/                    Makefile.static: release / reldebug / debug / relassert, build/sync
#     vcpkg/                           make -f Makefile.static vcpkg
#     test/lake/warehouse*/, jars/     the Iceberg fixtures of test/harness/lake (gen_lake.sh, gen_tpc.sh)
#     test/cluster/                    pids, logs and fifos of the nodes of test/cluster/cluster.sh
#     test/bench/                      tables.tsv and catalog.db of test/bench/gen_data.sh
#     test/unittest/                   the temp-dir root of the sqllogictests (regress.sh unit)
#     test/tmp/                        TMPDIR of the test scripts
#     docker/minio/                    MinIO's data (docker/compose.yml)
#
# Makefile.static, docker/compose.yml and the Python scripts follow the same rule. The extension template's build
# (Makefile, regress.sh loadable) does not: it goes to build/ of the repository.
SKEIN_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SKEIN_STORAGE="$SKEIN_ROOT/.storage/skein"
SKEIN_LAKE="${SKEIN_LAKE:-$SKEIN_STORAGE/test/lake}"
SKEIN_RELEASE="$SKEIN_STORAGE/build/release/duckdb"
mkdir -p "$SKEIN_STORAGE/test/tmp"
export TMPDIR="$SKEIN_STORAGE/test/tmp"

# The sessions of the test scripts compare what the workers return with what this node reads itself, which is
# iceberg_scan('<location>') in most cases: they start with such scans left to this node. A case about distributing
# them turns skein_distribute_files on.
#
# A statement of the tests takes seconds. One that still runs after SKEIN_TEST_QUERY_TIMEOUT_MS (five minutes) is
# stuck: it fails then, saying what its scans waited for, instead of holding the suite for the hour that
# skein_query_timeout_ms is by default.
SKEIN_TEST_NODE_SESSION=(-cmd "SET skein_distribute_files = false"
	-cmd "SET skein_query_timeout_ms = ${SKEIN_TEST_QUERY_TIMEOUT_MS:-300000}")
# Every node of a cluster listens, the one a statement is run on too: the sessions listen on a free port. A session
# that becomes a node with a port of its own (SET skein_port) starts from SKEIN_TEST_NODE_SESSION instead.
SKEIN_TEST_SESSION=("${SKEIN_TEST_NODE_SESSION[@]}" -cmd "SET GLOBAL skein_port = 0")
