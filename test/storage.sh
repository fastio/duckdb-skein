# Where the build and the data the tests generate live, sourced by the scripts under test/.
#
#   $EXTERNAL_STORAGE_BASE/skein       or .storage/skein in the repository when EXTERNAL_STORAGE_BASE is not set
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
SKEIN_STORAGE="${EXTERNAL_STORAGE_BASE:-$SKEIN_ROOT/.storage}/skein"
SKEIN_LAKE="${SKEIN_LAKE:-$SKEIN_STORAGE/test/lake}"
SKEIN_RELEASE="$SKEIN_STORAGE/build/release/duckdb"
mkdir -p "$SKEIN_STORAGE/test/tmp"
export TMPDIR="$SKEIN_STORAGE/test/tmp"

# The sessions of the test scripts compare what the workers return with what this node reads itself, which is
# iceberg_scan('<location>') in most cases: they start with such scans left to this node. A case about distributing
# them turns skein_distribute_files on.
SKEIN_TEST_NODE_SESSION=(-cmd "SET skein_distribute_files = false")
# Every node of a cluster listens, the one a statement is run on too: the sessions listen on a free port. A session
# that becomes a node with a port of its own (SET skein_port) starts from SKEIN_TEST_NODE_SESSION instead.
SKEIN_TEST_SESSION=("${SKEIN_TEST_NODE_SESSION[@]}" -cmd "SET GLOBAL skein_port = 0")
