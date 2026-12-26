#!/usr/bin/env bash
# Entry point of the runner container of docker/regress.yml; test/regress.sh starts it. Copies the sources into the
# build volume (bind mounts are slow for a build of this size; the build directory and vcpkg stay there, so later
# builds are incremental), prepares the catalog and runs test/regress.sh in the container with the same arguments.
set -euo pipefail
mkdir -p /cache/src
# No -t: a changed file gets the time of the copy, so it is newer than what was built from the old one. What is
# excluded is also kept from --delete: the build of the loadable suite (build/) and the Python environment.
rsync -rlpgoD --checksum --delete \
	--exclude /.storage --exclude /build --exclude /.vcpkg --exclude /.cache --exclude "/build_*.log" --exclude /docker/out \
	--exclude "/test/harness/lake/warehouse*" --exclude /test/harness/.venv --exclude /test/harness/.tools \
	--exclude /test/harness/lake/jars --exclude /test/bench/data --exclude /test/bench/.venv \
	--exclude /duckdb_unittest_tempdir \
	/src/ /cache/src/
ln -sfn /opt/bench-venv /cache/src/test/bench/.venv
# The storage of the copy (test/storage.sh) is the volume's skein/, linked in (rsync leaves the excluded .storage be).
# Where a directory took the link's place, a link made now would land inside it and the tests would use the
# directory: what was built there last replaces the volume's, the rest of it goes, and the link is put back.
storage=/cache/src/.storage/skein
mkdir -p /cache/src/.storage /cache/skein/build
if [ -d "$storage" ] && [ ! -L "$storage" ]; then
	echo "build: $storage is a directory; moving its builds to /cache/skein and linking it again"
	for kept in "$storage"/build/* "$storage/vcpkg" "$storage/.cache"; do
		if [ -e "$kept" ]; then
			rm -rf "/cache/skein/${kept#"$storage"/}"
			mv "$kept" "/cache/skein/${kept#"$storage"/}"
		fi
	done
	rm -rf "$storage"
fi
ln -sfn /cache/skein "$storage"
# The volume keeps the build between runs, nothing the tests leave: the catalog of test/bench/gen_data.py names
# tables in a MinIO that is gone, the nodes' and the suites' scratch files belong to the last run. (regress/ is the
# host's log directory, mounted there.)
mkdir -p /cache/skein/test
find /cache/skein/test -mindepth 1 -maxdepth 1 ! -name regress -exec rm -rf {} +
git config --global --add safe.directory "*"
# CMake keeps the compiler it found when it first configured a build directory: builds made with another compiler
# than the image's are removed. vcpkg keeps the packages it built in the volume (keyed by the compiler too).
compiler="$("$CXX" --version | head -1)"
mkdir -p /cache/skein/build /cache/vcpkg-archives
if [ "$(cat /cache/skein/build/.compiler 2> /dev/null)" != "$compiler" ]; then
	echo "build: the compiler is now $compiler; removing the builds made with another"
	rm -rf /cache/skein/build/release /cache/skein/build/relassert /cache/skein/build/tsan /cache/src/build
	echo "$compiler" > /cache/skein/build/.compiler
fi
export VCPKG_DEFAULT_BINARY_CACHE=/cache/vcpkg-archives
# DuckDB's build compiles through ccache when it finds one. The volume keeps the builds themselves, so that is
# switched off, unless the volume is one that does not (CI keeps /cache/ccache and /cache/vcpkg-archives only).
# (compose hands over an unset variable as an empty one, which ccache refuses)
[ -n "${CCACHE_MAXSIZE:-}" ] || unset CCACHE_MAXSIZE
if [ -n "${SKEIN_REGRESS_CCACHE:-}" ]; then
	export CCACHE_DIR=/cache/ccache CCACHE_BASEDIR=/cache/src CCACHE_MAXSIZE="${CCACHE_MAXSIZE:-2G}" CCACHE_NOHASHDIR=1
	ccache --zero-stats > /dev/null
else
	export CCACHE_DISABLE=1
fi
# The ASan runtime as on macOS, where its defaults differ from Linux: no stack-use-after-return check (it makes
# some statements a hundred times slower), no leak check, no check of new / free mismatches, abort on an error.
# No container-overflow check: protobuf comes from vcpkg without ASan, so a repeated field it filled still has
# the marks the headers compiled here put on its unused part, and reading it (StopStages) ends the node.
export ASAN_OPTIONS="detect_stack_use_after_return=0:detect_leaks=0:alloc_dealloc_mismatch=0:detect_deadlocks=0:abort_on_error=1:detect_container_overflow=0"
# (abort_on_error would leave a core file of each failed process in the working directory)
ulimit -c 0
# A compile job of the relassert build (ASan) takes up to about 0.9 GB, a link up to about 4 GB (each loadable
# extension links all of DuckDB): JOBS x 0.9 GB + LINK_JOBS x 4 GB has to fit the docker VM, 12 GB by default.
# Links are among the JOBS; LINK_JOBS caps how many of them run at once, through DuckDB's own ninja pools (by
# default 4 links for a Release build, which relassert is too: 16 GB).
JOBS="${JOBS:-10}"
LINK_JOBS="${LINK_JOBS:-1}"
export CMAKE_BUILD_PARALLEL_LEVEL="$JOBS" VCPKG_MAX_CONCURRENCY="$JOBS"
export EXTRA_CMAKE_FLAGS="${EXTRA_CMAKE_FLAGS:-} -DDUCKDB_RELEASE_LINK_JOBS=$LINK_JOBS -DDUCKDB_DEBUG_LINK_JOBS=$LINK_JOBS"
echo "build: $JOBS jobs, $LINK_JOBS of them links (JOBS=N, LINK_JOBS=N to change)"
if ! /src/docker/catalog.sh > /tmp/catalog.log 2>&1; then
	echo "FAIL  could not prepare the catalog:"
	sed 's/^/      /' /tmp/catalog.log
	exit 1
fi
cd /cache/src
rc=0
test/regress.sh "$@" || rc=$?
[ -z "${SKEIN_REGRESS_CCACHE:-}" ] || ccache --show-stats | sed 's/^/ccache: /'
exit "$rc"
