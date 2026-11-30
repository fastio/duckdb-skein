#!/usr/bin/env bash
# Builds skein for Linux in a container and leaves the binary in docker/out/duckdb and the license texts it must
# carry in docker/out/licenses: what the node image (Dockerfile) is made of. Without the selftests and the
# skein_test_* settings (SKEIN_TESTING, CMakeLists.txt). CI builds the published image the same way
# (.github/workflows/image.yml).
#
#   docker/build.sh            release build
#   JOBS=4 docker/build.sh     compile jobs (default 5: a DuckDB compile job needs about 1 GB)
#
# The sources are copied into the volume skein-build-src (bind mounts are slow for a build of this size); vcpkg and
# the build directory stay in that volume (.storage/skein of the copy), so later builds are incremental.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SKEIN="$(cd "$HERE/.." && pwd)"
JOBS="${JOBS:-5}"

docker build -q -t skein-build -f "$HERE/Dockerfile.build" "$HERE" > /dev/null
mkdir -p "$HERE/out"
docker run --rm \
	-v "$SKEIN:/src:ro" -v skein-build-src:/work -v "$HERE/out:/out" \
	-e CMAKE_BUILD_PARALLEL_LEVEL="$JOBS" -e VCPKG_MAX_CONCURRENCY="$JOBS" \
	skein-build bash -euo pipefail -c '
		# No -t: a changed file gets the time of the copy, so it is newer than what was built from the old one.
		rsync -rlpgoD --checksum --delete \
			--exclude /.storage --exclude /build --exclude /.vcpkg --exclude /.cache --exclude "/build_*.log" --exclude /docker/out \
			--exclude "/test/harness/lake/warehouse*" --exclude /test/harness/.venv --exclude /test/harness/.tools \
			--exclude /test/harness/lake/jars --exclude /test/bench/data \
			/src/ /work/
		cd /work
		git config --global --add safe.directory "*"
		make -f Makefile.static release EXTRA_CMAKE_FLAGS="-DBUILD_UNITTESTS=0 -DSKEIN_TESTING=0 -DVCPKG_INSTALL_OPTIONS=--clean-after-build"
		cp .storage/skein/build/release/duckdb /out/duckdb
		docker/licenses.sh .storage/skein/build/release /out/licenses
	'
ls -la "$HERE/out/duckdb"
