#!/usr/bin/env bash
# The regression to run before a commit: builds, then runs every suite with the arguments it needs.
#
#   regress.sh                     release build, every suite
#   regress.sh --assert            the build with assertions (relassert) instead
#   regress.sh --both              release, then relassert (they share the node ports, so one after the other)
#   regress.sh [options] <suite>...  only these suites, in the order given
#
# Suites:
#   unit            the sqllogictests under test/ (DuckDB's unittest, restricted to this repository's tests)
#   local           test/local_cluster/run.sh all
#   local:<group>   one group of it, e.g. local:cases
#   cluster         test/cluster/run.sh all
#   cluster:<group> one group of it, e.g. cluster:catalog
#   tpch, tpcds     test/plan_coverage/run.sh <benchmark> --check
#   loadable        the extension template's build (Makefile, into build/ of the repository): the loadable
#                   extension, the sqllogictests with it loaded and a LOAD into a DuckDB without skein. Not part of
#                   the default run; always a release build.
#   build           nothing: only build, into the storage this script resolves (see EXTERNAL_STORAGE_BASE below)
#
# Options:
#   --no-build      do not run make first (the binary must exist)
#   --allow-skip    do not fail when the cluster suite skips a group because MinIO or the catalog is down
#
# A change that is small and does not touch how plans are rewritten needs the release run only; one that rewrites
# plans or operators in place also needs --assert (or --both), because a release build can return the right rows
# by accident where an assertion fails.
#
# The output of each suite goes to $STORAGE/test/regress/<build>/<suite>.log; this script prints one line per
# suite and exits non-zero when one fails.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"

# A shell that did not read the user's profile would build into .storage/ of the repository and find no fixtures
# there. Take the variable from the login shell before giving up.
if [ -z "${EXTERNAL_STORAGE_BASE:-}" ] && [ ! -d "$ROOT/.storage/skein/build" ]; then
	found="$("${SHELL:-/bin/sh}" -lic 'printf %s "$EXTERNAL_STORAGE_BASE"' 2> /dev/null | tail -1)"
	if [ -n "$found" ] && [ -d "$found/skein" ]; then
		export EXTERNAL_STORAGE_BASE="$found"
		echo "EXTERNAL_STORAGE_BASE was not set; using $found from the login shell"
	fi
fi
source "$HERE/storage.sh"

builds=(release)
build=1
allow_skip=0
suites=()
for arg in "$@"; do
	case "$arg" in
	--assert) builds=(relassert) ;;
	--both) builds=(release relassert) ;;
	--no-build) build=0 ;;
	--allow-skip) allow_skip=1 ;;
	-h | --help)
		sed -n '2,/^set -uo/p' "$0" | sed '$d' | sed 's/^# \{0,1\}//'
		exit 0
		;;
	build | loadable | unit | local | local:* | cluster | cluster:* | tpch | tpcds) suites+=("$arg") ;;
	*)
		echo "unknown argument $arg (see --help)" >&2
		exit 2
		;;
	esac
done
[ ${#suites[@]} -gt 0 ] || suites=(unit local cluster tpch tpcds)

needs_fixture=0
needs_services=0
needs_static=0
for suite in "${suites[@]}"; do
	[ "$suite" = loadable ] || needs_static=1
	[ "$suite" = unit ] || [ "$suite" = build ] || [ "$suite" = loadable ] || needs_fixture=1
	case "$suite" in cluster | cluster:secrets | cluster:catalog) needs_services=1 ;; esac
done
if [ "$needs_fixture" = 1 ] && [ ! -d "$SKEIN_LAKE/warehouse/db" ]; then
	echo "no lake fixture under $SKEIN_LAKE (is EXTERNAL_STORAGE_BASE right? see docs/development.md)" >&2
	exit 2
fi
up() { (exec 3<> "/dev/tcp/127.0.0.1/$1") 2> /dev/null; }
if [ "$needs_services" = 1 ] && [ "$allow_skip" = 0 ]; then
	missing=""
	up 9000 || missing="MinIO (docker compose -f docker/compose.yml up -d minio)"
	up 8181 || missing="${missing:+$missing and }the catalog (docker compose -f docker/compose.yml up -d catalog && docker/catalog.sh)"
	if [ -n "$missing" ]; then
		echo "not running: $missing. Start it, or pass --allow-skip." >&2
		exit 2
	fi
fi

# The Makefile builds into build/ of the repository, not into the storage: DuckDB's unity build includes its
# sources by paths relative to the build directory, which a link to another volume breaks.
loadable_suite() {
	local out="$ROOT/build/release" artifact
	if [ "$build" = 1 ]; then
		make -C "$ROOT" -f Makefile.static vcpkg || return 1
		VCPKG_TOOLCHAIN_PATH="$SKEIN_STORAGE/vcpkg/scripts/buildsystems/vcpkg.cmake" GEN=ninja \
			make -C "$ROOT" release || return 1
	fi
	artifact="$out/extension/skein/skein.duckdb_extension"
	"$out/test/unittest" --temp-dir-root "$SKEIN_STORAGE/test/unittest" "$ROOT/test/*" || return 1
	"$out/duckdb" -unsigned -c "LOAD '$artifact'" \
		-c "SELECT skein_version(), skein_iceberg_link_probe(), skein_wire_selftest()" || return 1
}

failed=0
run_suite() { # build, suite
	local dir="$SKEIN_STORAGE/build/$1" log="$SKEIN_STORAGE/test/regress/$1/${2//:/-}.log" start=$SECONDS rc
	mkdir -p "$(dirname "$log")"
	export DUCKDB="$dir/duckdb"
	case "$2" in
	loadable) loadable_suite ;;
	unit) "$dir/test/unittest" --temp-dir-root "$SKEIN_STORAGE/test/unittest" "$ROOT/test/*" ;;
	local) "$HERE/local_cluster/run.sh" all ;;
	local:*) "$HERE/local_cluster/run.sh" "${2#local:}" ;;
	cluster) "$HERE/cluster/run.sh" all ;;
	cluster:*) "$HERE/cluster/run.sh" "${2#cluster:}" ;;
	tpch | tpcds) "$HERE/plan_coverage/run.sh" "$2" --check ;;
	esac > "$log" 2>&1
	rc=$?
	local note
	note="$(grep -E '^(cluster )?checks=|^All tests passed|assertions? in|^results that differ' "$log" | tail -1)"
	[ -n "$note" ] || note="$(grep -v '^$' "$log" | tail -1)"
	if [ "$rc" = 0 ] && [ "$allow_skip" = 0 ] && grep -q 'NOT RUN' "$log"; then
		rc=1
		note="$(grep 'NOT RUN' "$log" | paste -sd';' -)"
	fi
	if [ "$rc" = 0 ]; then
		printf 'ok    %-9s %-16s %4ds  %s\n' "$1" "$2" $((SECONDS - start)) "$note"
	else
		failed=1
		printf 'FAIL  %-9s %-16s %4ds  %s\n      %s\n' "$1" "$2" $((SECONDS - start)) "$note" "$log"
		grep -E '^FAIL|^DIFF|Error' "$log" | head -20 | sed 's/^/      /'
	fi
}

total=$SECONDS
for b in "${builds[@]}"; do
	if [ "$needs_static" = 0 ]; then
		:
	elif [ "$build" = 1 ]; then
		log="$SKEIN_STORAGE/test/regress/$b/build.log"
		mkdir -p "$(dirname "$log")"
		start=$SECONDS
		if ! make -C "$ROOT" -f Makefile.static "$b" > "$log" 2>&1; then
			echo "FAIL  $b build, see $log"
			tail -30 "$log"
			exit 1
		fi
		printf 'ok    %-9s %-16s %4ds\n' "$b" build $((SECONDS - start))
	elif [ ! -x "$SKEIN_STORAGE/build/$b/duckdb" ]; then
		echo "no $b build at $SKEIN_STORAGE/build/$b; run without --no-build" >&2
		exit 2
	fi
	for suite in "${suites[@]}"; do
		[ "$suite" = build ] || run_suite "$b" "$suite"
	done
done
if [ "$failed" = 0 ]; then
	echo "regression passed in $((SECONDS - total))s"
else
	echo "regression FAILED in $((SECONDS - total))s"
fi
exit "$failed"
