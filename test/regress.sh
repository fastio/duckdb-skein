#!/usr/bin/env bash
# The regression to run before a commit: builds, then runs every suite with the arguments it needs. All of it runs
# in containers of one docker compose project (docker/regress.yml): the runner builds skein for Linux with clang and
# runs the suites, next to the MinIO and the Iceberg REST catalog the cluster suite needs. The relassert build's ASan
# runs with the defaults it has on macOS (docker/regress-runner.sh).
#
#   regress.sh                     release build, every suite
#   regress.sh --assert            the build with assertions and sanitizers (relassert) instead
#   regress.sh --both              release, then relassert (they share the node ports, so one after the other)
#   regress.sh [options] <suite>...  only these suites, in the order given
#   regress.sh --purge             remove what the regression keeps between runs (see below), and nothing else
#
# Suites:
#   unit            the sqllogictests under test/ (DuckDB's unittest, restricted to this repository's tests)
#   local           test/local_cluster/run.sh all
#   local:<group>   one group of it, e.g. local:cases
#   cluster         test/cluster/run.sh all
#   cluster:<group> one group of it, e.g. cluster:catalog
#   tpch, tpcds     test/plan_coverage/run.sh <benchmark> --check
#   loadable        the extension template's build (Makefile, into build/ of the sources): the loadable
#                   extension, the sqllogictests with it loaded and a LOAD into a DuckDB without skein. Not part of
#                   the default run; always a release build.
#   build           nothing: only build
#
# Options:
#   --no-build      do not run make first (the binary must exist in the build volume)
#   --allow-skip    do not fail when the cluster suite skips a group
#
# Environment: JOBS (build jobs, default 10; a compile takes up to about 0.9 GB), LINK_JOBS (how many of them may
# be links at once, default 1; a link of the relassert build takes up to about 4 GB). JOBS x 0.9 GB + LINK_JOBS x
# 4 GB has to fit the docker VM (12 GB for the defaults). SKEIN_LOCAL_JOBS (see test/local_cluster/run.sh), SKEIN_ICEBERG_BACKEND.
#
# One regression at a time: a second one refuses to start while the first runs (they would share the project).
#
# Docker: the project skein-regress is removed before the run and again when it ends, also when it fails or is
# interrupted: its containers, its network, and MinIO's and the catalog's data. What stays is the build, so that the
# next run builds incrementally: the volume skein-regress-build (the sources, vcpkg, the release and relassert
# builds) and the image skein-regress-runner. --purge removes them too.
#
# The lake fixture is read from $STORAGE/test/lake on the host (see test/storage.sh), mounted at the same path.
#
# A change that is small and does not touch how plans are rewritten needs the release run only; one that rewrites
# plans or operators in place also needs --assert (or --both), because a release build can return the right rows
# by accident where an assertion fails.
#
# Progress: a line per step when it ends, a status line every 15 seconds while a suite runs (checks so far, out of
# as many as the last run had) and every failed check the moment it fails. The output of each suite goes to
# $STORAGE/test/regress/<build>/<suite>.log on the host; the script exits non-zero when one fails.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"

if [ -z "${SKEIN_REGRESS_IN_DOCKER:-}" ]; then
	# On the host: start the compose project, run this script in its runner, remove the project.

	# A shell that did not read the user's profile would look for the fixtures in .storage/ of the repository.
	# Take the variable from the login shell before giving up.
	if [ -z "${EXTERNAL_STORAGE_BASE:-}" ] && [ ! -d "$ROOT/.storage/skein/test/lake" ]; then
		found="$("${SHELL:-/bin/sh}" -lic 'printf %s "$EXTERNAL_STORAGE_BASE"' 2> /dev/null | tail -1)"
		if [ -n "$found" ] && [ -d "$found/skein" ]; then
			export EXTERNAL_STORAGE_BASE="$found"
			echo "EXTERNAL_STORAGE_BASE was not set; using $found from the login shell"
		fi
	fi
	source "$HERE/storage.sh"
	compose() { docker compose --progress quiet -p skein-regress -f "$ROOT/docker/regress.yml" "$@"; }
	docker info > /dev/null 2>&1 || {
		echo "docker is not running: the regression runs in containers (docker/regress.yml)" >&2
		exit 2
	}
	export SKEIN_LAKE SKEIN_REGRESS_LOGS="$SKEIN_STORAGE/test/regress"
	if [ "${1:-}" = --purge ]; then
		compose down -v --remove-orphans --timeout 5 > /dev/null 2>&1
		docker volume rm skein-regress-build > /dev/null 2>&1 && echo "removed the volume skein-regress-build"
		docker image rm skein-regress-runner > /dev/null 2>&1 && echo "removed the image skein-regress-runner"
		exit 0
	fi
	if [ ! -d "$SKEIN_LAKE/warehouse/db" ]; then
		echo "no lake fixture under $SKEIN_LAKE (is EXTERNAL_STORAGE_BASE right? see docs/development.md)" >&2
		exit 2
	fi
	mkdir -p "$SKEIN_REGRESS_LOGS"
	lock="$SKEIN_REGRESS_LOGS/.running"
	if [ -f "$lock" ] && kill -0 "$(cat "$lock")" 2> /dev/null; then
		echo "another regression runs (pid $(cat "$lock")): wait for it, or stop it (Ctrl-C there, or kill $(cat "$lock"))" >&2
		exit 2
	fi
	echo $$ > "$lock"
	cleanup() {
		trap - EXIT INT TERM
		compose down -v --remove-orphans --timeout 5 > /dev/null 2>&1
		rm -f "$lock"
		if [ -n "$(docker ps -aq --filter label=com.docker.compose.project=skein-regress)" ]; then
			echo "containers of skein-regress are left: docker compose -p skein-regress down -v" >&2
		fi
	}
	cleanup
	trap cleanup EXIT
	trap 'echo "interrupted"; exit 130' INT TERM
	start=$SECONDS
	log="$SKEIN_REGRESS_LOGS/docker.log"
	docker volume create skein-regress-build > /dev/null
	if ! compose build runner > "$log" 2>&1 || ! compose up -d --wait minio catalog >> "$log" 2>&1; then
		echo "FAIL  docker: could not build the runner or start the services, see $log"
		tail -20 "$log" | sed 's/^/      /'
		exit 1
	fi
	printf 'ok    %-9s %-16s %4ds\n' docker services $((SECONDS - start))
	compose run --rm -T --no-deps runner "$@"
	exit $?
fi

# In the runner container (docker/regress-runner.sh)
source "$HERE/storage.sh"
LOGS="$SKEIN_STORAGE/test/regress"
SKEIN_REGRESS_HOST_LOGS="${SKEIN_REGRESS_HOST_LOGS:-$LOGS}"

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

needs_static=0
for suite in "${suites[@]}"; do
	[ "$suite" = loadable ] || needs_static=1
done

# The Makefile builds into build/ of the sources, not into the storage: DuckDB's unity build includes its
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

# How many checks the last run of a suite had: the "checks=N" of its log, summed (the cluster suite has two)
expected_checks() {
	[ -f "$1" ] || return 0
	grep -oE '(^| )checks=[0-9]+' "$1" | cut -d= -f2 | awk '{ n += $1 } END { if (n) print n }'
}

# What the status line says about a step that is still running
status_of() { # step, log, progress file, expected checks
	local done failed
	case "$1" in
	build)
		grep -oE '^\[[0-9]+/[0-9]+\]' "$2" 2> /dev/null | tail -1 | tr -d '[]' | sed 's/^/compiled /'
		;;
	tpch | tpcds)
		echo "$(grep -cE '^[0-9]+	' "$2" 2> /dev/null)/$([ "$1" = tpch ] && echo 22 || echo 99) queries"
		;;
	*)
		[ -s "$3" ] || return 0
		done="$(grep -cE '^(ok|FAIL )' "$3")"
		failed="$(grep -c '^FAIL ' "$3")"
		echo "$done${4:+/$4} checks, $failed failed"
		;;
	esac
}

# Runs a step in the background into its log and reports while it runs: the failures as they happen (from the
# progress file the checks append to), a status line every 15 seconds. Returns the step's exit code.
run_step() { # build, step, log, command...
	local b="$1" step="$2" log="$3" progress="$3.progress" expected seen=0 n last=$SECONDS start=$SECONDS pid rc
	shift 3
	expected="$(expected_checks "$log")"
	mkdir -p "$(dirname "$log")"
	: > "$progress"
	SKEIN_PROGRESS="$progress" "$@" > "$log" 2>&1 < /dev/null &
	pid=$!
	while kill -0 "$pid" 2> /dev/null; do
		sleep 1
		n="$(wc -l < "$progress" | tr -d ' ')"
		if [ "$n" -gt "$seen" ]; then
			sed -n "$((seen + 1)),${n}p" "$progress" | grep -v '^ok$' | cut -c1-400 | sed "s/^/      $b $step: /"
			seen=$n
		fi
		if [ $((SECONDS - last)) -ge 15 ]; then
			last=$SECONDS
			printf '..    %-9s %-16s %4ds  %s\n' "$b" "$step" $((SECONDS - start)) "$(status_of "$step" "$log" "$progress" "$expected")"
		fi
	done
	wait "$pid"
	rc=$?
	n="$(wc -l < "$progress" | tr -d ' ')"
	[ "$n" -le "$seen" ] || sed -n "$((seen + 1)),${n}p" "$progress" | grep -v '^ok$' | cut -c1-400 | sed "s/^/      $b $step: /"
	return "$rc"
}

failed=0
run_suite() { # build, suite
	local dir="$SKEIN_STORAGE/build/$1" log="$LOGS/$1/${2//:/-}.log" start=$SECONDS rc
	export DUCKDB="$dir/duckdb"
	case "$2" in
	loadable) run_step "$1" "$2" "$log" loadable_suite ;;
	unit) run_step "$1" "$2" "$log" "$dir/test/unittest" --temp-dir-root "$SKEIN_STORAGE/test/unittest" "$ROOT/test/*" ;;
	local) run_step "$1" "$2" "$log" "$HERE/local_cluster/run.sh" all ;;
	local:*) run_step "$1" "$2" "$log" "$HERE/local_cluster/run.sh" "${2#local:}" ;;
	cluster) run_step "$1" "$2" "$log" "$HERE/cluster/run.sh" all ;;
	cluster:*) run_step "$1" "$2" "$log" "$HERE/cluster/run.sh" "${2#cluster:}" ;;
	tpch | tpcds) run_step "$1" "$2" "$log" "$HERE/plan_coverage/run.sh" "$2" --check ;;
	esac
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
		printf 'FAIL  %-9s %-16s %4ds  %s\n      %s\n' "$1" "$2" $((SECONDS - start)) "$note" "${log/#$LOGS/$SKEIN_REGRESS_HOST_LOGS}"
		grep -E '^FAIL|^[<>] |Error|ERROR|Sanitizer' "$log" | head -20 | cut -c1-400 | sed 's/^/      /'
	fi
}

total=$SECONDS
for b in "${builds[@]}"; do
	if [ "$needs_static" = 0 ]; then
		:
	elif [ "$build" = 1 ]; then
		log="$LOGS/$b/build.log"
		start=$SECONDS
		if ! run_step "$b" build "$log" make -C "$ROOT" -f Makefile.static "$b"; then
			echo "FAIL  $b build, see ${log/#$LOGS/$SKEIN_REGRESS_HOST_LOGS}"
			grep -E 'error|Error' "$log" | head -20 | sed 's/^/      /'
			tail -10 "$log" | sed 's/^/      /'
			exit 1
		fi
		printf 'ok    %-9s %-16s %4ds\n' "$b" build $((SECONDS - start))
	elif [ ! -x "$SKEIN_STORAGE/build/$b/duckdb" ]; then
		echo "no $b build in the volume skein-regress-build; run without --no-build" >&2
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
