#!/usr/bin/env bash
# The regression to run before a commit: builds, then runs every suite with the arguments it needs. All of it runs
# in containers of one docker compose project (docker/regress.yml): the runner builds skein for Linux with clang and
# runs the suites, next to the MinIO and the Iceberg REST catalog the cluster suite needs. The relassert build's ASan
# runs with the defaults it has on macOS (docker/regress-runner.sh).
#
#   regress.sh                     release build, every suite
#   regress.sh --assert            the build with assertions and sanitizers (relassert) instead
#   regress.sh --both              release, then relassert (they share the node ports, so one after the other)
#   regress.sh --tsan              the build under ThreadSanitizer (make tsan) instead; its reports fail a suite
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
#   tpch-distributed, tpcds-distributed
#                   test/plan_coverage/run.sh <benchmark> --check --distributed: an exchange costs nothing to
#                   start, so that the statements the default keeps on this node for their size run in stages
#   tpch-workers, tpcds-workers
#                   test/plan_coverage/run.sh <benchmark> --check --distributed with 1 and with 8 in-process
#                   workers: the results and their order against the single-node ones. Not part of the default
#                   run.
#   loadable        the extension template's build (Makefile, into build/ of the sources): the loadable
#                   extension, the sqllogictests with it loaded, a LOAD into a DuckDB without skein and a host
#                   process of DuckDB's C API (test/host/run.sh). Not part of the default run; always a release
#                   build.
#   build           nothing: only build
#
# Options:
#   --no-build      do not run make first (the binary must exist in the build volume)
#   --allow-skip    do not fail when the cluster suite skips a group
#   --leaks         with the relassert build: ASan also reports what is not freed when a process ends
#                   (test/lsan.supp names what is left on purpose)
#
# Environment: JOBS (build jobs, default 10; a compile takes up to about 0.9 GB), LINK_JOBS (how many of them may
# be links at once, default 1; a link of the relassert build takes up to about 4 GB). JOBS x 0.9 GB + LINK_JOBS x
# 4 GB has to fit the docker VM (12 GB for the defaults). SKEIN_LOCAL_JOBS (see test/local_cluster/run.sh), SKEIN_ICEBERG_BACKEND.
# SKEIN_TEST_QUERY_TIMEOUT_MS (see test/storage.sh). SKEIN_REGRESS_CCACHE=1: compile through ccache, kept in the build
# volume (for a volume that does not keep its builds, as in CI). SKEIN_REGRESS_STALL: a suite that writes nothing for this many
# seconds (default 600; 0: no limit) is stuck: it is stopped and fails, and so does the regression, without running
# the suites after it. The sqllogictests reset skein_query_timeout_ms, so this is what ends one of them that hangs.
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
		echo "no lake fixture under $SKEIN_LAKE (is .storage/skein right? see docs/development.md)" >&2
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
	if ! compose build runner > "$log" 2>&1 || ! compose up -d --wait minio catalog etcd >> "$log" 2>&1; then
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
leaks=0
suites=()
for arg in "$@"; do
	case "$arg" in
	--assert) builds=(relassert) ;;
	--both) builds=(release relassert) ;;
	--tsan) builds=(tsan) ;;
	--leaks) leaks=1 ;;
	--no-build) build=0 ;;
	--allow-skip) allow_skip=1 ;;
	-h | --help)
		sed -n '2,/^set -uo/p' "$0" | sed '$d' | sed 's/^# \{0,1\}//'
		exit 0
		;;
	build | loadable | unit | local | local:* | cluster | cluster:* | tpch | tpcds | tpch-distributed | tpcds-distributed | tpch-workers | tpcds-workers)
		suites+=("$arg")
		;;
	*)
		echo "unknown argument $arg (see --help)" >&2
		exit 2
		;;
	esac
done
[ ${#suites[@]} -gt 0 ] || suites=(unit local cluster tpch tpcds tpch-distributed tpcds-distributed)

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
		-c "SELECT skein_version(), skein_iceberg_link_probe(), skein_transport_selftest()" ||
		return 1
	"$ROOT/test/host/run.sh" "$out" || return 1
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
	tpch | tpcds | tpch-distributed | tpcds-distributed)
		echo "$(grep -cE '^[0-9]+	' "$2" 2> /dev/null)/$([ "${1%-distributed}" = tpch ] && echo 22 || echo 99) queries"
		;;
	*)
		[ -s "$3" ] || return 0
		done="$(grep -cE '^(ok|FAIL )' "$3")"
		failed="$(grep -c '^FAIL ' "$3")"
		echo "$done${4:+/$4} checks, $failed failed"
		;;
	esac
}

# Stops a process and what it started, the latter first
stop_tree() { # pid
	local child
	for child in $(pgrep -P "$1" 2> /dev/null); do
		stop_tree "$child"
	done
	kill -9 "$1" 2> /dev/null
}

# Runs a step in the background into its log and reports while it runs: the failures as they happen (from the
# progress file the checks append to), a status line every 15 seconds. Returns the step's exit code. A suite that
# writes nothing to its log or its progress file for SKEIN_REGRESS_STALL seconds is stopped: 124, and `stalled` is
# set. (Not a build: a link says nothing for minutes.)
stall="${SKEIN_REGRESS_STALL:-600}"
stalled=0
run_step() { # build, step, log, command...
	local b="$1" step="$2" log="$3" progress="$3.progress" expected seen=0 n last=$SECONDS start=$SECONDS pid rc
	local size written="" quiet=$SECONDS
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
		size="$(cat "$log" "$progress" 2> /dev/null | wc -c | tr -d ' ')"
		if [ "$size" != "$written" ]; then
			written=$size
			quiet=$SECONDS
		elif [ "$stall" -gt 0 ] && [ "$step" != build ] && [ "$step" != loadable ] && [ $((SECONDS - quiet)) -ge "$stall" ]; then
			stalled=1
			stop_tree "$pid"
			echo "FAIL  stuck: nothing written for ${stall}s (SKEIN_REGRESS_STALL), stopped" >> "$log"
		fi
	done
	wait "$pid" 2> /dev/null
	rc=$?
	[ "$stalled" = 0 ] || rc=124
	n="$(wc -l < "$progress" | tr -d ' ')"
	[ "$n" -le "$seen" ] || sed -n "$((seen + 1)),${n}p" "$progress" | grep -v '^ok$' | cut -c1-400 | sed "s/^/      $b $step: /"
	return "$rc"
}

# The plan coverage of a benchmark for other numbers of in-process workers than the baselines have
workers_coverage() { # benchmark
	local workers rc=0
	for workers in 1 8; do
		echo "== $1, $workers workers"
		SKEIN_LOCAL_WORKERS="$workers" "$HERE/plan_coverage/run.sh" "$1" --check --distributed || rc=1
	done
	return "$rc"
}

# What the sanitizer of a build reports beyond what stops a process at once: the races of the tsan build, and with
# --leaks what a process of the relassert build has not freed when it ends. A process writes its reports to a file
# of its own under `reports` and exits as it would have without them: the tests of a suite check what a statement
# returns, and a node is not asked how it exited. A suite with a report fails.
sanitizer_options() { # build, directory of the reports
	unset TSAN_OPTIONS LSAN_OPTIONS
	export ASAN_OPTIONS="$base_asan_options"
	if [ "$1" = tsan ]; then
		export TSAN_OPTIONS="suppressions=$ROOT/test/tsan.supp:log_path=$2/tsan:exitcode=0:second_deadlock_stack=1:history_size=4"
	elif [ "$1" = relassert ] && [ "$leaks" = 1 ]; then
		export ASAN_OPTIONS="${base_asan_options/detect_leaks=0/detect_leaks=1}:log_path=$2/asan"
		export LSAN_OPTIONS="suppressions=$ROOT/test/lsan.supp:print_suppressions=0:exitcode=0"
	else
		return 1
	fi
	rm -rf "$2"
	mkdir -p "$2"
}
base_asan_options="${ASAN_OPTIONS:-}"

failed=0
run_suite() { # build, suite
	local dir="$SKEIN_STORAGE/build/$1" log="$LOGS/$1/${2//:/-}.log" start=$SECONDS rc
	local reports="$LOGS/$1/sanitizer/${2//:/-}" reported=0
	export DUCKDB="$dir/duckdb"
	sanitizer_options "$1" "$reports" || reports=""
	case "$2" in
	loadable) run_step "$1" "$2" "$log" loadable_suite ;;
	unit) run_step "$1" "$2" "$log" "$dir/test/unittest" --temp-dir-root "$SKEIN_STORAGE/test/unittest" "$ROOT/test/*" ;;
	local) run_step "$1" "$2" "$log" "$HERE/local_cluster/run.sh" all ;;
	local:*) run_step "$1" "$2" "$log" "$HERE/local_cluster/run.sh" "${2#local:}" ;;
	cluster) run_step "$1" "$2" "$log" "$HERE/cluster/run.sh" all ;;
	cluster:*) run_step "$1" "$2" "$log" "$HERE/cluster/run.sh" "${2#cluster:}" ;;
	tpch | tpcds) run_step "$1" "$2" "$log" "$HERE/plan_coverage/run.sh" "$2" --check ;;
	tpch-distributed | tpcds-distributed)
		run_step "$1" "$2" "$log" "$HERE/plan_coverage/run.sh" "${2%-distributed}" --check --distributed
		;;
	tpch-workers | tpcds-workers) run_step "$1" "$2" "$log" workers_coverage "${2%-workers}" ;;
	esac
	rc=$?
	local note
	note="$(grep -E '^(cluster )?checks=|^All tests passed|assertions? in|^results that differ' "$log" | tail -1)"
	[ -n "$note" ] || note="$(grep -v '^$' "$log" | tail -1)"
	if [ "$rc" = 0 ] && [ "$allow_skip" = 0 ] && grep -q 'NOT RUN' "$log"; then
		rc=1
		note="$(grep 'NOT RUN' "$log" | paste -sd';' -)"
	fi
	[ -z "$reports" ] || reported="$(find "$reports" -type f -size +0 | wc -l | tr -d ' ')"
	if [ "$reported" != 0 ]; then
		rc=1
		note="$note; $reported processes with sanitizer reports in ${reports/#$LOGS/$SKEIN_REGRESS_HOST_LOGS}"
	fi
	if [ "$rc" = 0 ]; then
		printf 'ok    %-9s %-16s %4ds  %s\n' "$1" "$2" $((SECONDS - start)) "$note"
	else
		failed=1
		printf 'FAIL  %-9s %-16s %4ds  %s\n      %s\n' "$1" "$2" $((SECONDS - start)) "$note" "${log/#$LOGS/$SKEIN_REGRESS_HOST_LOGS}"
		grep -E '^FAIL|^[<>] |Error|ERROR|Sanitizer' "$log" | head -20 | cut -c1-400 | sed 's/^/      /'
		# (each distinct report once, with how many processes had it)
		[ "$reported" = 0 ] || grep -hE '^SUMMARY: ' "$reports"/* | sort | uniq -c | sort -rn | head -20 | cut -c1-400 | sed 's/^/      /'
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
		# (what a stuck suite started may be left behind, and in the way of the next one)
		[ "$stalled" = 0 ] || break 2
	done
done
if [ "$failed" = 0 ]; then
	echo "regression passed in $((SECONDS - total))s"
else
	echo "regression FAILED in $((SECONDS - total))s"
fi
exit "$failed"
