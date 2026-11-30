#!/usr/bin/env bash
# Collects the license texts that a binary distribution of skein must carry: skein's own (LICENSE, NOTICE), DuckDB's,
# those of the out-of-tree extensions linked in, and the copyright file of every vcpkg package of the build (brpc's
# with its NOTICE).
#
#   docker/licenses.sh <build dir> <out dir>      e.g. .storage/skein/build/release docker/out/licenses
set -euo pipefail
SKEIN="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
build="$1"
out="$2"

rm -rf "$out"
mkdir -p "$out/third_party"
cp "$SKEIN/LICENSE" "$SKEIN/NOTICE" "$out/"
cp "$SKEIN/duckdb/LICENSE" "$out/third_party/duckdb"
for dir in "$SKEIN"/duckdb/extension/external/*/; do
	cp "$dir/LICENSE" "$out/third_party/duckdb-$(basename "$dir")"
done
found=0
for file in "$build"/vcpkg_installed/*/share/*/copyright; do
	[ -e "$file" ] || continue
	name="$(basename "$(dirname "$file")")"
	# helpers of vcpkg's build, not linked in
	case "$name" in vcpkg-*) continue ;; esac
	cp "$file" "$out/third_party/$name"
	found=$((found + 1))
done
[ "$found" -gt 0 ] || { echo "no vcpkg copyright files under $build/vcpkg_installed" >&2; exit 1; }
