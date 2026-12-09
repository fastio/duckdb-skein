#!/usr/bin/env bash
# Builds the replay tool: the Cascades library and its selftest, with no DuckDB.
#
#     replay/build.sh [output]      (default: replay/replay)
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
root="$here/../../.."
out="${1:-$here/replay}"
# -ffp-contract=off: as CMakeLists.txt builds the library
"${CXX:-c++}" -std=c++11 -O1 -ffp-contract=off -Wall -Wextra -Werror -Wshadow -pedantic -I"$root/src/include" \
    "$root"/src/cascades/*.cpp "$root"/src/cascades/rules/*.cpp "$here/main.cpp" -o "$out"
