# Builds skein the way DuckDB's extension template does: a loadable extension (and a DuckDB with it linked in, for
# the tests) under build/, against the duckdb/ submodule. This is what the community extension CI runs.
#
#   make release     build/release/extension/skein/skein.duckdb_extension, build/release/duckdb
#   make test        the sqllogictests under test/ against that build
#
# lz4 and brpc (the overlay port in vcpkg_ports/) come from vcpkg (vcpkg.json): set VCPKG_TOOLCHAIN_PATH to
# <vcpkg>/scripts/buildsystems/vcpkg.cmake before the build directory is first configured.
#
# The build with the iceberg extension linked in, which the regression (test/regress.sh) and docker/ use, is
# Makefile.static.

PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

EXT_NAME=skein
EXT_CONFIG=${PROJ_DIR}extension_config.cmake

include extension-ci-tools/makefiles/duckdb_extension.Makefile
