# Builds DuckDB (pinned by the duckdb/ submodule) with skein and the extensions it builds on linked in.
#
#   make vcpkg       clone + bootstrap vcpkg into $(STORAGE)/vcpkg at the tag DuckDB's CI uses (once)
#   make sync        clone the out-of-tree extensions into duckdb/extension/external (once per pin change)
#   make release     optimized build in $(STORAGE)/build/release
#   make reldebug    optimized build with debug info in $(STORAGE)/build/reldebug
#   make debug       debug build in $(STORAGE)/build/debug (about 25 GB)
#   make relassert   optimized build with assertions enabled in $(STORAGE)/build/relassert
#   make test        run the sqllogictests under test/ against the release build
#   make format      clang-format the extension sources
#
# STORAGE is $EXTERNAL_STORAGE_BASE/skein, or .storage/skein in the repository when EXTERNAL_STORAGE_BASE is not
# set: builds, vcpkg and the data of the tests stay out of the source tree (layout in test/storage.sh).
#
# Out-of-tree extensions are synced the way DuckDB's own Makefile does it (DUCKDB_NEW_EXTENSION_BUILD): one clone of
# each extension under duckdb/extension/external, patched, shared by every build directory and kept across
# `make clean`. The sync also writes the merged vcpkg.json of all configured extensions into the build directory;
# the configure step installs it through the vcpkg toolchain.

PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))
EXT_CONFIG := $(PROJ_DIR)extension_config.cmake
EXT_CONFIG_BASE_DIR := $(PROJ_DIR)duckdb/.github/config/extensions
GEN ?= ninja
PYTHON ?= python3

ifeq ($(strip $(EXTERNAL_STORAGE_BASE)),)
STORAGE := $(PROJ_DIR).storage/skein
else
STORAGE := $(patsubst %/,%,$(EXTERNAL_STORAGE_BASE))/skein
endif
BUILD_DIR := $(STORAGE)/build
# the sqllogictests' temp-dir root, by default duckdb_unittest_tempdir in the working directory
UNITTEST := --temp-dir-root '$(STORAGE)/test/unittest' "$(PROJ_DIR)test/*"

# DuckDB's CI pins vcpkg to this tag (duckdb/.github/workflows/Main.yml, vcpkg-commit cd61e1e2)
VCPKG_TAG := 2026.06.24
VCPKG_ROOT ?= $(STORAGE)/vcpkg
VCPKG_TOOLCHAIN := $(VCPKG_ROOT)/scripts/buildsystems/vcpkg.cmake

export DUCKDB_NEW_EXTENSION_BUILD := 1
export VCPKG_TOOLCHAIN_PATH := $(VCPKG_TOOLCHAIN)

ifeq ($(GEN),ninja)
	GENERATOR := -G Ninja
endif

CMAKE_FLAGS := $(GENERATOR) -DDUCKDB_EXTENSION_CONFIGS='$(EXT_CONFIG)' -DEXTENSION_STATIC_BUILD=1 -DBUILD_UNITTESTS=1 \
	-DVCPKG_BUILD=1 -DCMAKE_TOOLCHAIN_FILE='$(VCPKG_TOOLCHAIN)' $(EXTRA_CMAKE_FLAGS)

# sync_into <build dir>: clone / update the extensions and write the merged vcpkg.json into <build dir>
sync_into = mkdir -p $(1) && $(PYTHON) $(PROJ_DIR)duckdb/scripts/sync_out_of_tree_extensions.py \
	--extension-configs '$(EXT_CONFIG)' --extension-config-base-dir '$(EXT_CONFIG_BASE_DIR)' --output-dir '$(1)'

# build_type <build dir> <CMAKE_BUILD_TYPE> [extra cmake flags]
build_type = $(call sync_into,$(1)) && \
	cmake $(CMAKE_FLAGS) $(3) -DCMAKE_BUILD_TYPE=$(2) -DVCPKG_MANIFEST_DIR='$(1)' -S $(PROJ_DIR)duckdb -B $(1) && \
	cmake --build $(1) --config $(2)

.PHONY: vcpkg sync release reldebug debug relassert test test_reldebug test_debug format clean

vcpkg: $(VCPKG_TOOLCHAIN)

$(VCPKG_TOOLCHAIN):
	git clone --branch $(VCPKG_TAG) https://github.com/microsoft/vcpkg $(VCPKG_ROOT)
	$(VCPKG_ROOT)/bootstrap-vcpkg.sh -disableMetrics

sync:
	$(call sync_into,$(BUILD_DIR)/sync)

release: $(VCPKG_TOOLCHAIN)
	$(call build_type,$(BUILD_DIR)/release,Release)

reldebug: $(VCPKG_TOOLCHAIN)
	$(call build_type,$(BUILD_DIR)/reldebug,RelWithDebInfo)

debug: $(VCPKG_TOOLCHAIN)
	$(call build_type,$(BUILD_DIR)/debug,Debug)

relassert: $(VCPKG_TOOLCHAIN)
	$(call build_type,$(BUILD_DIR)/relassert,Release,-DFORCE_ASSERT=1)

test: release
	$(BUILD_DIR)/release/test/unittest $(UNITTEST)

test_reldebug: reldebug
	$(BUILD_DIR)/reldebug/test/unittest $(UNITTEST)

test_debug: debug
	$(BUILD_DIR)/debug/test/unittest $(UNITTEST)

format:
	find $(PROJ_DIR)src -name '*.cpp' -o -name '*.hpp' | xargs clang-format -i --style=file:$(PROJ_DIR)duckdb/.clang-format

# Keeps the synced extension sources (duckdb/extension/external), vcpkg and the data of the tests
clean:
	rm -rf $(BUILD_DIR)
