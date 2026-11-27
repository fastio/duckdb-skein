# The build of Makefile.static: skein and the extensions it builds on, all linked into the DuckDB binary. skein is
# built with SKEIN_ICEBERG_INTERNAL there, which uses internals of the iceberg extension that are not exported to
# loadable extensions.
duckdb_extension_load(skein
    SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}
    LOAD_TESTS
)
duckdb_extension_statically_link(skein)

# In-tree extensions are declared first: statically linked extensions load in declaration order at startup,
# and iceberg needs parquet loaded before it (DuckDB's default config would otherwise only come after this file).
duckdb_extension_load(core_functions)
duckdb_extension_load(parquet)
duckdb_extension_load(json)
duckdb_extension_load(icu)
duckdb_extension_statically_link(core_functions parquet json icu)

# Out-of-tree extensions skein builds on, at the revisions and with the patches DuckDB itself pins for this
# DuckDB commit (duckdb/.github/config/extensions). Bumping the duckdb submodule bumps them too.
include("${EXTENSION_CONFIG_BASE_DIR}/httpfs.cmake")
include("${EXTENSION_CONFIG_BASE_DIR}/avro.cmake")
include("${EXTENSION_CONFIG_BASE_DIR}/iceberg.cmake")
duckdb_extension_statically_link(httpfs avro iceberg)

# Quack: how clients reach a node. skein does not call into it; the statement a client sends over Quack is planned
# and distributed by the node that receives it, like one typed into its shell.
include("${EXTENSION_CONFIG_BASE_DIR}/quack.cmake")
duckdb_extension_statically_link(quack)

# Test data generators used by the sqllogictests.
duckdb_extension_load(tpch)
duckdb_extension_load(tpcds)
duckdb_extension_statically_link(tpch tpcds)
