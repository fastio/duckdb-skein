# The extension template's build (Makefile): skein alone, as a loadable extension, which the tests load from the
# extension repository of the build. The iceberg extension is not part of it; skein reaches the one that is installed through its table
# functions. Makefile.static builds with extension_config_static.cmake instead.
duckdb_extension_load(skein
    SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}
    LOAD_TESTS
)
