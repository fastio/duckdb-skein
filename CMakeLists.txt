cmake_minimum_required(VERSION 3.5)

set(TARGET_NAME skein)
set(EXTENSION_NAME ${TARGET_NAME}_extension)
set(LOADABLE_EXTENSION_NAME ${TARGET_NAME}_loadable_extension)

project(${TARGET_NAME})

# The wire codec compresses data frames with lz4. DuckDB compiles its bundled
# copy into the parquet extension only, so a loadable skein cannot count on it:
# lz4 comes from vcpkg (vcpkg.json).
find_package(lz4 CONFIG REQUIRED)

include_directories(src/include)

# src/iceberg/internal is left out here: see SKEIN_ICEBERG_INTERNAL below.
file(GLOB SKEIN_CONTRACT_SOURCES CONFIGURE_DEPENDS src/contracts/*.cpp)
file(GLOB SKEIN_ICEBERG_SOURCES CONFIGURE_DEPENDS src/iceberg/*.cpp
     src/iceberg/functions/*.cpp)
file(GLOB SKEIN_DEV_SOURCES CONFIGURE_DEPENDS src/dev/*.cpp)
file(GLOB SKEIN_SPLIT_SOURCES CONFIGURE_DEPENDS src/split/*.cpp)
file(GLOB SKEIN_EXEC_SOURCES CONFIGURE_DEPENDS src/exec/*.cpp)
file(GLOB SKEIN_PLANNER_SOURCES CONFIGURE_DEPENDS src/planner/*.cpp)
file(GLOB SKEIN_WIRE_SOURCES CONFIGURE_DEPENDS src/wire/*.cpp)
file(GLOB SKEIN_MEMBERSHIP_SOURCES CONFIGURE_DEPENDS src/membership/*.cpp)

set(EXTENSION_SOURCES
    src/skein_extension.cpp
    ${SKEIN_CONTRACT_SOURCES}
    ${SKEIN_ICEBERG_SOURCES}
    ${SKEIN_DEV_SOURCES}
    ${SKEIN_SPLIT_SOURCES}
    ${SKEIN_EXEC_SOURCES}
    ${SKEIN_PLANNER_SOURCES}
    ${SKEIN_WIRE_SOURCES}
    ${SKEIN_MEMBERSHIP_SOURCES})

build_static_extension(${TARGET_NAME} ${EXTENSION_SOURCES})
target_link_libraries(${EXTENSION_NAME} lz4::lz4)

# SKEIN_ICEBERG_INTERNAL (Makefile.static) adds the Iceberg backend over the
# iceberg extension's internal C++ API (src/iceberg/internal) and makes it the
# default. Both extensions then have to be linked into the same binary, so no
# loadable skein is built: no loadable extension exports those symbols. Without
# it skein reaches the iceberg extension through its table functions only, and
# loads next to whichever iceberg extension is installed.
option(SKEIN_ICEBERG_INTERNAL
       "Link the iceberg extension into skein and use its internal C++ API" OFF)
if(SKEIN_ICEBERG_INTERNAL)
  if(NOT DUCKDB_EXTENSION_ICEBERG_SHOULD_BUILD)
    message(
      FATAL_ERROR
        "SKEIN_ICEBERG_INTERNAL needs the iceberg extension in the same build")
  endif()
  find_package(roaring CONFIG REQUIRED)
  file(GLOB SKEIN_ICEBERG_INTERNAL_SOURCES CONFIGURE_DEPENDS
       src/iceberg/internal/*.cpp)
  target_sources(${EXTENSION_NAME} PRIVATE ${SKEIN_ICEBERG_INTERNAL_SOURCES})
  target_compile_definitions(${EXTENSION_NAME} PRIVATE SKEIN_ICEBERG_INTERNAL)
  target_include_directories(${EXTENSION_NAME}
                             PRIVATE ${DUCKDB_EXTENSION_ICEBERG_INCLUDE_PATH})
  target_link_libraries(${EXTENSION_NAME} iceberg_extension
                        roaring::roaring-headers roaring::roaring-headers-cpp)
else()
  build_loadable_extension(${TARGET_NAME} " " ${EXTENSION_SOURCES})
  target_link_libraries(${LOADABLE_EXTENSION_NAME} lz4::lz4)
endif()

install(
  TARGETS ${EXTENSION_NAME}
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
