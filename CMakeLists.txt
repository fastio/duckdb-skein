cmake_minimum_required(VERSION 3.5)

set(TARGET_NAME skein)
set(EXTENSION_NAME ${TARGET_NAME}_extension)

project(${TARGET_NAME})

include_directories(src/include)

# split-source / split-scan delegate Iceberg planning and reading to the iceberg extension's internal C++ API
# (task codec, task executor, table metadata). Both are linked into the same binary (extension_config.cmake).
if(NOT DUCKDB_EXTENSION_ICEBERG_SHOULD_BUILD)
  message(FATAL_ERROR "skein needs the iceberg extension in the same build")
endif()
include_directories(${DUCKDB_EXTENSION_ICEBERG_INCLUDE_PATH})
# split-scan reads the footer of a Parquet file with the parquet extension's reader, to find where its row groups
# begin.
include_directories(${CMAKE_SOURCE_DIR}/extension/parquet/include ${CMAKE_SOURCE_DIR}/third_party/parquet
                    ${CMAKE_SOURCE_DIR}/third_party/thrift)
find_package(roaring CONFIG REQUIRED)
# The wire codec compresses data frames with the lz4 bundled with DuckDB.
include_directories(${CMAKE_SOURCE_DIR}/third_party/lz4)

file(GLOB SKEIN_CONTRACT_SOURCES CONFIGURE_DEPENDS src/contracts/*.cpp)
file(GLOB SKEIN_ICEBERG_SOURCES CONFIGURE_DEPENDS src/iceberg/*.cpp)
file(GLOB SKEIN_DEV_SOURCES CONFIGURE_DEPENDS src/dev/*.cpp)
file(GLOB SKEIN_SPLIT_SOURCES CONFIGURE_DEPENDS src/split/*.cpp)
file(GLOB SKEIN_EXEC_SOURCES CONFIGURE_DEPENDS src/exec/*.cpp)
file(GLOB SKEIN_PLANNER_SOURCES CONFIGURE_DEPENDS src/planner/*.cpp)
file(GLOB SKEIN_WIRE_SOURCES CONFIGURE_DEPENDS src/wire/*.cpp)
file(GLOB SKEIN_MEMBERSHIP_SOURCES CONFIGURE_DEPENDS src/membership/*.cpp)

set(EXTENSION_SOURCES src/skein_extension.cpp ${SKEIN_CONTRACT_SOURCES} ${SKEIN_ICEBERG_SOURCES}
                      ${SKEIN_DEV_SOURCES} ${SKEIN_SPLIT_SOURCES} ${SKEIN_EXEC_SOURCES} ${SKEIN_PLANNER_SOURCES}
                      ${SKEIN_WIRE_SOURCES} ${SKEIN_MEMBERSHIP_SOURCES})

# Static only: a loadable skein would reference the iceberg extension's internal symbols, which no other
# loadable extension exports (and every node must run the same build anyway).
build_static_extension(${TARGET_NAME} ${EXTENSION_SOURCES})
target_link_libraries(${EXTENSION_NAME} iceberg_extension parquet_extension roaring::roaring-headers
                      roaring::roaring-headers-cpp)

install(
  TARGETS ${EXTENSION_NAME}
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
