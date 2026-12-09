cmake_minimum_required(VERSION 3.5)

set(TARGET_NAME skein)
set(EXTENSION_NAME ${TARGET_NAME}_extension)
set(LOADABLE_EXTENSION_NAME ${TARGET_NAME}_loadable_extension)

project(${TARGET_NAME})

# Batches of rows between nodes are compressed with lz4. DuckDB compiles its bundled
# copy into the parquet extension only, so a loadable skein cannot count on it:
# lz4 comes from vcpkg (vcpkg.json).
find_package(lz4 CONFIG REQUIRED)

# The node-to-node transport is brpc, from the port in vcpkg_ports/ (vcpkg.json):
# the version StarRocks runs, without glog and thrift and without brpc's
# process-wide pthread_mutex hooks.
find_package(protobuf CONFIG REQUIRED)
find_package(unofficial-brpc CONFIG REQUIRED)

set(SKEIN_PROTO_DIR ${CMAKE_CURRENT_BINARY_DIR}/proto)
file(MAKE_DIRECTORY ${SKEIN_PROTO_DIR})
file(GLOB SKEIN_PROTO_FILES CONFIGURE_DEPENDS src/rpc/*.proto)
set(SKEIN_PROTO_SOURCES)
foreach(proto ${SKEIN_PROTO_FILES})
  get_filename_component(proto_name ${proto} NAME_WE)
  add_custom_command(
    OUTPUT ${SKEIN_PROTO_DIR}/${proto_name}.pb.cc
           ${SKEIN_PROTO_DIR}/${proto_name}.pb.h
    COMMAND protobuf::protoc --cpp_out=${SKEIN_PROTO_DIR}
            -I${CMAKE_CURRENT_SOURCE_DIR}/src/rpc ${proto}
    DEPENDS ${proto} protobuf::protoc
    VERBATIM)
  list(APPEND SKEIN_PROTO_SOURCES ${SKEIN_PROTO_DIR}/${proto_name}.pb.cc)
endforeach()
include_directories(${SKEIN_PROTO_DIR})

include_directories(src/include)

# src/iceberg/internal is left out here: see SKEIN_ICEBERG_INTERNAL below.
file(GLOB SKEIN_CONTRACT_SOURCES CONFIGURE_DEPENDS src/contracts/*.cpp)
file(GLOB SKEIN_ICEBERG_SOURCES CONFIGURE_DEPENDS src/iceberg/*.cpp
     src/iceberg/functions/*.cpp)
file(GLOB SKEIN_DEV_SOURCES CONFIGURE_DEPENDS src/dev/*.cpp)
file(GLOB SKEIN_SPLIT_SOURCES CONFIGURE_DEPENDS src/split/*.cpp)
file(GLOB SKEIN_EXEC_SOURCES CONFIGURE_DEPENDS src/exec/*.cpp)
file(GLOB SKEIN_PLANNER_SOURCES CONFIGURE_DEPENDS src/planner/*.cpp)
file(GLOB SKEIN_MEMBERSHIP_SOURCES CONFIGURE_DEPENDS src/membership/*.cpp)
file(GLOB SKEIN_RPC_SOURCES CONFIGURE_DEPENDS src/rpc/*.cpp)
file(GLOB SKEIN_CASCADES_SOURCES CONFIGURE_DEPENDS src/cascades/*.cpp
     src/cascades/rules/*.cpp)

# SKEIN_TESTING compiles in what only the tests use: the selftests (*selftest.cpp) and the SQL functions that run
# them, the skein_test_* settings and functions, and the hooks they drive on the paths of the queries. A build for
# production (docker/build.sh) turns it off, so that none of that is there to be set or paid for.
option(SKEIN_TESTING "Compile in the selftests and the skein_test_* settings" ON)
if(SKEIN_TESTING)
  add_definitions(-DSKEIN_TESTING)
else()
  foreach(sources SKEIN_CONTRACT_SOURCES SKEIN_EXEC_SOURCES SKEIN_RPC_SOURCES
                  SKEIN_CASCADES_SOURCES)
    list(FILTER ${sources} EXCLUDE REGEX "selftest\\.cpp$")
  endforeach()
endif()

# The Cascades optimizer (src/cascades) is a library of its own: the standard library and nothing of DuckDB, so
# that it runs and is tested without a database (test/cascades/replay). Its objects go into both extensions.
add_library(skein_cascades OBJECT ${SKEIN_CASCADES_SOURCES})
set_target_properties(
  skein_cascades
  PROPERTIES POSITION_INDEPENDENT_CODE ON
             CXX_STANDARD 11
             CXX_STANDARD_REQUIRED ON)
# Built without fused multiply-add, so that a cost is the same bits on every platform and compiler; with it a cost
# could differ in the last bit, and a tie between two plans could go the other way.
if(NOT MSVC)
  target_compile_options(skein_cascades PRIVATE -ffp-contract=off)
endif()

set(EXTENSION_SOURCES
    src/skein_extension.cpp
    $<TARGET_OBJECTS:skein_cascades>
    ${SKEIN_CONTRACT_SOURCES}
    ${SKEIN_ICEBERG_SOURCES}
    ${SKEIN_DEV_SOURCES}
    ${SKEIN_SPLIT_SOURCES}
    ${SKEIN_EXEC_SOURCES}
    ${SKEIN_PLANNER_SOURCES}
    ${SKEIN_MEMBERSHIP_SOURCES}
    ${SKEIN_RPC_SOURCES}
    ${SKEIN_PROTO_SOURCES})

build_static_extension(${TARGET_NAME} ${EXTENSION_SOURCES})
target_link_libraries(${EXTENSION_NAME} lz4::lz4 unofficial::brpc::brpc-static)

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
  target_link_libraries(${LOADABLE_EXTENSION_NAME} lz4::lz4
                        unofficial::brpc::brpc-static)
endif()

install(
  TARGETS ${EXTENSION_NAME}
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
