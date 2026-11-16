#pragma once

#include "duckdb/common/string.hpp"

namespace skein {

//! Link check: skein compiles against the iceberg extension's internal headers (task executor, task codec,
//! table metadata) and links them statically. Returns a description of what it touched.
std::string IcebergLinkProbe();

} // namespace skein
