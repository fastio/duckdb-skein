// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#pragma once

#include "duckdb/common/common.hpp"

namespace skein {

//! Round-trips a representative instance of every serializable contract through BinarySerializer and compares
//! the result. Returns a one-line report ("ok: ..."); throws InternalException on the first mismatch.
duckdb::string RunContractsSelftest();

} // namespace skein
