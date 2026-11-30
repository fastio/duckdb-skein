// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// transport-selftest: the node-to-node transport within this process
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/string.hpp"

namespace duckdb {
class ClientContext;
} // namespace duckdb

namespace skein {

//! skein_transport_selftest(): credentials, the node health table, Status calls on a server of this process, and
//! batches of chunks through TransmitChunks: encoding, compression choice, backpressure, ends, closing
duckdb::string RunTransportSelftest(duckdb::ClientContext &context);

} // namespace skein
