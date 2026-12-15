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

//! Writes the certificates the tests of TLS use into `directory`, which is there: node_ca.pem, node.pem and
//! node.key (a CA, and a certificate of it for 127.0.0.1 with its key), and the same as stranger*: another CA
void WriteTestCertificates(const duckdb::string &directory);

} // namespace skein
