//===----------------------------------------------------------------------===//
// One worker of a running distributed scan, as the coordinator sees it
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/common.hpp"

namespace skein {

//! Started by its constructor; ends by putting END_OF_STREAM or EXCEPTION into the scan's stream. The destructor
//! waits for it.
class ScanWorker {
public:
	virtual ~ScanWorker() = default;
	//! Stops the sub-query as fast as possible; returns immediately
	virtual void Cancel() = 0;
	virtual duckdb::idx_t Rows() const = 0;
	virtual const duckdb::string &NodeId() const = 0;
};

} // namespace skein
