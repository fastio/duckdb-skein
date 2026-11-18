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
	//! Of a shuffled aggregate whose sub-query ended in order: the rows its producing stage put into the exchange
	//! and those its consuming stage read from it; 0 otherwise
	virtual duckdb::idx_t ExchangeRowsOut() const {
		return 0;
	}
	virtual duckdb::idx_t ExchangeRowsIn() const {
		return 0;
	}
	//! The name the worker asks for splits under: its node, or node~n for the n-th sub-query that took over from a
	//! worker that was lost
	virtual duckdb::string NodeId() = 0;
	//! The workers this one took over from, lost before any of their rows arrived
	virtual duckdb::vector<duckdb::string> Lost() {
		return {};
	}
};

} // namespace skein
