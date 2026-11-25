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
	//! host:port of the node the sub-query runs on now; empty for a worker of this process and once it has ended
	virtual duckdb::string Address() {
		return duckdb::string();
	}
	//! The node at `address` does not answer any more (`error` says so): when the sub-query still runs there it is
	//! given up as if the connection to the node had been lost
	virtual void Abandon(const duckdb::string &address, const duckdb::string &error) {
	}
};

} // namespace skein
