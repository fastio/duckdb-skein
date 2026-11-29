//===----------------------------------------------------------------------===//
// late_filter: runtime filters that reach a stage after it started
//
// A stage that waits for runtime filters may start without them: the initiator let it run before they were
// complete, or the worker's own wait ran out first. The filters that arrive afterwards go into a slot of the
// stage, which the scan of the stage looks at each time it opens a split: the splits it opens from then on are
// pruned by the statistics of their row groups and filtered row by row with them.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/mutex.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/planner/table_filter_set.hpp"

namespace skein {

//! The filters a running stage gets after it started; read by its scans each time they open a split
class LateFilterSlot {
public:
	//! `scan_table_index`: the table index of the scan of the stage the filters are for, keyed by position in its
	//! columns
	explicit LateFilterSlot(duckdb::idx_t scan_table_index);

	const duckdb::idx_t scan_table_index;

	//! Replaces what the slot holds with `filters` merged into it (a column with a filter in both gets the two
	//! ANDed); bumps the version. A set without filters changes nothing.
	void Merge(const duckdb::TableFilterSet &filters);
	//! The version and filters, when the version is newer than `seen`
	bool Newer(duckdb::idx_t seen, duckdb::idx_t &version,
	           duckdb::shared_ptr<const duckdb::TableFilterSet> &filters) const;

private:
	mutable duckdb::mutex lock;
	//! 0 while it holds nothing
	duckdb::idx_t version = 0;
	duckdb::shared_ptr<const duckdb::TableFilterSet> filters;
};

} // namespace skein
