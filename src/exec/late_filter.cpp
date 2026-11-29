#include "skein/exec/late_filter.hpp"

#include "duckdb/planner/filter/expression_filter.hpp"

namespace skein {

using namespace duckdb;

LateFilterSlot::LateFilterSlot(idx_t scan_table_index_p) : scan_table_index(scan_table_index_p) {
}

void LateFilterSlot::Merge(const TableFilterSet &added) {
	if (!added.HasFilters()) {
		return;
	}
	lock_guard<mutex> guard(lock);
	auto merged = filters ? filters->Copy() : make_uniq<TableFilterSet>();
	for (auto &entry : added) {
		merged->PushFilter(entry.GetIndex(), ExpressionFilter::GetExpressionFilter(entry.Filter(), "skein").Copy());
	}
	filters = shared_ptr<const TableFilterSet>(std::move(merged));
	version++;
}

bool LateFilterSlot::Newer(idx_t seen, idx_t &version_out, shared_ptr<const TableFilterSet> &filters_out) const {
	lock_guard<mutex> guard(lock);
	if (version <= seen) {
		return false;
	}
	version_out = version;
	filters_out = filters;
	return true;
}

} // namespace skein
