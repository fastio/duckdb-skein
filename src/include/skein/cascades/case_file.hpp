// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#pragma once

#include "skein/cascades/json.hpp"
#include "skein/cascades/memo.hpp"

namespace skein {
namespace cascades {

//! A case file (test/cascades/FORMAT.md): what the optimizer is given for one query
struct CaseFile {
	OptimizerContext context;
	uint64_t task_limit = 0;
	GroupId root_group = INVALID_GROUP_ID;
	ExpressionProperties root_required;
	//! The statistics derived for every group, by group id; absent for a group that the search never reached. More
	//! groups than the memo has at first: rules make groups.
	vector<Optional<ExpressionStatistics>> group_stats;
	//! The statistics hints of the query (`TableStatisticsHints`); null when it has none
	JsonValue hints;

	//! Reads a case and builds its memo as it is after ingestion: one logical expression per group, statistics
	//! on the groups that ingestion sets them on. Throws Error (BAD_ARGUMENTS) for what is not a case file.
	static CaseFile Load(const JsonValue &json, Memo &memo);
};

} // namespace cascades
} // namespace skein
