// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#pragma once

#include "skein/cascades/common.hpp"

namespace skein {
namespace cascades {

//! Where a replay takes the statistics of the groups from
enum class ReplayStatistics : uint8_t {
	//! From the case file, which has those derived for every group (`group_stats`)
	GIVEN,
	//! Derived here, from the statistics that ingestion set on the reads (`prepopulated_stats`) and the hints
	DERIVE
};
//! "given" or "derive"; throws Error (BAD_ARGUMENTS) for anything else
ReplayStatistics ParseReplayStatistics(const string &name);

//! Runs the search of a case file (test/cascades/FORMAT.md) and returns what it did as an expected output of
//! that format: the tasks, the memo after the search, the chosen plan, or the error. One member more than the
//! format has: `group_stats`, the statistics of every group after the search as the case file has them, null for
//! a group without. Throws Error (BAD_ARGUMENTS) for what is not a case file.
string ReplayCase(const string &case_json, ReplayStatistics statistics = ReplayStatistics::GIVEN);

class Optimizer;
class Memo;
struct PlanNode;
struct ExpressionProperties;

//! What a search did, as `ReplayCase` returns it: `plan` is the chosen plan or null, `error` null,
//! "task_budget_exceeded" or "no_plan_at_root". The tasks are those that the optimizer recorded (none without
//! `EnableTrace`).
string SearchResultToJson(const Optimizer &optimizer, const PlanNode *plan, const char *error);

//! A memo as it is after ingestion (one logical expression per group, statistics on the groups that ingestion set
//! them on), written as a case file: `ReplayCase` with DERIVE searches it as the memo would be searched. No
//! hints: the statistics of the reads are on their groups.
string MemoToCaseFile(const Memo &memo, uint64_t task_limit, GroupId root_group,
                      const ExpressionProperties &root_required, const string &sql);

//! The steps of the groups of a case file, read and written again: a JSON array of `step` objects. What is read
//! is all that the library knows of a step, so the array being the steps of the file shows that nothing is lost.
string CaseStepsToJson(const string &case_json);

//! Makes the plan that a case file came from (a step per group, and a full sort where an input is required
//! sorted), gives it to `Optimizer::AddGroup` and compares the memo with that of the case file. Returns nothing
//! when they are the same, else the first difference.
string CheckCaseIngestion(const string &case_json);

} // namespace cascades
} // namespace skein
