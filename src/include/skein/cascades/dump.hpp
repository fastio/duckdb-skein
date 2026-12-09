// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#pragma once

#include "skein/cascades/json.hpp"
#include "skein/cascades/memo.hpp"

namespace skein {
namespace cascades {

struct PlanNode;

//! The memo, the steps and the chosen plan of a search as the JSON of test/cascades/FORMAT.md

void WriteSortDescription(JsonWriter &json, const SortDescription &description);
void WriteProperties(JsonWriter &json, const ExpressionProperties &properties);
string PropertiesToJson(const ExpressionProperties &properties);

//! The `step` object. The bucket counts of a read are part of a case file only: elsewhere they are null.
void WriteStep(JsonWriter &json, const Step &step, bool with_read_buckets);
string StepToJson(const Step &step, bool with_read_buckets);

//! `{"kind": "logical" | "physical" | "detached", "index": N}`: where the expression is in its group
string ExpressionRefToJson(const Memo &memo, const GroupExpressionPtr &expression);

//! The `groups` array of an expected output
void WriteGroups(JsonWriter &json, const Memo &memo);
//! A plan node with its children
void WritePlan(JsonWriter &json, const PlanNode &node);

} // namespace cascades
} // namespace skein
