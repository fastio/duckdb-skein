// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "duckdb/common/exception.hpp"
#include "skein/planner/cascades.hpp"

namespace skein {

using namespace duckdb; // NOLINT

namespace {

//! The physical expression a node of the chosen plan was built from; null for a node plan extraction added
cascades::GroupExpressionPtr ExpressionOf(const cascades::PlanNode &node, const cascades::Memo &memo) {
	if (node.group_id == cascades::INVALID_GROUP_ID) {
		return nullptr;
	}
	auto group = memo.GetGroup(node.group_id);
	if (node.physical_index >= group->physical_expressions.size()) {
		return nullptr;
	}
	return group->physical_expressions[node.physical_index];
}

void RenderNode(const cascades::PlanNode &node, const cascades::Memo &memo, idx_t depth, string &out) {
	auto &step = *node.step;
	out += string(depth * 2, ' ') + step.serialization_name;
	if (!step.description.empty()) {
		out += " (" + step.description + ")";
	}
	auto expression = ExpressionOf(node, memo);
	if (expression) {
		if (expression->strategy) {
			out += " [" + string(expression->strategy->name) + "]";
		}
		if (!expression->description_suffix.empty()) {
			out += " " + expression->description_suffix;
		}
		out += " " + expression->properties.Dump();
	}
	if (node.has_estimation) {
		out += " rows=" + cascades::FormatFloat(node.rows) + " cost=" + cascades::FormatFloatFmt(node.cost);
		if (node.filter_keeps < 1) {
			out += " filter keeps=" + cascades::FormatFloat(node.filter_keeps);
		}
	}
	out += "\n";
	for (auto &child : node.children) {
		RenderNode(*child, memo, depth + 1, out);
	}
}

void FindViolations(const cascades::PlanNode &node, const Ingestion &ingestion, idx_t exchanges_above,
                    vector<string> &result) {
	auto &step = *node.step;
	auto origin = ingestion.FindOperator(step.origin);
	if (origin && origin->initiator_only && exchanges_above > 0) {
		result.push_back(step.serialization_name + (step.description.empty() ? "" : " (" + step.description + ")") +
		                 " below " + std::to_string(exchanges_above) +
		                 (exchanges_above == 1 ? " exchange" : " exchanges"));
	}
	if (step.kind == cascades::StepKind::EXCHANGE) {
		exchanges_above++;
	}
	for (auto &child : node.children) {
		FindViolations(*child, ingestion, exchanges_above, result);
	}
}

void VerifyHeader(const cascades::Header &header, const cascades::Step &step, const Ingestion &ingestion) {
	ColumnBinding binding;
	for (auto &column : header) {
		if (!ingestion.FindBinding(column.name, binding)) {
			throw InternalException("skein cascades: the column %s of the step %s (%s) of the chosen plan has no "
			                        "binding",
			                        column.name, step.serialization_name, step.description);
		}
	}
}

} // namespace

string RenderCascadesPlan(const cascades::PlanNode &plan, const cascades::Memo &memo) {
	string out;
	RenderNode(plan, memo, 0, out);
	return out;
}

vector<string> FindInitiatorViolations(const cascades::PlanNode &plan, const Ingestion &ingestion) {
	vector<string> result;
	FindViolations(plan, ingestion, 0, result);
	return result;
}

void VerifyCascadesPlan(const cascades::PlanNode &plan, const Ingestion &ingestion) {
	auto &step = *plan.step;
	for (auto &header : step.input_headers) {
		VerifyHeader(header, step, ingestion);
	}
	VerifyHeader(step.output_header, step, ingestion);
	// A step that a rule made anew has no origin; every other one is an operator of the plan or a step that
	// ingestion made up
	if (step.origin != 0 && !ingestion.FindOperator(step.origin) && !ingestion.FindSynthetic(step.origin)) {
		throw InternalException("skein cascades: the step %s (%s) of the chosen plan has the origin %llu, which is "
		                        "none of ingestion",
		                        step.serialization_name, step.description, step.origin);
	}
	for (auto &child : plan.children) {
		VerifyCascadesPlan(*child, ingestion);
	}
}

} // namespace skein
