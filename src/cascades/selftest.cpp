// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/selftest.hpp"

#include "skein/cascades/json.hpp"
#include "skein/cascades/optimizer.hpp"
#include "skein/cascades/rule.hpp"
#include "skein/cascades/statistics_derivation.hpp"

#include <algorithm>
#include <cmath>
#include <limits>

namespace skein {
namespace cascades {

namespace {

struct Test {
	string name;
	size_t checks = 0;

	void Check(bool ok, const char *what, int line) {
		checks++;
		if (!ok) {
			throw Error(ErrorKind::LOGICAL, "cascades selftest: " + name + ": " + what +
			                                    " does not hold (selftest.cpp:" + std::to_string(line) + ")");
		}
	}
	void CheckText(const string &actual, const string &expected, const char *what, int line) {
		checks++;
		if (actual != expected) {
			throw Error(ErrorKind::LOGICAL, "cascades selftest: " + name + ": " + what + " (selftest.cpp:" +
			                                    std::to_string(line) + ") is\n" + actual + "\nand not\n" + expected);
		}
	}
};

#define CHECK(condition)             t.Check((condition), #condition, __LINE__)
#define CHECK_TEXT(actual, expected) t.CheckText((actual), (expected), #actual, __LINE__)
#define CHECK_THROWS(statement)                                                                                        \
	do {                                                                                                               \
		bool thrown = false;                                                                                           \
		try {                                                                                                          \
			statement;                                                                                                 \
		} catch (const Error &) {                                                                                      \
			thrown = true;                                                                                             \
		}                                                                                                              \
		t.Check(thrown, #statement " throws", __LINE__);                                                               \
	} while (false)

//! Equal up to the last few bits, as gtest's EXPECT_DOUBLE_EQ
bool DoubleEq(double left, double right) {
	if (left == right) {
		return true;
	}
	double scale = std::max(std::fabs(left), std::fabs(right));
	return std::fabs(left - right) <= scale * 4 * std::numeric_limits<double>::epsilon();
}

SortDescription SortBy(std::initializer_list<SortColumn> columns) {
	return SortDescription(columns);
}

SortDescription SortByColumns(std::initializer_list<const char *> names) {
	SortDescription description;
	for (auto name : names) {
		description.push_back(SortColumn(name));
	}
	return description;
}

ExpressionProperties Sorted(SortDescription sorting) {
	ExpressionProperties properties;
	properties.sorting = std::move(sorting);
	return properties;
}

ExpressionProperties SingleStream() {
	ExpressionProperties properties;
	properties.stream_layout = StreamLayout::SINGLE;
	return properties;
}

ExpressionProperties DisjointStreams(DistributionColumns columns) {
	ExpressionProperties properties;
	properties.SetDisjointStreams(std::move(columns));
	return properties;
}

ExpressionProperties Distributed(size_t node_count, bool is_replicated, DistributionColumns columns = {},
                                 Names hash_type_names = {}) {
	ExpressionProperties properties;
	properties.distribution.node_count = node_count;
	properties.distribution.is_replicated = is_replicated;
	properties.distribution.columns = std::move(columns);
	properties.distribution.hash_type_names = std::move(hash_type_names);
	return properties;
}

ExpressionProperties PropsAt(size_t node_count, SortDescription sorting = {}) {
	ExpressionProperties properties;
	properties.distribution.node_count = node_count;
	properties.sorting = std::move(sorting);
	return properties;
}

ExpressionProperties PropsFull(size_t node_count, SortDescription sorting, DistributionColumns columns) {
	ExpressionProperties properties;
	properties.distribution.node_count = node_count;
	properties.distribution.columns = std::move(columns);
	properties.sorting = std::move(sorting);
	return properties;
}

size_t HashOf(const ExpressionProperties &properties) {
	return ExpressionPropertiesHash()(properties);
}

ExpressionCost WorkCost(double local_work, double subtree_work) {
	ExpressionCost cost;
	cost.cost = Cost(local_work, 0, 0);
	cost.subtree_cost = Cost(subtree_work, 0, 0);
	return cost;
}

//! A physical expression with a given subtree cost and no step
GroupExpressionPtr CostedExpr(ExpressionProperties properties, double subtree_work) {
	auto expression = std::make_shared<GroupExpression>(StepPtr());
	expression->properties = std::move(properties);
	expression->cost = WorkCost(subtree_work, subtree_work);
	return expression;
}

//! An enforcer of group 0 that an enforcer rule made for `made_for`: it has `output` and requires `input_required`
//! of its own group
GroupExpressionPtr EnforcerExpr(ExpressionProperties made_for, ExpressionProperties output, double cost,
                                ExpressionProperties input_required) {
	auto expression = CostedExpr(std::move(output), cost);
	expression->enforced_for.push_back(std::move(made_for));
	expression->inputs.emplace_back(0, std::move(input_required));
	return expression;
}

size_t BestImplementationCount(const Group &group) {
	size_t count = 0;
	for (auto &entry : group.best_implementations) {
		count += entry.second.size();
	}
	return count;
}

Header OneColumnHeader() {
	HeaderColumn column;
	column.name = "x";
	column.type = "UInt64";
	column.default_width = 8;
	column.width_known = true;
	return Header {column};
}

std::shared_ptr<Step> MakeStep(StepKind kind, const string &name, bool with_input = true) {
	auto step = std::make_shared<Step>();
	step->kind = kind;
	step->name = name;
	step->serialization_name = name;
	if (with_input) {
		step->input_headers.push_back(OneColumnHeader());
	}
	step->has_output_header = true;
	step->output_header = OneColumnHeader();
	return step;
}

StepPtr MakeGather(uint64_t source_buckets, const SortDescription *maintain_sort = nullptr) {
	auto step = MakeStep(StepKind::EXCHANGE, "GatherExchange");
	step->exchange.kind = ExchangeKind::GATHER;
	step->exchange.source_buckets = source_buckets;
	if (maintain_sort) {
		step->exchange.maintains_sort = true;
		step->exchange.maintain_sort = *maintain_sort;
	}
	return step;
}

StepPtr MakeScatter(Names keys, uint64_t result_buckets) {
	auto step = MakeStep(StepKind::EXCHANGE, "ScatterExchange");
	step->exchange.kind = ExchangeKind::SCATTER;
	step->exchange.keys = std::move(keys);
	step->exchange.result_buckets = result_buckets;
	return step;
}

std::shared_ptr<Step> MakeSorting(SortDescription description, uint64_t limit, SortDescription partition_by = {}) {
	auto step = MakeStep(StepKind::SORTING, "Sorting");
	step->sorting.sort_description = std::move(description);
	step->sorting.limit = limit;
	step->sorting.partition_by = std::move(partition_by);
	return step;
}

ExpressionStatistics MakeStats(double rows, double bytes_per_row) {
	ExpressionStatistics statistics;
	statistics.estimated_row_count = rows;
	statistics.estimated_bytes_per_row = bytes_per_row;
	return statistics;
}

//! What rules add their physical expressions with
class TestEnforcerRule : public Rule {
public:
	string GetName() const override {
		return "TestEnforcer";
	}
	bool CheckPattern(const GroupExpressionPtr &, const ExpressionProperties &, const Memo &) const override {
		return true;
	}
	Promise GetPromise() const override {
		return 1;
	}
	bool IsTransformation() const override {
		return false;
	}

protected:
	GroupExpressions ApplyImpl(const GroupExpressionPtr &, const ExpressionProperties &, Memo &) const override {
		return GroupExpressions();
	}
};

// ---- properties

void CascadesProperties_SortingHashMatchesEquality(Test &t) {
	const auto asc = Sorted(SortBy({SortColumn("k", 1)}));
	const auto desc = Sorted(SortBy({SortColumn("k", -1)}));
	const auto asc_again = Sorted(SortBy({SortColumn("k", 1)}));

	CHECK(asc == asc_again);
	CHECK(HashOf(asc) == HashOf(asc_again));
	CHECK(asc != desc);
	CHECK(HashOf(asc) != HashOf(desc));

	// NULLS FIRST or LAST is part of the identity too
	const auto nulls_first = Sorted(SortBy({SortColumn("k", 1, 1)}));
	const auto nulls_last = Sorted(SortBy({SortColumn("k", 1, -1)}));
	CHECK(nulls_first != nulls_last);
	CHECK(HashOf(nulls_first) != HashOf(nulls_last));
}

void CascadesProperties_SortingIgnoresNonComparedFields(Test &t) {
	auto base = SortColumn("k");
	auto with_fill = SortColumn("k");
	with_fill.with_fill = true;

	const auto a = Sorted(SortBy({base}));
	const auto c = Sorted(SortBy({with_fill}));
	CHECK(a == c);
	CHECK(HashOf(a) == HashOf(c));
}

void CascadesProperties_DistributionShapeHash(Test &t) {
	CHECK(HashOf(Distributed(4, false)) != HashOf(Distributed(2, false)));
	CHECK(HashOf(Distributed(4, false)) != HashOf(Distributed(4, true)));
	CHECK(HashOf(Distributed(4, false)) == HashOf(Distributed(4, false)));
}

void CascadesProperties_SortingSatisfaction(Test &t) {
	const auto by_k = SortBy({SortColumn("k")});
	const auto by_k_ts = SortBy({SortColumn("k"), SortColumn("ts")});

	CHECK(ExpressionProperties::IsSortingSatisfiedBy(by_k, by_k_ts));
	CHECK(!ExpressionProperties::IsSortingSatisfiedBy(by_k_ts, by_k));
	CHECK(!ExpressionProperties::IsSortingSatisfiedBy(SortBy({SortColumn("k", 1)}), SortBy({SortColumn("k", -1)})));
	CHECK(ExpressionProperties::IsSortingSatisfiedBy(SortDescription(), by_k));
}

void CascadesProperties_DistributionSatisfaction(Test &t) {
	// The node count and the replication must be equal
	CHECK(!ExpressionProperties::IsDistributionSatisfiedBy(Distributed(4, false).distribution,
	                                                       Distributed(2, false).distribution));
	CHECK(!ExpressionProperties::IsDistributionSatisfiedBy(Distributed(4, false).distribution,
	                                                       Distributed(4, true).distribution));

	// No required columns: any distribution of the shape
	CHECK(ExpressionProperties::IsDistributionSatisfiedBy(Distributed(4, false).distribution,
	                                                      Distributed(4, false, {NameSet {"a"}}).distribution));

	// By position: (a, b) is not satisfied by (b, a)
	const auto required_ab = Distributed(4, false, {NameSet {"a"}, NameSet {"b"}}).distribution;
	const auto existing_ba = Distributed(4, false, {NameSet {"b"}, NameSet {"a"}}).distribution;
	CHECK(!ExpressionProperties::IsDistributionSatisfiedBy(required_ab, existing_ba));
	CHECK(ExpressionProperties::IsDistributionSatisfiedBy(
	    required_ab, Distributed(4, false, {NameSet {"a"}, NameSet {"b"}}).distribution));

	// The hash types must agree
	auto required_typed = Distributed(4, false, {NameSet {"a"}}, Names {"UInt64"}).distribution;
	auto existing_other_type = Distributed(4, false, {NameSet {"a"}}, Names {"UInt32"}).distribution;
	CHECK(!ExpressionProperties::IsDistributionSatisfiedBy(required_typed, existing_other_type));

	// A required name is satisfied by an equal name of the existing set
	const auto required_a = Distributed(4, false, {NameSet {"a"}}).distribution;
	const auto existing_equiv = Distributed(4, false, {NameSet {"a", "b"}}).distribution;
	CHECK(ExpressionProperties::IsDistributionSatisfiedBy(required_a, existing_equiv));
}

void CascadesProperties_DistributionWithoutEnforcer(Test &t) {
	const auto plain = Distributed(4, false, {NameSet {"a"}});
	auto without_enforcer = plain;
	without_enforcer.distribution.without_enforcer = true;

	CHECK(!ExpressionProperties::IsDistributionSatisfiedBy(without_enforcer.distribution, plain.distribution));
	CHECK(
	    ExpressionProperties::IsDistributionSatisfiedBy(without_enforcer.distribution, without_enforcer.distribution));
	// A requirement that accepts an exchange accepts both
	CHECK(ExpressionProperties::IsDistributionSatisfiedBy(plain.distribution, without_enforcer.distribution));
	CHECK(ExpressionProperties::IsDistributionSatisfiedBy(plain.distribution, plain.distribution));

	CHECK(!(plain == without_enforcer));
	CHECK(HashOf(plain) != HashOf(without_enforcer));
}

void CascadesProperties_StreamLayoutSatisfaction(Test &t) {
	const auto unknown = ExpressionProperties();
	const auto single = SingleStream();
	const auto by_a = DisjointStreams({NameSet {"a"}});
	const auto by_ab = DisjointStreams({NameSet {"a"}, NameSet {"b"}});

	// An unknown requirement accepts every layout
	CHECK(ExpressionProperties::IsStreamLayoutSatisfiedBy(unknown, unknown));
	CHECK(ExpressionProperties::IsStreamLayoutSatisfiedBy(unknown, single));
	CHECK(ExpressionProperties::IsStreamLayoutSatisfiedBy(unknown, by_a));

	// One stream satisfies everything
	CHECK(ExpressionProperties::IsStreamLayoutSatisfiedBy(single, single));
	CHECK(ExpressionProperties::IsStreamLayoutSatisfiedBy(by_a, single));
	CHECK(ExpressionProperties::IsStreamLayoutSatisfiedBy(by_ab, single));

	// Unknown and disjoint do not satisfy a requirement of one stream
	CHECK(!ExpressionProperties::IsStreamLayoutSatisfiedBy(single, unknown));
	CHECK(!ExpressionProperties::IsStreamLayoutSatisfiedBy(single, by_a));

	// Streams disjoint on a subset of the required columns keep the required groups whole; a superset splits them
	CHECK(!ExpressionProperties::IsStreamLayoutSatisfiedBy(by_a, unknown));
	CHECK(ExpressionProperties::IsStreamLayoutSatisfiedBy(by_a, by_a));
	CHECK(ExpressionProperties::IsStreamLayoutSatisfiedBy(by_ab, by_a));
	CHECK(!ExpressionProperties::IsStreamLayoutSatisfiedBy(by_a, by_ab));

	const auto by_c = DisjointStreams({NameSet {"c"}});
	CHECK(!ExpressionProperties::IsStreamLayoutSatisfiedBy(by_a, by_c));

	// An equal name of the existing set matches the required set
	const auto by_a_equiv = DisjointStreams({NameSet {"x", "a"}});
	CHECK(ExpressionProperties::IsStreamLayoutSatisfiedBy(by_a, by_a_equiv));
}

void CascadesProperties_StreamLayoutHashAndEquality(Test &t) {
	const auto ab = DisjointStreams({NameSet {"a"}, NameSet {"b"}});
	const auto ba = DisjointStreams({NameSet {"b"}, NameSet {"a"}});
	CHECK(ab == ba);
	CHECK(HashOf(ab) == HashOf(ba));

	// Sets that share their smallest name get one order too
	const auto shared_min = DisjointStreams({NameSet {"a", "b"}, NameSet {"a", "c"}});
	const auto shared_min_swapped = DisjointStreams({NameSet {"a", "c"}, NameSet {"a", "b"}});
	CHECK(shared_min == shared_min_swapped);
	CHECK(HashOf(shared_min) == HashOf(shared_min_swapped));

	CHECK(DisjointStreams({NameSet {"a"}}) != DisjointStreams({NameSet {"b"}}));
	CHECK(HashOf(DisjointStreams({NameSet {"a"}})) != HashOf(DisjointStreams({NameSet {"b"}})));

	CHECK(ExpressionProperties() != SingleStream());
	CHECK(HashOf(ExpressionProperties()) != HashOf(SingleStream()));
	CHECK(SingleStream() != DisjointStreams({NameSet {"a"}}));
}

void CascadesProperties_StreamLayoutInIsSatisfiedBy(Test &t) {
	auto required = Sorted(SortBy({SortColumn("k")}));
	required.SetDisjointStreams({NameSet {"k"}});

	auto existing_plain = Sorted(SortBy({SortColumn("k")}));
	CHECK(!required.IsSatisfiedBy(existing_plain));

	auto existing_single = existing_plain;
	existing_single.stream_layout = StreamLayout::SINGLE;
	CHECK(required.IsSatisfiedBy(existing_single));

	auto existing_disjoint = Sorted(SortBy({SortColumn("k")}));
	existing_disjoint.SetDisjointStreams({NameSet {"k"}});
	CHECK(required.IsSatisfiedBy(existing_disjoint));
}

// ---- best_implementation

void CascadesEnforcerSelection_StrategyBComposesOverKeyedData(Test &t) {
	Group group(0);
	CostConfig cost_config;

	auto keyed = DistributionColumns {NameSet {"a"}};
	const auto gather_input = PropsFull(4, SortByColumns({"k"}), {});
	auto sort_enforcer =
	    EnforcerExpr(gather_input, PropsFull(4, SortByColumns({"k"}), keyed), 50, PropsFull(4, {}, keyed));
	group.UpdateBestImplementation(sort_enforcer, cost_config);

	CHECK(group.GetBestImplementation(gather_input, cost_config).expression == sort_enforcer);
}

void CascadesEnforcerSelection_StrategyAComposes(Test &t) {
	CostConfig cost_config;
	for (auto &made_for : {PropsAt(1), PropsAt(1, SortByColumns({"k"}))}) {
		Group group(0);
		auto gather = EnforcerExpr(made_for, PropsAt(1), 30, PropsAt(4));
		group.UpdateBestImplementation(gather, cost_config);
		CHECK(group.GetBestImplementation(PropsAt(1), cost_config).expression == gather);
	}
}

void CascadesEnforcerSelection_SortDoesNotAnswerItsInput(Test &t) {
	Group group(0);
	CostConfig cost_config;

	auto sort_enforcer =
	    EnforcerExpr(PropsAt(4, SortByColumns({"k"})), PropsAt(4, SortByColumns({"k"})), 5, PropsAt(4));
	group.UpdateBestImplementation(sort_enforcer, cost_config);

	CHECK(group.GetBestImplementation(PropsAt(4), cost_config).expression == nullptr);
	CHECK(group.GetBestImplementation(PropsAt(4, SortByColumns({"k"})), cost_config).expression == sort_enforcer);

	auto base = CostedExpr(PropsAt(4), 100);
	group.UpdateBestImplementation(base, cost_config);
	CHECK(group.GetBestImplementation(PropsAt(4), cost_config).expression == base);
}

void CascadesEnforcerSelection_ShuffleDoesNotAnswerItsInput(Test &t) {
	Group group(0);
	CostConfig cost_config;

	auto keyed = DistributionColumns {NameSet {"a"}};
	auto shuffle = EnforcerExpr(PropsFull(4, {}, keyed), PropsFull(4, {}, keyed), 5, PropsAt(4));
	group.UpdateBestImplementation(shuffle, cost_config);

	CHECK(group.GetBestImplementation(PropsAt(4), cost_config).expression == nullptr);
	CHECK(group.GetBestImplementation(PropsFull(4, {}, keyed), cost_config).expression == shuffle);

	auto base = CostedExpr(PropsAt(4), 100);
	group.UpdateBestImplementation(base, cost_config);
	CHECK(group.GetBestImplementation(PropsAt(4), cost_config).expression == base);
}

void CascadesEnforcerSelection_EnforcerMadeForSeveralRequiredProperties(Test &t) {
	Group group(0);
	CostConfig cost_config;

	auto single_stream = PropsAt(1, SortByColumns({"k"}));
	single_stream.stream_layout = StreamLayout::SINGLE;

	// A sorted gather gives one stream. It is made for required properties without a layout.
	auto sorted_gather =
	    EnforcerExpr(PropsAt(1, SortByColumns({"k"})), single_stream, 10, PropsAt(4, SortByColumns({"k"})));
	group.UpdateBestImplementation(sorted_gather, cost_config);

	CHECK(group.GetBestImplementation(PropsAt(1, SortByColumns({"k"})), cost_config).expression == sorted_gather);
	// It has no sort requirement to answer here: a plain gather is the answer to these
	CHECK(group.GetBestImplementation(PropsAt(1), cost_config).expression == nullptr);

	sorted_gather->enforced_for.push_back(PropsAt(1));
	CHECK(group.GetBestImplementation(PropsAt(1), cost_config).expression == sorted_gather);
}

void CascadesEnforcerSelection_StrongerPropertiesNeedTheRequiredProperties(Test &t) {
	auto single_stream = PropsAt(4);
	single_stream.stream_layout = StreamLayout::SINGLE;
	auto disjoint_streams = PropsAt(4);
	disjoint_streams.SetDisjointStreams({NameSet {"k"}});

	// A scatter gives one stream on each node. It is made for required properties without a layout.
	auto scatter = EnforcerExpr(PropsAt(4), single_stream, 10, PropsAt(1));
	CHECK(scatter->Answers(PropsAt(4)));
	CHECK(scatter->Answers(single_stream));
	CHECK(disjoint_streams.IsSatisfiedBy(single_stream));
	CHECK(!scatter->Answers(disjoint_streams));

	// A shuffle by a column that is equal to another one
	const auto by_a_or_b = PropsFull(4, {}, DistributionColumns {NameSet {"a", "b"}});
	const auto by_a = PropsFull(4, {}, DistributionColumns {NameSet {"a"}});
	auto shuffle = EnforcerExpr(by_a_or_b, by_a_or_b, 10, PropsAt(4));
	CHECK(by_a.IsSatisfiedBy(by_a_or_b));
	CHECK(!shuffle->Answers(by_a));
	shuffle->enforced_for.push_back(by_a);
	CHECK(shuffle->Answers(by_a));
}

void CascadesEnforcerSelection_RuleAddsRequiredPropertiesToEqualEnforcer(Test &t) {
	const auto sorted = SortByColumns({"k"});
	auto gather_output = PropsAt(1, sorted);
	gather_output.stream_layout = StreamLayout::SINGLE;

	for (bool cost_before_second_rule : {true, false}) {
		Memo memo;
		const auto &cost_config = memo.GetContext().cost_config;
		TestEnforcerRule rule;

		auto source = CostedExpr(PropsAt(4, sorted), 100);
		auto group = memo.GetGroup(memo.AddGroup(source));
		group->AddPhysicalExpression(source);

		auto make_sorted_gather = [&](const ExpressionProperties &required_properties) {
			auto gather =
			    MakeEnforcerExpression(source, StepPtr(), PropsAt(4, sorted), gather_output, required_properties);
			gather->cost = WorkCost(10, 110);
			return gather;
		};

		auto gather = make_sorted_gather(PropsAt(1, sorted));
		CHECK(rule.AddPhysicalToMemo(gather, PropsAt(1, sorted), memo).size() == 1);
		if (cost_before_second_rule) {
			group->UpdateBestImplementation(gather, cost_config);
			CHECK(group->GetBestImplementation(PropsAt(1, sorted), cost_config).expression == gather);
			CHECK(group->GetBestImplementation(PropsAt(1), cost_config).expression == nullptr);
		}

		// The equal expression is dropped, and the rule has nothing new to price
		CHECK(rule.AddPhysicalToMemo(make_sorted_gather(PropsAt(1)), PropsAt(1), memo).empty());
		CHECK(group->physical_expressions.size() == 2);
		CHECK(gather->enforced_for.size() == 2);

		if (!cost_before_second_rule) {
			group->UpdateBestImplementation(gather, cost_config);
		}
		CHECK(group->GetBestImplementation(PropsAt(1, sorted), cost_config).expression == gather);
		CHECK(group->GetBestImplementation(PropsAt(1), cost_config).expression == gather);
	}
}

void CascadesEnforcerSelection_FreeExchangesKeepThePlanBelowThem(Test &t) {
	Memo memo;
	OptimizerContext context;
	context.cost_config.network_weight = 0;
	context.cost_config.sequential_weight = 0;
	memo.SetContext(context);
	const auto &cost_config = memo.GetContext().cost_config;
	CostEstimator estimator(memo);

	auto base = CostedExpr(PropsAt(4), 100);
	auto group = memo.GetGroup(memo.AddGroup(base));
	ExpressionStatistics statistics;
	statistics.estimated_row_count = 1000;
	statistics.estimated_bytes_per_row = 10;
	group->statistics = statistics;
	group->AddPhysicalExpression(base);
	group->UpdateBestImplementation(base, cost_config);

	auto gather = MakeEnforcerExpression(base, MakeGather(4), PropsAt(4), PropsAt(1), PropsAt(1));
	group->AddPhysicalExpression(gather);
	gather->cost = estimator.EstimateCost(gather);
	CHECK(gather->cost->buildable);
	group->UpdateBestImplementation(gather, cost_config);

	auto scatter_output = PropsAt(4);
	scatter_output.stream_layout = StreamLayout::SINGLE;
	auto scatter = MakeEnforcerExpression(base, MakeScatter(Names(), 4), PropsAt(1), scatter_output, PropsAt(4));
	group->AddPhysicalExpression(scatter);
	scatter->cost = estimator.EstimateCost(scatter);
	CHECK(scatter->cost->buildable);
	group->UpdateBestImplementation(scatter, cost_config);

	const double base_cost = base->cost->subtree_cost.Total(cost_config);
	CHECK(gather->cost->subtree_cost.Total(cost_config) == base_cost);
	CHECK(scatter->cost->subtree_cost.Total(cost_config) == base_cost);
	CHECK(BestImplementationCount(*group) == 3);

	// The gather is the only answer for one node. Below it the plan on four nodes is the first answer; the
	// scatter costs the same and came later.
	CHECK(group->GetBestImplementation(PropsAt(1), cost_config).expression == gather);
	CHECK(group->GetBestImplementation(PropsAt(4), cost_config, {gather.get()}).expression == base);
	// A chain that has the scatter and the gather on it has no further answer for one node
	CHECK(group->GetBestImplementation(PropsAt(1), cost_config, {scatter.get(), gather.get()}).expression == nullptr);
	// For four nodes it still has the plan below
	CHECK(group->GetBestImplementation(PropsAt(4), cost_config, {scatter.get(), gather.get()}).expression == base);
}

void CascadesEnforcerSelection_EnforcerKeepsOtherImplementations(Test &t) {
	CostConfig cost_config;
	for (bool base_first : {true, false}) {
		Group group(0);
		auto base = CostedExpr(PropsAt(1), 100);
		auto gather = EnforcerExpr(PropsAt(1), PropsAt(1), 10, PropsAt(4));

		group.UpdateBestImplementation(base_first ? base : gather, cost_config);
		group.UpdateBestImplementation(base_first ? gather : base, cost_config);

		CHECK(group.GetBestImplementation(PropsAt(1), cost_config).expression == gather);
		CHECK(group.GetBestImplementation(PropsAt(1), cost_config, {gather.get()}).expression == base);
	}
}

void CascadesEnforcerSelection_CheaperImplementationReplacesEnforcer(Test &t) {
	Group group(0);
	CostConfig cost_config;

	auto gather = EnforcerExpr(PropsAt(1), PropsAt(1), 30, PropsAt(4));
	auto base = CostedExpr(PropsAt(1), 10);
	group.UpdateBestImplementation(gather, cost_config);
	group.UpdateBestImplementation(base, cost_config);

	CHECK(group.GetBestImplementation(PropsAt(1), cost_config).expression == base);
	CHECK(group.GetBestImplementation(PropsAt(1), cost_config, {base.get()}).expression == nullptr);
}

void CascadesBestImplementation_ExpressionWithNewCostStaysOnce(Test &t) {
	Group group(0);
	CostConfig cost_config;

	auto plain = CostedExpr(PropsAt(4), 50);
	auto sorted = CostedExpr(PropsAt(4, SortByColumns({"k"})), 60);
	group.UpdateBestImplementation(plain, cost_config);
	group.UpdateBestImplementation(sorted, cost_config);
	CHECK(BestImplementationCount(group) == 2);
	CHECK(group.GetBestImplementation(PropsAt(4), cost_config).expression == plain);

	group.UpdateBestImplementation(sorted, cost_config);
	CHECK(BestImplementationCount(group) == 2);

	sorted->cost = WorkCost(10, 10);
	group.UpdateBestImplementation(sorted, cost_config);
	CHECK(BestImplementationCount(group) == 1);
	CHECK(group.GetBestImplementation(PropsAt(4), cost_config).expression == sorted);
}

void CascadesBestImplementation_CheapestWins(Test &t) {
	Group group(0);
	CostConfig cost_config;

	auto pricey = CostedExpr(PropsAt(4), 100);
	auto cheap = CostedExpr(PropsAt(4), 10);
	group.UpdateBestImplementation(pricey, cost_config);
	group.UpdateBestImplementation(cheap, cost_config);

	auto best = group.GetBestImplementation(PropsAt(4), cost_config);
	CHECK(best.expression != nullptr);
	CHECK(best.expression == cheap);
}

void CascadesBestImplementation_SortingSatisfactionSelectsImplementation(Test &t) {
	Group group(0);
	CostConfig cost_config;

	auto sorted_k_ts = CostedExpr(PropsAt(4, SortByColumns({"k", "ts"})), 50);
	group.UpdateBestImplementation(sorted_k_ts, cost_config);

	auto for_k = group.GetBestImplementation(PropsAt(4, SortByColumns({"k"})), cost_config);
	CHECK(for_k.expression == sorted_k_ts);

	Group only_k(1);
	only_k.UpdateBestImplementation(CostedExpr(PropsAt(4, SortByColumns({"k"})), 50), cost_config);
	auto for_k_ts = only_k.GetBestImplementation(PropsAt(4, SortByColumns({"k", "ts"})), cost_config);
	CHECK(for_k_ts.expression == nullptr);
}

void CascadesBestImplementation_CheaperDisjointWinsDisjointRequirement(Test &t) {
	Group group(0);
	CostConfig cost_config;

	auto single_props = PropsAt(4, SortByColumns({"k"}));
	single_props.stream_layout = StreamLayout::SINGLE;
	auto single_sort = CostedExpr(single_props, 50);

	auto disjoint_props = PropsAt(4, SortByColumns({"k"}));
	disjoint_props.SetDisjointStreams({NameSet {"k"}});
	auto disjoint_sort = CostedExpr(disjoint_props, 45);

	group.UpdateBestImplementation(single_sort, cost_config);
	group.UpdateBestImplementation(disjoint_sort, cost_config);

	auto disjoint_required = PropsAt(4, SortByColumns({"k"}));
	disjoint_required.SetDisjointStreams({NameSet {"k"}});
	CHECK(group.GetBestImplementation(disjoint_required, cost_config).expression == disjoint_sort);

	// The requirement of one stream is served only by the sort with one stream
	auto single_required = PropsAt(4, SortByColumns({"k"}));
	single_required.stream_layout = StreamLayout::SINGLE;
	CHECK(group.GetBestImplementation(single_required, cost_config).expression == single_sort);
}

void CascadesBestImplementation_MarkWithoutEnforcerOnlyOnTheRequiredDistribution(Test &t) {
	Memo memo;
	TestEnforcerRule rule;
	const GroupId group_id = memo.AddGroup(CostedExpr(PropsAt(1), 1));

	auto physical = [&](ExpressionProperties properties) {
		auto expression = CostedExpr(std::move(properties), 10);
		expression->group_id = group_id;
		return expression;
	};

	const auto keyed = PropsFull(4, {}, DistributionColumns {NameSet {"k"}});
	auto keyed_without_enforcer = keyed;
	keyed_without_enforcer.distribution.without_enforcer = true;
	auto unkeyed_without_enforcer = PropsAt(4);
	unkeyed_without_enforcer.distribution.without_enforcer = true;

	auto with_required_distribution = physical(keyed);
	rule.AddPhysicalToMemo(with_required_distribution, keyed_without_enforcer, memo);
	CHECK(with_required_distribution->properties.distribution.without_enforcer);

	// A rule that copies the required distribution into the properties copies the mark too
	auto other_columns = physical(PropsFull(4, {}, DistributionColumns {NameSet {"other"}}));
	other_columns->properties.distribution.without_enforcer = true;
	rule.AddPhysicalToMemo(other_columns, keyed_without_enforcer, memo);
	CHECK(!other_columns->properties.distribution.without_enforcer);

	auto without_columns = physical(PropsAt(4));
	rule.AddPhysicalToMemo(without_columns, keyed_without_enforcer, memo);
	CHECK(!without_columns->properties.distribution.without_enforcer);

	auto other_node_count = physical(PropsFull(8, {}, DistributionColumns {NameSet {"k"}}));
	rule.AddPhysicalToMemo(other_node_count, keyed_without_enforcer, memo);
	CHECK(!other_node_count->properties.distribution.without_enforcer);

	auto for_plain_requirement = physical(PropsFull(4, SortByColumns({"s"}), DistributionColumns {NameSet {"k"}}));
	rule.AddPhysicalToMemo(for_plain_requirement, keyed, memo);
	CHECK(!for_plain_requirement->properties.distribution.without_enforcer);

	auto for_unkeyed_requirement = physical(PropsAt(4, SortByColumns({"s"})));
	rule.AddPhysicalToMemo(for_unkeyed_requirement, unkeyed_without_enforcer, memo);
	CHECK(!for_unkeyed_requirement->properties.distribution.without_enforcer);
}

void CascadesBestImplementation_RequirementWithoutEnforcer(Test &t) {
	CostConfig cost_config;
	const auto keyed = PropsFull(4, {}, {NameSet {"k"}});
	auto keyed_without_enforcer = keyed;
	keyed_without_enforcer.distribution.without_enforcer = true;

	for (bool exchange_first : {true, false}) {
		Group group(0);
		auto over_exchange = CostedExpr(keyed, 10);
		auto without_exchange = CostedExpr(keyed_without_enforcer, 100);
		group.UpdateBestImplementation(exchange_first ? over_exchange : without_exchange, cost_config);
		group.UpdateBestImplementation(exchange_first ? without_exchange : over_exchange, cost_config);

		CHECK(group.GetBestImplementation(keyed, cost_config).expression == over_exchange);
		CHECK(group.GetBestImplementation(keyed_without_enforcer, cost_config).expression == without_exchange);
	}

	// Without such an implementation the requirement has no plan
	Group only_exchange(0);
	only_exchange.UpdateBestImplementation(CostedExpr(keyed, 10), cost_config);
	CHECK(only_exchange.GetBestImplementation(keyed_without_enforcer, cost_config).expression == nullptr);
}

void CascadesBestImplementation_DistributionShapeIsolation(Test &t) {
	Group group(0);
	CostConfig cost_config;

	auto four_nodes = CostedExpr(PropsAt(4), 40);
	auto one_node = CostedExpr(PropsAt(1), 10);
	group.UpdateBestImplementation(four_nodes, cost_config);
	group.UpdateBestImplementation(one_node, cost_config);

	CHECK(group.GetBestImplementation(PropsAt(4), cost_config).expression == four_nodes);
	CHECK(group.GetBestImplementation(PropsAt(1), cost_config).expression == one_node);
	// No implementation for a shape that was never added
	CHECK(group.GetBestImplementation(PropsAt(2), cost_config).expression == nullptr);
}

// ---- group_dedup

GroupExpressionPtr ExprWithSorting(const char *column, int direction) {
	auto expression = std::make_shared<GroupExpression>(StepPtr());
	expression->properties.sorting = SortBy({SortColumn(column, direction)});
	return expression;
}

GroupExpressionPtr ExprWithInput(GroupId input_group_id) {
	auto expression = std::make_shared<GroupExpression>(StepPtr());
	expression->inputs.emplace_back(input_group_id, ExpressionProperties());
	return expression;
}

void CascadesGroupDedup_StructuralEqualityDistinguishesProperties(Test &t) {
	CHECK(ExprWithSorting("k", 1)->StructurallyEqualTo(*ExprWithSorting("k", 1)));
	// ASC and DESC are two alternatives, not duplicates
	CHECK(!ExprWithSorting("k", 1)->StructurallyEqualTo(*ExprWithSorting("k", -1)));
}

void CascadesGroupDedup_StructuralEqualityDistinguishesInputs(Test &t) {
	CHECK(ExprWithInput(1)->StructurallyEqualTo(*ExprWithInput(1)));
	CHECK(!ExprWithInput(1)->StructurallyEqualTo(*ExprWithInput(2)));

	auto a = ExprWithInput(1);
	auto b = ExprWithInput(1);
	b->inputs[0].required_properties.sorting = SortBy({SortColumn("k", 1)});
	// The same input group with other required properties
	CHECK(!a->StructurallyEqualTo(*b));
}

void CascadesGroupDedup_AddPhysicalExpressionKeepsDistinctAlternatives(Test &t) {
	Group group(0);

	auto first = ExprWithSorting("k", 1);
	CHECK(group.AddPhysicalExpression(first) == first);
	CHECK(group.AddPhysicalExpression(ExprWithSorting("k", 1)) == first);
	CHECK(group.physical_expressions.size() == 1);

	auto opposite = ExprWithSorting("k", -1);
	CHECK(group.AddPhysicalExpression(opposite) == opposite);
	CHECK(group.physical_expressions.size() == 2);
}

void CascadesGroupDedup_AddLogicalExpressionDropsDuplicates(Test &t) {
	Group group(0);

	CHECK(group.AddLogicalExpression(ExprWithInput(1)));
	CHECK(!group.AddLogicalExpression(ExprWithInput(1)));
	CHECK(group.logical_expressions.size() == 1);

	CHECK(group.AddLogicalExpression(ExprWithInput(2)));
	CHECK(group.logical_expressions.size() == 2);
}

// ---- cost_config

void CascadesCostConfig_ValidConfigApplies(Test &t) {
	auto config =
	    ParseCostConfig(R"({"work_weight":2,"network_weight":3,"sequential_weight":4,"exchange_fixed_overhead":5})");
	CHECK(config.work_weight == 2.0);
	CHECK(config.network_weight == 3.0);
	CHECK(config.sequential_weight == 4.0);
	CHECK(config.exchange_fixed_overhead == 5.0);
}

void CascadesCostConfig_ZeroWeightAllowed(Test &t) {
	auto config = ParseCostConfig(R"({"network_weight":0})");
	CHECK(config.network_weight == 0.0);
}

void CascadesCostConfig_NegativeAndNonFiniteWeightsRejected(Test &t) {
	CHECK_THROWS(ParseCostConfig(R"({"work_weight":-1})"));
	CHECK_THROWS(ParseCostConfig(R"({"sequential_weight":-0.001})"));
	// A JSON value that is not an object is no configuration
	CHECK_THROWS(ParseCostConfig("42"));
	CHECK_THROWS(ParseCostConfig("not json"));
}

void CascadesCostConfig_InfinityAbsorbedByTotal(Test &t) {
	Cost unsatisfiable = Cost::Infinity();

	CostConfig zero_network = ParseCostConfig(R"({"network_weight":0})");
	double total = unsatisfiable.Total(zero_network);
	CHECK(!std::isnan(total));
	CHECK(std::isinf(total));

	// One infinite component makes the whole cost infinite
	Cost partial(1.0, std::numeric_limits<double>::infinity(), 1.0);
	CHECK(std::isinf(partial.Total(CostConfig())));

	// Finite costs are as they were
	Cost finite(10.0, 20.0, 0.0);
	CostConfig weights;
	weights.work_weight = 1;
	weights.network_weight = 2;
	weights.sequential_weight = 1000;
	CHECK(DoubleEq(finite.Total(weights), 10.0 + 40.0));
}

// ---- operator_cost

void CascadesOperatorCost_BroadcastJoinBuildsFullTablePerNode(Test &t) {
	CostConfig config;
	auto left = MakeStats(1000000, 10);
	auto right = MakeStats(1000, 10);
	auto output = MakeStats(1000000, 20);
	// (the cost functions of the strategies are reached through a join step)
	auto join = MakeStep(StepKind::JOIN, "Join");

	CostInputs inputs;
	inputs.step = join.get();
	inputs.output_stats = &output;
	inputs.input_stats = {&left, &right};
	inputs.parallelism = 4.0;
	inputs.node_count = 4.0;
	inputs.config = &config;

	const Cost broadcast = EstimateOperatorCost(inputs, GetStrategy(StrategyId::BROADCAST_JOIN));
	const Cost shuffle = EstimateOperatorCost(inputs, GetStrategy(StrategyId::SHUFFLE_JOIN));

	CHECK(broadcast.work > shuffle.work);
	// The build parts differ by the node count exactly; the probe and output parts are equal
	const double probe_and_output = (left.estimated_row_count + output.estimated_row_count) / inputs.parallelism;
	CHECK(DoubleEq(broadcast.work - probe_and_output, (shuffle.work - probe_and_output) * inputs.parallelism));
	CHECK(broadcast.sequential == 0.0);
	CHECK(shuffle.sequential == 0.0);
	CHECK(broadcast.network == 0.0);
	CHECK(shuffle.network == 0.0);
}

// ---- partial_topn_cost

void CascadesPartialTopNCost_GatherPricedOnPhysicalRowsOfSelectedChild(Test &t) {
	const double input_rows = 10000;
	const uint64_t limit = 100;
	const size_t node_count = 4;
	const double bytes_per_row = 10;
	const auto sort_description = SortBy({SortColumn("x", 1, 1)});

	Memo memo;
	CostEstimator estimator(memo);
	const auto &config = memo.GetContext().cost_config;

	// The input: 10000 rows on 4 nodes, a leaf that has its cost
	auto leaf = std::make_shared<GroupExpression>(StepPtr());
	leaf->properties.distribution.node_count = node_count;
	leaf->cost = ExpressionCost();
	auto leaf_group_id = memo.AddGroup(leaf);
	auto leaf_group = memo.GetGroup(leaf_group_id);
	leaf_group->statistics = MakeStats(input_rows, bytes_per_row);
	leaf_group->UpdateBestImplementation(leaf, config);

	// The partial top-N: a sort with the limit on each of the 4 nodes
	auto partial_step = MakeSorting(sort_description, limit);
	partial_step->sorting.partial_top_n = true;
	auto partial = std::make_shared<GroupExpression>(partial_step);
	partial->properties.distribution.node_count = node_count;
	partial->properties.sorting = sort_description;
	partial->inputs.emplace_back(leaf_group_id, leaf->properties);
	auto partial_group_id = memo.AddGroup(partial);
	auto partial_group = memo.GetGroup(partial_group_id);
	// The statistics of the group are trimmed to the limit
	partial_group->statistics = MakeStats(static_cast<double>(limit), bytes_per_row);

	partial->cost = estimator.EstimateCost(partial);
	// Pricing the partial records what it emits: min(10000, 100 * 4) = 400
	CHECK(partial->physical_output_rows.HasValue());
	CHECK(DoubleEq(*partial->physical_output_rows, static_cast<double>(limit * node_count)));
	partial_group->UpdateBestImplementation(partial, config);

	// A sorted gather over the partial: its group statistics say the limit too, but what it moves is priced on
	// the 400 rows of the selected input
	auto gather = std::make_shared<GroupExpression>(MakeGather(node_count, &sort_description));
	gather->properties.distribution.node_count = 1;
	gather->inputs.emplace_back(partial_group_id, partial->properties);
	auto gather_group_id = memo.AddGroup(gather);
	memo.GetGroup(gather_group_id)->statistics = MakeStats(static_cast<double>(limit), bytes_per_row);

	const auto gather_cost = estimator.EstimateCost(gather);
	const double physical_rows = static_cast<double>(limit * node_count);
	CHECK(DoubleEq(gather_cost.cost.network, physical_rows * bytes_per_row));
	// The limit above stops the receiver after the trimmed rows, so the funnel and the merge of the receiver are
	// priced on the limit; the merge of a sender sees the share of its node of the rows that are moved
	CHECK(DoubleEq(gather_cost.cost.sequential,
	               config.exchange_fixed_overhead + config.funnel_sequential_cost_per_row * static_cast<double>(limit) +
	                   config.merge_sequential_cost_per_row * static_cast<double>(limit) +
	                   config.merge_sequential_cost_per_row * physical_rows / static_cast<double>(node_count)));
}

void CascadesPartialTopNCost_PhysicalRowsClampedByInput(Test &t) {
	const double input_rows = 150;
	const uint64_t limit = 100;
	const size_t node_count = 4;
	const auto sort_description = SortBy({SortColumn("x", 1, 1)});

	Memo memo;
	CostEstimator estimator(memo);
	const auto &config = memo.GetContext().cost_config;

	auto leaf = std::make_shared<GroupExpression>(StepPtr());
	leaf->properties.distribution.node_count = node_count;
	leaf->cost = ExpressionCost();
	auto leaf_group_id = memo.AddGroup(leaf);
	memo.GetGroup(leaf_group_id)->statistics = MakeStats(input_rows, 10);
	memo.GetGroup(leaf_group_id)->UpdateBestImplementation(leaf, config);

	auto partial_step = MakeSorting(sort_description, limit);
	partial_step->sorting.partial_top_n = true;
	auto partial = std::make_shared<GroupExpression>(partial_step);
	partial->properties.distribution.node_count = node_count;
	partial->inputs.emplace_back(leaf_group_id, leaf->properties);
	auto partial_group_id = memo.AddGroup(partial);
	memo.GetGroup(partial_group_id)->statistics = MakeStats(static_cast<double>(limit), 10);

	partial->cost = estimator.EstimateCost(partial);
	CHECK(partial->physical_output_rows.HasValue());
	CHECK(DoubleEq(*partial->physical_output_rows, input_rows));
}

void CascadesUnbuildableExpression_UnsatisfiableInputMarksCostUnbuildable(Test &t) {
	Memo memo;
	CostEstimator estimator(memo);
	const auto &config = memo.GetContext().cost_config;

	// A leaf group with an implementation on one node only
	auto leaf = std::make_shared<GroupExpression>(StepPtr());
	leaf->properties.distribution.node_count = 1;
	leaf->cost = ExpressionCost();
	auto leaf_group_id = memo.AddGroup(leaf);
	auto leaf_group = memo.GetGroup(leaf_group_id);
	leaf_group->statistics = MakeStats(100, 10);
	leaf_group->UpdateBestImplementation(leaf, config);

	// A gather whose input requires the leaf on 4 nodes: there is no such implementation
	auto unbuildable = std::make_shared<GroupExpression>(MakeGather(4));
	unbuildable->properties.distribution.node_count = 1;
	ExpressionProperties four_nodes;
	four_nodes.distribution.node_count = 4;
	unbuildable->inputs.emplace_back(leaf_group_id, four_nodes);
	auto group_id = memo.AddGroup(unbuildable);
	memo.GetGroup(group_id)->statistics = MakeStats(100, 10);

	const auto cost = estimator.EstimateCost(unbuildable);
	CHECK(!cost.buildable);

	// A gather that requires the input on one node, which exists, can be built
	auto buildable = std::make_shared<GroupExpression>(MakeGather(1));
	buildable->properties.distribution.node_count = 1;
	ExpressionProperties one_node;
	one_node.distribution.node_count = 1;
	buildable->inputs.emplace_back(leaf_group_id, one_node);
	memo.GetGroup(group_id)->AddPhysicalExpression(buildable);
	buildable->group_id = group_id;

	CHECK(estimator.EstimateCost(buildable).buildable);
}

void CascadesTopNSort_PartitionedBoundedSortIsNotTopN(Test &t) {
	const auto sort_description = SortBy({SortColumn("x", 1, 1)});

	auto plain_bounded = MakeSorting(sort_description, 10);
	CHECK(IsTopNSort(*plain_bounded));

	auto partitioned_bounded = MakeSorting(sort_description, 10, sort_description);
	CHECK(!IsTopNSort(*partitioned_bounded));
}

void CascadesSortedGatherCost_SendAndReceiveMergesPriced(Test &t) {
	const double rows = 10000;
	const size_t node_count = 4;
	const auto sort_description = SortBy({SortColumn("x", 1, 1)});

	Memo memo;
	CostEstimator estimator(memo);
	const auto &config = memo.GetContext().cost_config;

	auto gather_cost_over = [&](StreamLayout layout, bool sorted) {
		auto source = std::make_shared<GroupExpression>(StepPtr());
		source->properties.distribution.node_count = node_count;
		source->properties.sorting = sort_description;
		if (layout == StreamLayout::DISJOINT) {
			source->properties.SetDisjointStreams({NameSet {"x"}});
		} else {
			source->properties.stream_layout = layout;
		}
		source->cost = ExpressionCost();
		auto group_id = memo.AddGroup(source);
		memo.GetGroup(group_id)->statistics = MakeStats(rows, 10);
		memo.GetGroup(group_id)->UpdateBestImplementation(source, config);

		auto gather = std::make_shared<GroupExpression>(MakeGather(node_count, sorted ? &sort_description : nullptr));
		gather->properties.distribution.node_count = 1;
		if (sorted) {
			gather->properties.sorting = sort_description;
		}
		gather->inputs.emplace_back(group_id, source->properties);
		auto gather_group_id = memo.AddGroup(gather);
		memo.GetGroup(gather_group_id)->statistics = MakeStats(rows, 10);
		return estimator.EstimateCost(gather).cost.sequential;
	};

	const double unordered = gather_cost_over(StreamLayout::SINGLE, false);
	const double over_single = gather_cost_over(StreamLayout::SINGLE, true);
	const double over_disjoint = gather_cost_over(StreamLayout::DISJOINT, true);

	// The receiver merges the sorted streams of the buckets into one
	CHECK(DoubleEq(over_single - unordered, config.merge_sequential_cost_per_row * rows));
	// A sender with several streams per node merges the share of its node first
	CHECK(DoubleEq(over_disjoint - over_single,
	               config.merge_sequential_cost_per_row * rows / static_cast<double>(node_count)));
}

// ---- replicated_subplan

GroupExpressionPtr LimitExpression() {
	auto step = MakeStep(StepKind::LIMIT, "Limit");
	step->limit.limit = 10;
	auto expression = std::make_shared<GroupExpression>(step);
	expression->inputs.emplace_back(1, ExpressionProperties());
	return expression;
}

void CascadesReplicatedSubplan_NonWhitelistedStepRefused(Test &t) {
	auto rule = CreateReplicatedSubplanImplementation();
	Memo memo;
	// A limit picks different rows on different nodes: no replicated candidate, also when one is required
	CHECK(!rule->CheckPattern(LimitExpression(), Distributed(4, true), memo));
}

void CascadesReplicatedSubplan_NonReplicatedRequirementRefused(Test &t) {
	auto rule = CreateReplicatedSubplanImplementation();
	Memo memo;

	CHECK(!rule->CheckPattern(LimitExpression(), Distributed(4, false), memo));
	// Replicated on one node is nothing to compute again either
	CHECK(!rule->CheckPattern(LimitExpression(), Distributed(1, true), memo));
}

// ---- dag_name_translation

//! Input `x` renamed to `y`, `materialize(x)` as `m`, and `x + 1` as `computed`
ActionsDag MakeDag() {
	ActionsDag dag;
	auto add = [&](DagNodeType type, const char *name, const char *function, vector<size_t> children, bool output) {
		DagNode node;
		node.type = type;
		node.name = name;
		node.result_type = "UInt64";
		node.function = function;
		node.children = std::move(children);
		dag.nodes.push_back(std::move(node));
		if (type == DagNodeType::INPUT) {
			dag.inputs.push_back(dag.nodes.size() - 1);
		}
		if (output) {
			dag.outputs.push_back(dag.nodes.size() - 1);
		}
		return dag.nodes.size() - 1;
	};
	size_t x = add(DagNodeType::INPUT, "x", "", {}, false);
	add(DagNodeType::ALIAS, "y", "", {x}, true);
	add(DagNodeType::FUNCTION, "m", "materialize", {x}, true);
	size_t one = add(DagNodeType::COLUMN, "1", "", {}, false);
	dag.nodes[one].constant = true;
	add(DagNodeType::FUNCTION, "computed", "plus", {x, one}, true);
	return dag;
}

void CascadesDagNameTranslation_ClassifyOutputNameTracesAliasesAndDetectsComputed(Test &t) {
	auto dag = MakeDag();
	string input_name;

	CHECK(ClassifyOutputName(dag, "y", input_name) == TranslatedName::TRACED);
	CHECK(input_name == "x");
	CHECK(ClassifyOutputName(dag, "m", input_name) == TranslatedName::TRACED);
	CHECK(input_name == "x");
	CHECK(ClassifyOutputName(dag, "computed", input_name) == TranslatedName::COMPUTED);
	// A name that the expressions do not make may be an input column that the step carries around them
	CHECK(ClassifyOutputName(dag, "not_in_dag", input_name) == TranslatedName::PASSTHROUGH);
}

void CascadesDagNameTranslation_ComputedOnlyDistributionColumnsAreUnderivable(Test &t) {
	auto dag = MakeDag();

	// Renamed and materialized columns become the input name; unknown names are kept
	DistributionColumns columns = {NameSet {"y"}, NameSet {"m", "not_in_dag"}};
	CHECK(TranslateDistributionColumns(dag, columns));
	CHECK(columns[0] == NameSet {"x"});
	CHECK((columns[1] == NameSet {"x", "not_in_dag"}));

	// Of a mixed set only the computed name drops out
	DistributionColumns mixed = {NameSet {"y", "computed"}};
	CHECK(TranslateDistributionColumns(dag, mixed));
	CHECK(mixed[0] == NameSet {"x"});

	// A set of computed columns only: the distribution cannot be derived from the input
	DistributionColumns computed_only = {NameSet {"computed"}};
	CHECK(!TranslateDistributionColumns(dag, computed_only));
}

void CascadesDagNameTranslation_ComputedSortKeyOrderIsUnderivable(Test &t) {
	auto dag = MakeDag();

	auto renamed = SortBy({SortColumn("y", 1, 1)});
	CHECK(TranslateSortDescription(dag, renamed));
	CHECK(renamed[0].column == "x");

	auto passthrough = SortBy({SortColumn("not_in_dag", 1, 1)});
	CHECK(TranslateSortDescription(dag, passthrough));
	CHECK(passthrough[0].column == "not_in_dag");

	auto computed = SortBy({SortColumn("computed", 1, 1)});
	CHECK(!TranslateSortDescription(dag, computed));
}

// ---- skein's own cases

//! Every form of the text of properties
void Properties_Dump(Test &t) {
	CHECK_TEXT(ExpressionProperties().Dump(), "{[], {1 nodes, not replicated, }}");
	CHECK_TEXT(PropsAt(4).Dump(), "{[], {4 nodes, not replicated, }}");
	CHECK_TEXT(Distributed(4, true).Dump(), "{[], {4 nodes, replicated, }}");
	CHECK_TEXT(PropsAt(1, SortBy({SortColumn("a", 1), SortColumn("b", -1)})).Dump(),
	           "{[a ASC, b DESC], {1 nodes, not replicated, }}");
	auto with_fill = SortColumn("a");
	with_fill.with_fill = true;
	CHECK_TEXT(Sorted(SortBy({with_fill})).Dump(), "{[a ASC WITH FILL], {1 nodes, not replicated, }}");
	// The names of a set in order, however they were given
	CHECK_TEXT(Distributed(4, false, {NameSet {"b", "a"}, NameSet {"c"}}).Dump(),
	           "{[], {4 nodes, not replicated, {\"a\", \"b\"},{\"c\"}}}");
	auto without_enforcer = Distributed(4, false, {NameSet {"k"}}, Names {"UInt64"});
	without_enforcer.distribution.without_enforcer = true;
	CHECK_TEXT(without_enforcer.Dump(), "{[], {4 nodes, not replicated, {\"k\"}, without enforcer}}");
	CHECK_TEXT(SingleStream().Dump(), "{[], {1 nodes, not replicated, , single stream}}");
	auto disjoint = Distributed(4, false, {NameSet {"g"}});
	disjoint.sorting = SortBy({SortColumn("g"), SortColumn("k")});
	disjoint.SetDisjointStreams({NameSet {"k"}, NameSet {"g"}});
	CHECK_TEXT(disjoint.Dump(),
	           "{[g ASC, k ASC], {4 nodes, not replicated, {\"g\"}, streams disjoint on {\"g\"},{\"k\"}}}");
	auto all = without_enforcer;
	all.stream_layout = StreamLayout::SINGLE;
	CHECK_TEXT(all.Dump(), "{[], {4 nodes, not replicated, {\"k\"}, without enforcer, single stream}}");
	// The mark of a window sort is not printed
	auto for_window = Sorted(SortBy({SortColumn("a")}));
	for_window.sorting_for_window = true;
	CHECK_TEXT(for_window.Dump(), "{[a ASC], {1 nodes, not replicated, }}");
	CHECK(for_window != Sorted(SortBy({SortColumn("a")})));
	CHECK(HashOf(for_window) != HashOf(Sorted(SortBy({SortColumn("a")}))));
}

vector<GroupExpressionPtr> BucketOf(const Group &group, uint64_t key) {
	auto found = group.best_implementations.find(key);
	return found == group.best_implementations.end() ? vector<GroupExpressionPtr>() : found->second;
}

//! The four ways `UpdateBestImplementation` goes for an entry of the bucket
void BestImplementation_Branches(Test &t) {
	CostConfig cost_config;
	const uint64_t four_nodes = 4 << 1;
	const auto sorted_a = PropsAt(4, SortByColumns({"a"}));
	const auto sorted_b = PropsAt(4, SortByColumns({"b"}));

	// 1. The expression is there: it stays once, where it was, also with another cost
	{
		Group group(0);
		auto first = CostedExpr(sorted_a, 50);
		auto second = CostedExpr(sorted_b, 60);
		group.UpdateBestImplementation(first, cost_config);
		group.UpdateBestImplementation(second, cost_config);
		first->cost = WorkCost(70, 70);
		group.UpdateBestImplementation(first, cost_config);
		CHECK((BucketOf(group, four_nodes) == vector<GroupExpressionPtr> {first, second}));
	}
	// 2. An entry has the properties of the new one and does not cost more: the new one stays out, also at
	// the same cost
	{
		Group group(0);
		auto existing = CostedExpr(sorted_a, 50);
		group.UpdateBestImplementation(existing, cost_config);
		group.UpdateBestImplementation(CostedExpr(sorted_a, 50), cost_config);
		group.UpdateBestImplementation(CostedExpr(PropsAt(4), 80), cost_config);
		CHECK((BucketOf(group, four_nodes) == vector<GroupExpressionPtr> {existing}));
	}
	// 3. The new one has the properties of entries and costs less: they go, and the others keep their order
	{
		Group group(0);
		auto plain = CostedExpr(PropsAt(4), 30);
		auto by_b = CostedExpr(sorted_b, 40);
		auto by_a = CostedExpr(sorted_a, 60);
		auto other_b = CostedExpr(PropsAt(4, SortByColumns({"b", "c"})), 55);
		group.UpdateBestImplementation(plain, cost_config);
		group.UpdateBestImplementation(by_b, cost_config);
		group.UpdateBestImplementation(by_a, cost_config);
		group.UpdateBestImplementation(other_b, cost_config);
		CHECK((BucketOf(group, four_nodes) == vector<GroupExpressionPtr> {plain, by_b, by_a, other_b}));

		// Sorted by (a, b), cheaper than what is sorted by a and costlier than the rest
		auto by_a_b = CostedExpr(PropsAt(4, SortByColumns({"a", "b"})), 45);
		group.UpdateBestImplementation(by_a_b, cost_config);
		CHECK((BucketOf(group, four_nodes) == vector<GroupExpressionPtr> {plain, by_b, other_b, by_a_b}));
	}
	// 4. Neither: the new one is appended
	{
		Group group(0);
		auto by_a = CostedExpr(sorted_a, 50);
		auto by_b = CostedExpr(sorted_b, 10);
		auto costlier_plain = CostedExpr(PropsAt(4), 5);
		group.UpdateBestImplementation(by_a, cost_config);
		group.UpdateBestImplementation(by_b, cost_config);
		// (what is sorted satisfies the plain requirement, but costs more)
		group.UpdateBestImplementation(costlier_plain, cost_config);
		CHECK((BucketOf(group, four_nodes) == vector<GroupExpressionPtr> {by_a, by_b, costlier_plain}));
		// Of two answers at the same cost the one that came first is the best
		auto same_cost = CostedExpr(PropsAt(4, SortByColumns({"c"})), 5);
		group.UpdateBestImplementation(same_cost, cost_config);
		CHECK(group.GetBestImplementation(PropsAt(4), cost_config).expression == costlier_plain);
	}
	// A replicated distribution is a bucket of its own
	{
		Group group(0);
		auto replicated = CostedExpr(Distributed(4, true), 1);
		group.UpdateBestImplementation(replicated, cost_config);
		CHECK((BucketOf(group, four_nodes | 1) == vector<GroupExpressionPtr> {replicated}));
		CHECK(group.GetBestImplementation(PropsAt(4), cost_config).expression == nullptr);
	}
}

void Cost_TotalWithInfinityAndZeroWeights(Test &t) {
	const double infinity = std::numeric_limits<double>::infinity();
	CostConfig zero;
	zero.work_weight = 0;
	zero.network_weight = 0;
	zero.sequential_weight = 0;

	CHECK(Cost(1, 2, 3).Total(CostConfig()) == 1 + 2 + 3 * 32.0);
	CHECK(Cost(1, 2, 3).Total(zero) == 0);
	// Each component alone makes the total infinite, whatever its weight
	CHECK(Cost(infinity, 0, 0).Total(zero) == infinity);
	CHECK(Cost(0, infinity, 0).Total(zero) == infinity);
	CHECK(Cost(0, 0, infinity).Total(zero) == infinity);
	CHECK(Cost(std::numeric_limits<double>::quiet_NaN(), 0, 0).Total(CostConfig()) == infinity);

	Cost sum(1, 2, 3);
	sum += Cost(10, 20, 30);
	CHECK(sum.work == 11 && sum.network == 22 && sum.sequential == 33);
	sum += Cost::Infinity();
	CHECK(sum.Total(CostConfig()) == infinity);

	// An infinite subtree never beats a finite one, and is never beaten by nothing
	Group group(0);
	auto finite = CostedExpr(PropsAt(1), 1e300);
	auto impossible = CostedExpr(PropsAt(1), infinity);
	group.UpdateBestImplementation(impossible, zero);
	group.UpdateBestImplementation(finite, zero);
	CHECK(group.GetBestImplementation(PropsAt(1), zero).expression == finite);
}

void CostConfig_AliasAndDump(Test &t) {
	// `cpu_weight` is read when there is no `work_weight`
	CHECK(ParseCostConfig(R"({"cpu_weight":7})").work_weight == 7.0);
	CHECK(ParseCostConfig(R"({"cpu_weight":7,"work_weight":3})").work_weight == 3.0);
	CHECK_THROWS(ParseCostConfig(R"({"cpu_weight":-1})"));
	CHECK_THROWS(ParseCostConfig(R"({"network_weight":"inf"})"));
	CHECK_THROWS(ParseCostConfig(R"({"network_weight":"nan"})"));
	CHECK_THROWS(ParseCostConfig(R"({"network_weight":true})"));
	CHECK_THROWS(ParseCostConfig("[1]"));
	// An unknown field is ignored
	CHECK(ParseCostConfig(R"({"no_such_weight":1})").work_weight == 1.0);
	CHECK(ParseCostConfig("{}").unknown_leaf_cost == 100500.0);
	CHECK_TEXT(CostConfig().Dump(), "{\"exchange_fixed_overhead\":3000,\"expression_cost_per_row\":0.1,"
	                                "\"funnel_sequential_cost_per_row\":1,\"hash_table_build_cost_per_byte\":0.03,"
	                                "\"hash_table_build_factor\":2,"
	                                "\"merge_sequential_cost_per_row\":1,\"network_weight\":1,\"sequential_weight\":32,"
	                                "\"unknown_leaf_cost\":100500,\"work_weight\":1}");
	auto parsed = ParseCostConfig(CostConfig().Dump());
	CHECK(parsed.sequential_weight == 32.0 && parsed.expression_cost_per_row == 0.1);
}

void Step_OriginIsNotIdentity(Test &t) {
	auto step = MakeStep(StepKind::LIMIT, "Limit");
	step->description = "preliminary LIMIT";
	step->origin = 7;
	auto same_but_origin = step->Clone();
	CHECK(same_but_origin->origin == 7);
	same_but_origin->origin = 8;

	auto left = std::make_shared<GroupExpression>(step);
	auto right = std::make_shared<GroupExpression>(StepPtr(same_but_origin));
	left->inputs.emplace_back(1, ExpressionProperties());
	right->inputs.emplace_back(1, ExpressionProperties());
	CHECK(left->GetName() == right->GetName());
	CHECK(left->GetDescription() == "Limit preliminary LIMIT");
	CHECK(left->GetDescription() == right->GetDescription());
	CHECK(left->StructurallyEqualTo(*right));
	CHECK(left->Fingerprint() == right->Fingerprint());

	// The group keeps the one that came first, with its origin
	Group group(0);
	CHECK(group.AddPhysicalExpression(left) == left);
	CHECK(group.AddPhysicalExpression(right) == left);
	CHECK(group.physical_expressions[0]->GetStep()->origin == 7);

	// A copy of an expression shares the step, and so the origin; a step that is made anew has none
	GroupExpression copy(*left);
	CHECK(copy.GetStep()->origin == 7);
	CHECK(Step().origin == 0);

	// Another description is another expression
	auto described = step->Clone();
	described->description = "other";
	auto other = std::make_shared<GroupExpression>(StepPtr(described));
	other->inputs.emplace_back(1, ExpressionProperties());
	CHECK(!left->StructurallyEqualTo(*other));
	// And so is another strategy
	GroupExpression with_strategy(*left);
	with_strategy.strategy = GetStrategy(StrategyId::REPLICATED_SUBPLAN);
	CHECK(!left->StructurallyEqualTo(with_strategy));
}

void Strategy_Names(Test &t) {
	const char *names[] = {"Local HashJoin",     "Broadcast HashJoin", "Shuffle HashJoin", "LocalAggregation",
	                       "ShuffleAggregation", "PartialAggregation", "Window",           "LocalDistinct",
	                       "ShuffleDistinct",    "LocalMerge",         "ShuffleMerge",     "Replicated",
	                       "ParallelRead",       "ReplicatedRead"};
	size_t count = 0;
	for (auto name : names) {
		auto strategy = FindStrategy(name);
		CHECK(strategy != nullptr);
		CHECK(GetStrategy(strategy->id) == strategy);
		count++;
	}
	CHECK(count == 14);
	CHECK(FindStrategy("Local") == nullptr);
}

void Format_Floats(Test &t) {
	CHECK_TEXT(FormatFloat(0), "0");
	CHECK_TEXT(FormatFloat(100000000), "100000000");
	CHECK_TEXT(FormatFloat(0.1), "0.1");
	CHECK_TEXT(FormatFloat(4529087930.455344), "4529087930.455344");
	CHECK_TEXT(FormatFloat(118943181.81818181), "118943181.81818181");
	CHECK_TEXT(FormatFloat(1e20), "100000000000000000000");
	CHECK_TEXT(FormatFloat(1e21), "1e21");
	CHECK_TEXT(FormatFloat(1.5e-7), "1.5e-7");
	CHECK_TEXT(FormatFloat(std::numeric_limits<double>::infinity()), "inf");
	CHECK_TEXT(FormatFloatFmt(0), "0");
	CHECK_TEXT(FormatFloatFmt(2657542475.9098897), "2657542475.9098897");
	CHECK_TEXT(FormatFloatFmt(1e15), "1000000000000000");
	CHECK_TEXT(FormatFloatFmt(1e16), "1e+16");
	CHECK_TEXT(FormatFloatFmt(1.8446744073709552e19), "1.8446744073709552e+19");
	CHECK_TEXT(FormatFloatFmt(0.0001), "0.0001");
	CHECK_TEXT(FormatFloatFmt(0.00001), "1e-05");
	CHECK_TEXT(FormatFloatFmt(std::numeric_limits<double>::infinity()), "inf");
}

void Json_Parse(Test &t) {
	auto document = JsonValue::Parse(R"( {"a": [1, -2.5e3, "x\né😀"], "b": {"c": null, "d": true},
	                                     "big": 18446744073709551615, "inf": "inf"} )");
	CHECK(document.At("a").AsArray().size() == 3);
	CHECK(document.At("a").AsArray()[0].AsUInt64() == 1);
	CHECK(document.At("a").AsArray()[1].AsDouble() == -2500.0);
	CHECK(document.At("a").AsArray()[2].AsString() == "x\n\xc3\xa9\xf0\x9f\x98\x80");
	CHECK(document.At("b").At("c").IsNull());
	CHECK(document.At("b").At("d").AsBool());
	CHECK(document.At("big").AsUInt64() == std::numeric_limits<uint64_t>::max());
	CHECK(std::isinf(document.At("inf").AsDouble()));
	CHECK(document.Find("no") == nullptr);
	CHECK(document.Members()[0].first == "a");
	CHECK_THROWS(document.At("no"));
	CHECK_THROWS(document.At("a").AsString());
	CHECK_THROWS(document.At("a").AsArray()[1].AsUInt64());
	CHECK_THROWS(JsonValue::Parse(""));
	CHECK_THROWS(JsonValue::Parse("{\"a\":1,}"));
	CHECK_THROWS(JsonValue::Parse("[1 2]"));
	CHECK_THROWS(JsonValue::Parse("{} x"));
	CHECK_THROWS(JsonValue::Parse("\"open"));
	CHECK_THROWS(JsonValue::Parse(string(100000, '[')));
	CHECK_TEXT(JsonQuote("a\"b\\c\n\x01"), "\"a\\\"b\\\\c\\n\\u0001\"");
}

// ---- task_limit

void CascadesTaskLimit_OverrideOnlyLowersTheBudget(Test &t) {
	// No override -> the built-in default
	CHECK(EffectiveTaskLimit(0) == DEFAULT_TASK_LIMIT);
	CHECK(DEFAULT_TASK_LIMIT == 100000);
	// Below the cap -> used as it is
	CHECK(EffectiveTaskLimit(5) == 5);
	// Equal to the cap -> the cap
	CHECK(EffectiveTaskLimit(100000) == DEFAULT_TASK_LIMIT);
	// Above the cap -> clamped back to the cap
	CHECK(EffectiveTaskLimit(100000000) == DEFAULT_TASK_LIMIT);
}

// The search

void Search_RulesInOrder(Test &t) {
	class NoStatistics : public StatisticsSource {
	public:
		void DeriveStatistics(Memo &, GroupId) override {
		}
	};
	NoStatistics statistics;
	Optimizer optimizer(statistics);
	auto names = [](const vector<RulePtr> &rules) {
		string result;
		for (auto &rule : rules) {
			result += rule->GetName() + ":" + std::to_string(rule->GetPromise()) + " ";
		}
		return result;
	};
	CHECK_TEXT(names(optimizer.GetTransformationRules()),
	           "JoinCommutativity:2000 TwoStageAggregation:2000 AggregationPushdown:2000 TwoStageTopN:5000 ");
	CHECK_TEXT(names(optimizer.GetImplementationRules()),
	           "HashJoin:2000 DefaultImplementation:1 DistributionPassthrough:1 Union:1 Aggregation:3000 Distinct:3000 "
	           "MergingAggregation:3000 LocalRead:1 ParallelRead:5000 ReplicatedRead:5000 ReplicatedSubplan:5000 "
	           "TopN:5000 Window:5000 ");
	CHECK_TEXT(names(optimizer.GetEnforcerRules()), "DistributionEnforcer:1000 SortingEnforcer:1000 ");
}

// ---- join_stats

void CascadesJoinStats_JoinKeyNdvMinRespectsPreservedSide(Test &t) {
	auto update = [](const char *kind, const char *strictness, uint64_t left_ndv, uint64_t right_ndv) {
		ColumnStatistics left;
		left.num_distinct_values = left_ndv;
		ColumnStatistics right;
		right.num_distinct_values = right_ndv;
		UpdateJoinKeyDistinctCounts(left, right, kind, strictness);
		return std::make_pair(left.num_distinct_values, right.num_distinct_values);
	};
	typedef std::pair<uint64_t, uint64_t> Pair;
	CHECK(update("INNER", "ALL", 100, 40) == Pair(40, 40));
	CHECK(update("LEFT", "ALL", 100, 40) == Pair(100, 40));
	CHECK(update("RIGHT", "ALL", 40, 100) == Pair(40, 100));
	CHECK(update("FULL", "ALL", 100, 40) == Pair(100, 40));
	CHECK(update("LEFT", "ANTI", 100, 40) == Pair(100, 40));
	CHECK(update("LEFT", "SEMI", 100, 40) == Pair(40, 40));
	CHECK(update("RIGHT", "SEMI", 40, 100) == Pair(40, 40));
}

void CascadesJoinStats_ClampByKindAndStrictness(Test &t) {
	const double left = 100;
	const double right = 10;
	// (the inner estimate, not clamped)
	const double base = 1000;

	// Inner and cross joins keep the product of the estimate; paste goes by position
	CHECK(ClampJoinRowCount("INNER", "ALL", base, left, right) == base);
	CHECK(ClampJoinRowCount("CROSS", "", base, left, right) == base);
	CHECK(ClampJoinRowCount("PASTE", "ALL", base, left, right) == std::min(left, right));

	// Outer joins keep every row of the side that they are named after
	CHECK(ClampJoinRowCount("LEFT", "ALL", 5.0, left, right) >= left);
	CHECK(ClampJoinRowCount("RIGHT", "ALL", 2.0, left, right) >= right);
	CHECK(ClampJoinRowCount("FULL", "ALL", 1.0, left, right) >= std::max(left, right));

	// A full join keeps the rows without a match of both sides whatever the strictness
	CHECK(ClampJoinRowCount("FULL", "RIGHT_ANY", 1000, 10, 100) >= 100.0);
	CHECK(ClampJoinRowCount("FULL", "ANY", 1000, 10, 100) >= 100.0);

	// Semi and anti joins filter the side that they keep
	CHECK(ClampJoinRowCount("LEFT", "SEMI", base, left, right) <= left);
	CHECK(ClampJoinRowCount("LEFT", "ANTI", base, left, right) <= left);
	CHECK(ClampJoinRowCount("RIGHT", "SEMI", base, left, right) <= right);

	// An inner ANY join leaves a row per key that matches
	CHECK(ClampJoinRowCount("INNER", "ANY", base, left, right) == std::min(left, right));
	CHECK(ClampJoinRowCount("INNER", "RIGHT_ANY", base, left, right) == std::min(left, right));
	// An inner ASOF join keeps the nearest match of a left row
	CHECK(ClampJoinRowCount("INNER", "ASOF", base, left, right) == left);
}

void CascadesJoinStats_MaxRowCountUpperBound(Test &t) {
	// A full join of two sides of one row that do not match emits both (the product says 1)
	CHECK(ClampJoinMaxRowCount("FULL", "ALL", 1, 1, 1) >= 2.0);
	// An anti join with an empty right side keeps all of the left one (the product is 0)
	CHECK(ClampJoinMaxRowCount("LEFT", "ANTI", 0, 100, 0) >= 100.0);
	CHECK(ClampJoinMaxRowCount("LEFT", "SEMI", 1000, 100, 10) <= 100.0);
	CHECK(ClampJoinMaxRowCount("INNER", "ALL", 1000, 100, 10) == 1000.0);
	CHECK(ClampJoinMaxRowCount("LEFT", "ALL", 0, 100, 0) >= 100.0);
}

void CascadesJoinStats_ToUInt64Saturating(Test &t) {
	const uint64_t max = std::numeric_limits<uint64_t>::max();
	const double two_to_64 = 18446744073709551616.0;

	CHECK(ToUInt64Saturating(0.0) == 0u);
	CHECK(ToUInt64Saturating(-5.0) == 0u);
	CHECK(ToUInt64Saturating(std::numeric_limits<double>::quiet_NaN()) == 0u);
	CHECK(ToUInt64Saturating(12345.9) == 12345u);
	CHECK(ToUInt64Saturating(std::nextafter(two_to_64, 0.0)) == max - 2047);
	CHECK(ToUInt64Saturating(two_to_64) == max);
	CHECK(ToUInt64Saturating(1e22) == max);
	CHECK(ToUInt64Saturating(std::numeric_limits<double>::infinity()) == max);
}

// ---- filter_selectivity

//! Actions over the inputs `k` (1000 distinct values), `v` (10), `u` and `w` (no statistics), `a` and `b` (equal
//! columns), and an alias `k_alias` of `k`
struct SelectivityFixture {
	ActionsDag dag;
	ExpressionStatistics stats;
	std::map<string, size_t> inputs;

	SelectivityFixture() {
		for (auto name : {"k", "v", "u", "w", "a", "b"}) {
			inputs[name] = AddNode(DagNodeType::INPUT, name, {});
			dag.inputs.push_back(inputs[name]);
		}
		inputs["k_alias"] = AddNode(DagNodeType::ALIAS, "k_alias", {inputs["k"]});

		stats.estimated_row_count = 1000000;
		stats.column_statistics["k"].num_distinct_values = 1000;
		stats.column_statistics["v"].num_distinct_values = 10;
		stats.equivalences.Add("a", "b");
	}

	size_t AddNode(DagNodeType type, const string &name, vector<size_t> children) {
		DagNode node;
		node.type = type;
		node.name = name;
		node.result_type = "UInt64";
		node.children = std::move(children);
		dag.nodes.push_back(std::move(node));
		return dag.nodes.size() - 1;
	}
	size_t Constant(uint64_t value) {
		size_t node = AddNode(DagNodeType::COLUMN, "const_" + std::to_string(value), {});
		dag.nodes[node].constant = true;
		return node;
	}
	size_t Function(const string &name, vector<size_t> children) {
		size_t node = AddNode(DagNodeType::FUNCTION, name + "()", std::move(children));
		dag.nodes[node].has_function = true;
		dag.nodes[node].function = name;
		return node;
	}
	double Estimate(size_t node) const {
		return EstimatePredicateSelectivity(dag, node, stats);
	}
};

void CascadesFilterSelectivity_ComparisonWithConstant(Test &t) {
	SelectivityFixture f;
	// An equality on a column with a distinct count is 1/NDV, `<>` what is left
	CHECK(f.Estimate(f.Function("equals", {f.inputs["k"], f.Constant(42)})) == 1.0 / 1000);
	CHECK(f.Estimate(f.Function("notEquals", {f.inputs["k"], f.Constant(42)})) == 1.0 - 1.0 / 1000);
	// An alias is its input column
	CHECK(f.Estimate(f.Function("equals", {f.inputs["k_alias"], f.Constant(42)})) == 1.0 / 1000);
	// Without a distinct count, the default of an equality
	CHECK(f.Estimate(f.Function("equals", {f.inputs["u"], f.Constant(42)})) == 0.01);
	// The statistics have no ranges of values, so a range has its default
	CHECK(f.Estimate(f.Function("greater", {f.inputs["k"], f.Constant(42)})) == 0.33);
}

void CascadesFilterSelectivity_TwoColumns(Test &t) {
	SelectivityFixture f;
	// Two columns with distinct counts: as for a join, 1 / max(NDV)
	CHECK(f.Estimate(f.Function("equals", {f.inputs["k"], f.inputs["v"]})) == 1.0 / 1000);
	// An equality that the plan below enforces removes nothing; its negation removes everything
	CHECK(f.Estimate(f.Function("equals", {f.inputs["a"], f.inputs["b"]})) == 1.0);
	CHECK(f.Estimate(f.Function("notEquals", {f.inputs["a"], f.inputs["b"]})) == 0.0);
	// Two columns without distinct counts: the default of an equality
	CHECK(f.Estimate(f.Function("equals", {f.inputs["u"], f.inputs["w"]})) == 0.01);
}

void CascadesFilterSelectivity_BooleanCombinations(Test &t) {
	SelectivityFixture f;
	size_t range = f.Function("greater", {f.inputs["k"], f.Constant(42)});
	size_t equality = f.Function("equals", {f.inputs["k"], f.Constant(42)});

	CHECK(f.Estimate(f.Function("and", {range, equality})) == 0.33 * (1.0 / 1000));
	CHECK(f.Estimate(f.Function("or", {range, equality})) == 1.0 - (1.0 - 0.33) * (1.0 - 1.0 / 1000));
	CHECK(f.Estimate(f.Function("not", {range})) == 1.0 - 0.33);
	// A predicate of no known kind has the default
	CHECK(f.Estimate(f.Function("modulo", {f.inputs["k"], f.Constant(7)})) == 0.33);
}

// The statistics

void Statistics_ProvenanceAndDump(Test &t) {
	for (auto text : {"unknown", "measured-statistics", "synthetic-fallback", "synthetic-override[row-subset]",
	                  "measured-statistics[row-subset,estimated-row-clamp]", "unknown[ndv-bound-expression]",
	                  "measured-statistics[row-subset,estimated-row-clamp,ndv-bound-expression,"
	                  "partial-statistics-coverage,unmodeled]"}) {
		CHECK_TEXT(StatsProvenance::Parse(text).ToString(), text);
	}
	CHECK_THROWS(StatsProvenance::Parse("measured"));
	CHECK_THROWS(StatsProvenance::Parse("unknown[row-subset"));
	CHECK_THROWS(StatsProvenance::Parse("unknown[no-such]"));

	// A value range stays only while it contains the values: measured, and nothing done but rows dropped
	ColumnStatistics column;
	column.has_min = column.has_max = true;
	column.min = "1";
	column.max = "9";
	column.range_provenance.origin = StatsOrigin::MEASURED_STATISTICS;
	column.AddTransformation(STATS_ROW_SUBSET);
	column.KeepOnlyEnclosingValueRange();
	CHECK(column.has_min && column.has_max);
	column.AddTransformation(STATS_NDV_BOUND_EXPRESSION);
	column.KeepOnlyEnclosingValueRange();
	CHECK(!column.has_min && !column.has_max);
	CHECK_TEXT(column.ndv_provenance.ToString(), "unknown[row-subset,ndv-bound-expression]");
	ColumnStatistics hinted;
	hinted.has_min = hinted.has_max = true;
	hinted.range_provenance.origin = StatsOrigin::SYNTHETIC_OVERRIDE;
	hinted.KeepOnlyEnclosingValueRange();
	CHECK(!hinted.has_min);

	ExpressionStatistics statistics;
	statistics.estimated_row_count = 1500000.5;
	statistics.max_row_count = 3000000;
	statistics.estimated_bytes_per_row = 12.25;
	statistics.column_statistics["k"].num_distinct_values = 1000;
	statistics.column_statistics["k"].avg_bytes = 8;
	statistics.column_statistics["a"].avg_bytes = 4.25;
	statistics.equivalences.Add("k", "a");
	CHECK_TEXT(statistics.Dump(),
	           "estimated_rows: 1500000.5 min_rows: 0 max_rows: 3000000 estimated_bytes_per_row: 12.25\n"
	           "`a` NDV : 0 avg_bytes: 4.25\n"
	           "`k` NDV : 1000 avg_bytes: 8\n"
	           "equal columns: `a` `k`\n");
	statistics.physical_read_bytes = 64;
	CHECK(statistics.Dump().find(" estimated_bytes_per_row: 12.25 physical_read_bytes: 64\n") != string::npos);
}

void Statistics_EquivalenceClasses(Test &t) {
	EquivalenceClasses classes;
	CHECK(classes.Empty() && !classes.GetClass("a"));
	classes.Add("a", "b");
	classes.Add("c", "d");
	CHECK(classes.GetClass("a") == classes.GetClass("b"));
	CHECK(classes.GetClass("a") != classes.GetClass("c"));
	// Transitive: joining a member of each joins the classes
	classes.Add("b", "c");
	CHECK(classes.GetClass("a") == classes.GetClass("d"));
	CHECK(classes.Classes().size() == 1 && classes.Classes()[0] == (NameSet {"a", "b", "c", "d"}));
	classes.Add("a", "d");
	CHECK(classes.Classes()[0].size() == 4);

	// A class of one member is there, but a copy does not have it
	classes.Add("x", "x");
	CHECK(classes.GetClass("x") != nullptr && classes.Classes().size() == 2);
	EquivalenceClasses copy(classes);
	CHECK(!copy.GetClass("x") && copy.Classes().size() == 1);
	CHECK(copy.GetClass("a") == copy.GetClass("d"));
	// (and the copy has its own classes)
	copy.Add("d", "e");
	CHECK(!classes.GetClass("e"));

	EquivalenceClasses other;
	other.Add("e", "f");
	other.Add("d", "g");
	classes.Merge(other);
	CHECK(classes.GetClass("e") == classes.GetClass("f") && classes.GetClass("e") != classes.GetClass("a"));
	CHECK(classes.GetClass("g") == classes.GetClass("a"));
	EquivalenceClasses assigned;
	assigned = classes;
	CHECK(assigned.Classes().size() == 2);
}

HeaderColumn MakeColumn(const string &name, const string &type, double default_width, bool width_known) {
	HeaderColumn column;
	column.name = name;
	column.type = type;
	column.default_width = default_width;
	column.width_known = width_known;
	return column;
}

void Statistics_HintsAndReads(Test &t) {
	auto hints = TableStatisticsHints::Parse(
	    R"({"fact": {"cardinality": 5000, "distinct_keys": {"k": 5000, "g": 7}, "avg_row_bytes": 144,
	                 "column_bytes": {"s": 10, "z": 0}},
	        "dim": {"distinct_keys": {"d": "many"}}, "bad": 1})");
	CHECK(*hints.GetCardinality("fact") == 5000);
	CHECK(!hints.GetCardinality("dim").HasValue() && !hints.GetCardinality("none").HasValue());
	CHECK(!hints.GetCardinality("bad").HasValue());
	CHECK(*hints.GetNumberOfDistinctValues("fact", "g") == 7);
	CHECK(!hints.GetNumberOfDistinctValues("fact", "s").HasValue());
	CHECK(!hints.GetNumberOfDistinctValues("dim", "d").HasValue());
	CHECK(*hints.GetAvgRowBytes("fact") == 144.0 && !hints.GetAvgRowBytes("dim").HasValue());
	CHECK(*hints.GetAvgColumnBytes("fact", "s") == 10.0);
	// (a width of 0 is no width)
	CHECK(!hints.GetAvgColumnBytes("fact", "z").HasValue() && !hints.GetAvgColumnBytes("fact", "k").HasValue());
	CHECK_THROWS(TableStatisticsHints::Parse("{"));
	CHECK(!TableStatisticsHints().GetCardinality("fact").HasValue());

	// A read that brings no statistics: the hints, and the widths of the types scaled to the hinted row
	auto read = MakeStep(StepKind::READ, "ReadFromMergeTree", false);
	read->read.table = "fact";
	read->read.all_columns = {"k", "g", "s"};
	read->output_header = {MakeColumn("k", "UInt64", 8, true), MakeColumn("g", "UInt32", 4, true),
	                       MakeColumn("s", "String", 64, false)};
	StatisticsDerivation derivation(hints);
	auto statistics = derivation.DeriveReadStatistics(*read);
	CHECK(statistics.estimated_row_count == 5000);
	CHECK(statistics.column_statistics.at("k").num_distinct_values == 5000);
	CHECK(statistics.column_statistics.at("s").num_distinct_values == 0);
	// (8 + 4 + 64 = 76 bytes of types for 144 hinted ones; `s` has a hint of its own)
	CHECK(statistics.column_statistics.at("k").avg_bytes == 8 * (144.0 / 76));
	CHECK(statistics.column_statistics.at("g").avg_bytes == 4 * (144.0 / 76));
	CHECK(statistics.column_statistics.at("s").avg_bytes == 10);
	CHECK(statistics.estimated_bytes_per_row == 8 * (144.0 / 76) + 4 * (144.0 / 76) + 10);
	CHECK(statistics.physical_read_bytes == 5000 * statistics.estimated_bytes_per_row);

	TableStatisticsHints no_hints;
	StatisticsDerivation without(no_hints);
	read->read.table = "other";
	auto unknown = without.DeriveReadStatistics(*read);
	CHECK(unknown.estimated_row_count == 1000000 && unknown.estimated_bytes_per_row == 76);
	CHECK(unknown.column_statistics.at("s").avg_bytes == 64);
}

void Statistics_ColumnsThroughExpressions(Test &t) {
	// a: Nullable(UInt64) with 100 values of 9 bytes and a measured range; b: UInt32; p is not named by the actions
	SelectivityFixture f;
	f.dag = ActionsDag();
	auto input = [&](const char *name, const char *type) {
		size_t node = f.AddNode(DagNodeType::INPUT, name, {});
		f.dag.nodes[node].result_type = type;
		f.dag.inputs.push_back(node);
		return node;
	};
	auto function = [&](const char *name, const char *result_name, const char *type, vector<size_t> children) {
		size_t node = f.Function(name, std::move(children));
		f.dag.nodes[node].name = result_name;
		f.dag.nodes[node].result_type = type;
		return node;
	};
	size_t a = input("a", "Nullable(UInt64)");
	size_t b = input("b", "UInt32");
	size_t renamed = f.AddNode(DagNodeType::ALIAS, "renamed", {a});
	f.dag.nodes[renamed].result_type = "Nullable(UInt64)";
	size_t materialized = function("materialize", "materialized", "Nullable(UInt64)", {renamed});
	size_t text = function("toString", "text", "Nullable(String)", {a});
	size_t not_null = function("assumeNotNull", "not_null", "UInt64", {a});
	size_t cast = function("_CAST", "cast", "UInt64", {b, f.Constant(1)});
	size_t sum = function("plus", "sum", "UInt64", {a, b});
	size_t random = function("rand", "random", "UInt32", {b});
	f.dag.nodes[random].deterministic_in_query = false;
	f.dag.outputs = {renamed, materialized, text, not_null, cast, sum, random};

	std::map<string, ColumnStatistics> columns;
	columns["a"].num_distinct_values = 100;
	columns["a"].avg_bytes = 9;
	columns["a"].has_min = columns["a"].has_max = true;
	columns["a"].min = "1";
	columns["a"].max = "100";
	columns["a"].ndv_provenance.origin = StatsOrigin::MEASURED_STATISTICS;
	columns["a"].range_provenance.origin = StatsOrigin::MEASURED_STATISTICS;
	columns["b"].num_distinct_values = 7;
	columns["b"].avg_bytes = 4;
	columns["p"].num_distinct_values = 3;
	columns["dropped"].num_distinct_values = 5;
	Header output_header = {MakeColumn("renamed", "", 8, true), MakeColumn("p", "", 8, true)};
	RemapColumnStatsOfStep(columns, f.dag, output_header);

	// An alias and `materialize` are the column itself
	CHECK(columns.at("renamed").num_distinct_values == 100 && columns.at("renamed").avg_bytes == 9);
	CHECK(columns.at("renamed").has_min);
	CHECK_TEXT(columns.at("materialized").ndv_provenance.ToString(), "measured-statistics");
	CHECK(columns.at("materialized").has_max && columns.at("materialized").avg_bytes == 9);
	// A function of the column has no more values, but other ones of another width
	CHECK(columns.at("text").num_distinct_values == 100 && columns.at("text").avg_bytes == 0);
	CHECK_TEXT(columns.at("text").ndv_provenance.ToString(), "measured-statistics[ndv-bound-expression]");
	CHECK(!columns.at("text").has_min);
	// From Nullable to not: NULL can become one more value; the width of the values is the same
	CHECK(columns.at("not_null").num_distinct_values == 101 && columns.at("not_null").avg_bytes == 9);
	// A cast, whatever its other arguments
	CHECK(columns.at("cast").num_distinct_values == 7 && columns.at("cast").avg_bytes == 0);
	// A function of two columns, and one that is not deterministic, have no statistics
	CHECK(!columns.count("sum") && !columns.count("random"));
	// The inputs are no outputs here; a column that the actions do not name passes if the output has it
	CHECK(!columns.count("a") && !columns.count("b") && !columns.count("dropped"));
	CHECK(columns.at("p").num_distinct_values == 3);

	// The widths: a column without one in the statistics has that of its type; a row with a column of unknown
	// width is at least as wide as the input row
	Header header = {MakeColumn("renamed", "", 8, true), MakeColumn("text", "", 64, false)};
	CHECK(EstimateRowWidth(header, columns) == 9 + 64);
	CHECK(EstimateOutputRowWidth(header, columns, 500) == 500);
	CHECK(EstimateOutputRowWidth({header[0]}, columns, 500) == 9);
	CHECK(EstimateRowWidth(Header(), columns) == 1);
}

struct TestCase {
	const char *name;
	void (*run)(Test &);
};

#define CH_CASE(suite, name) {#suite "." #name, suite##_##name}

const TestCase TEST_CASES[] = {
    CH_CASE(CascadesProperties, SortingHashMatchesEquality),
    CH_CASE(CascadesProperties, SortingIgnoresNonComparedFields),
    CH_CASE(CascadesProperties, DistributionShapeHash),
    CH_CASE(CascadesProperties, SortingSatisfaction),
    CH_CASE(CascadesProperties, DistributionSatisfaction),
    CH_CASE(CascadesProperties, DistributionWithoutEnforcer),
    CH_CASE(CascadesProperties, StreamLayoutSatisfaction),
    CH_CASE(CascadesProperties, StreamLayoutHashAndEquality),
    CH_CASE(CascadesProperties, StreamLayoutInIsSatisfiedBy),
    CH_CASE(CascadesEnforcerSelection, StrategyBComposesOverKeyedData),
    CH_CASE(CascadesEnforcerSelection, StrategyAComposes),
    CH_CASE(CascadesEnforcerSelection, SortDoesNotAnswerItsInput),
    CH_CASE(CascadesEnforcerSelection, ShuffleDoesNotAnswerItsInput),
    CH_CASE(CascadesEnforcerSelection, EnforcerMadeForSeveralRequiredProperties),
    CH_CASE(CascadesEnforcerSelection, StrongerPropertiesNeedTheRequiredProperties),
    CH_CASE(CascadesEnforcerSelection, RuleAddsRequiredPropertiesToEqualEnforcer),
    CH_CASE(CascadesEnforcerSelection, FreeExchangesKeepThePlanBelowThem),
    CH_CASE(CascadesEnforcerSelection, EnforcerKeepsOtherImplementations),
    CH_CASE(CascadesEnforcerSelection, CheaperImplementationReplacesEnforcer),
    CH_CASE(CascadesBestImplementation, ExpressionWithNewCostStaysOnce),
    CH_CASE(CascadesBestImplementation, CheapestWins),
    CH_CASE(CascadesBestImplementation, SortingSatisfactionSelectsImplementation),
    CH_CASE(CascadesBestImplementation, CheaperDisjointWinsDisjointRequirement),
    CH_CASE(CascadesBestImplementation, MarkWithoutEnforcerOnlyOnTheRequiredDistribution),
    CH_CASE(CascadesBestImplementation, RequirementWithoutEnforcer),
    CH_CASE(CascadesBestImplementation, DistributionShapeIsolation),
    CH_CASE(CascadesGroupDedup, StructuralEqualityDistinguishesProperties),
    CH_CASE(CascadesGroupDedup, StructuralEqualityDistinguishesInputs),
    CH_CASE(CascadesGroupDedup, AddPhysicalExpressionKeepsDistinctAlternatives),
    CH_CASE(CascadesGroupDedup, AddLogicalExpressionDropsDuplicates),
    CH_CASE(CascadesCostConfig, ValidConfigApplies),
    CH_CASE(CascadesCostConfig, ZeroWeightAllowed),
    CH_CASE(CascadesCostConfig, NegativeAndNonFiniteWeightsRejected),
    CH_CASE(CascadesCostConfig, InfinityAbsorbedByTotal),
    CH_CASE(CascadesOperatorCost, BroadcastJoinBuildsFullTablePerNode),
    CH_CASE(CascadesPartialTopNCost, GatherPricedOnPhysicalRowsOfSelectedChild),
    CH_CASE(CascadesPartialTopNCost, PhysicalRowsClampedByInput),
    CH_CASE(CascadesSortedGatherCost, SendAndReceiveMergesPriced),
    CH_CASE(CascadesReplicatedSubplan, NonWhitelistedStepRefused),
    CH_CASE(CascadesReplicatedSubplan, NonReplicatedRequirementRefused),
    CH_CASE(CascadesUnbuildableExpression, UnsatisfiableInputMarksCostUnbuildable),
    CH_CASE(CascadesTopNSort, PartitionedBoundedSortIsNotTopN),
    CH_CASE(CascadesDagNameTranslation, ClassifyOutputNameTracesAliasesAndDetectsComputed),
    CH_CASE(CascadesDagNameTranslation, ComputedOnlyDistributionColumnsAreUnderivable),
    CH_CASE(CascadesDagNameTranslation, ComputedSortKeyOrderIsUnderivable),
    CH_CASE(CascadesTaskLimit, OverrideOnlyLowersTheBudget),
    CH_CASE(CascadesJoinStats, JoinKeyNdvMinRespectsPreservedSide),
    CH_CASE(CascadesJoinStats, ClampByKindAndStrictness),
    CH_CASE(CascadesJoinStats, MaxRowCountUpperBound),
    CH_CASE(CascadesJoinStats, ToUInt64Saturating),
    CH_CASE(CascadesFilterSelectivity, ComparisonWithConstant),
    CH_CASE(CascadesFilterSelectivity, TwoColumns),
    CH_CASE(CascadesFilterSelectivity, BooleanCombinations),
    {"Properties.Dump", Properties_Dump},
    {"BestImplementation.Branches", BestImplementation_Branches},
    {"Cost.TotalWithInfinityAndZeroWeights", Cost_TotalWithInfinityAndZeroWeights},
    {"CostConfig.AliasAndDump", CostConfig_AliasAndDump},
    {"Step.OriginIsNotIdentity", Step_OriginIsNotIdentity},
    {"Strategy.Names", Strategy_Names},
    {"Format.Floats", Format_Floats},
    {"Json.Parse", Json_Parse},
    {"Search.RulesInOrder", Search_RulesInOrder},
    {"Statistics.ProvenanceAndDump", Statistics_ProvenanceAndDump},
    {"Statistics.EquivalenceClasses", Statistics_EquivalenceClasses},
    {"Statistics.HintsAndReads", Statistics_HintsAndReads},
    {"Statistics.ColumnsThroughExpressions", Statistics_ColumnsThroughExpressions},
};

} // namespace

string RunCascadesSelftest() {
	size_t cases = 0;
	size_t checks = 0;
	for (auto &test_case : TEST_CASES) {
		Test t;
		t.name = test_case.name;
		try {
			test_case.run(t);
		} catch (const Error &error) {
			string message = error.what();
			if (message.find("cascades selftest: ") == 0) {
				throw;
			}
			throw Error(ErrorKind::LOGICAL, "cascades selftest: " + t.name + ": " + message);
		}
		cases++;
		checks += t.checks;
	}
	(void)checks;
	return "ok: " + std::to_string(cases) + " cases";
}

} // namespace cascades
} // namespace skein
