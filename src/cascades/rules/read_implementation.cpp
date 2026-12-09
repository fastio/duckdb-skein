// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/cascades/rule.hpp"

namespace skein {
namespace cascades {

namespace {

//! The read on one node
class LocalReadImplementation : public Rule {
public:
	string GetName() const override {
		return "LocalRead";
	}
	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &, const Memo &) const override {
		// (see ReadInfo::no_local_read)
		return expression->GetStep()->kind == StepKind::READ && !expression->GetStep()->read.no_local_read;
	}
	Promise GetPromise() const override {
		return 1;
	}
	bool IsTransformation() const override {
		return false;
	}

protected:
	GroupExpressions ApplyImpl(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                           Memo &memo) const override {
		return AddPhysicalToMemo(std::make_shared<GroupExpression>(*expression), required_properties, memo);
	}
};

//! The read split among N nodes: each reads one of N buckets of the data
class ParallelReadImplementation : public Rule {
public:
	string GetName() const override {
		return "ParallelRead";
	}
	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                  const Memo &memo) const override {
		if (expression->GetStep()->kind != StepKind::READ || required_properties.distribution.is_replicated) {
			return false;
		}
		// (see OptimizerContext::parallel_read_for_one_node, ReadInfo::parallel_for_one_node)
		const bool for_one_node =
		    memo.GetContext().parallel_read_for_one_node || expression->GetStep()->read.parallel_for_one_node;
		return required_properties.distribution.node_count > 1 ||
		       (for_one_node && memo.GetContext().cluster_node_count > 1);
	}
	Promise GetPromise() const override {
		return 5000;
	}
	bool IsTransformation() const override {
		return false;
	}

protected:
	GroupExpressions ApplyImpl(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                           Memo &memo) const override {
		const size_t node_count = required_properties.distribution.node_count;
		if (node_count == 1) {
			// On every candidate node count; the distribution enforcer gathers what such a read returns
			GroupExpressions result;
			for (size_t candidate : GetCandidateNodeCounts(memo.GetContext().cluster_node_count)) {
				if (candidate < 2) {
					continue;
				}
				auto variant =
				    TryMakeBucketedReadVariant(expression, candidate, candidate, GetStrategy(StrategyId::PARALLEL_READ),
				                               "ParallelRead", false, memo);
				if (variant) {
					AddPhysicalToMemo(variant, required_properties, memo, result);
				}
			}
			return result;
		}
		auto parallel_read_expression = TryMakeBucketedReadVariant(
		    expression, node_count, node_count, GetStrategy(StrategyId::PARALLEL_READ), "ParallelRead", false, memo);
		if (!parallel_read_expression) {
			// The read does not split into that many buckets
			return GroupExpressions();
		}
		return AddPhysicalToMemo(parallel_read_expression, required_properties, memo);
	}
};

//! Every node reads the whole table, pinned to one bucket, so that all read the same snapshot: a replicated result
//! without a broadcast
class ReplicatedReadImplementation : public Rule {
public:
	string GetName() const override {
		return "ReplicatedRead";
	}
	bool CheckPattern(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                  const Memo &memo) const override {
		auto &step = *expression->GetStep();
		if (step.kind != StepKind::READ || required_properties.distribution.node_count <= 1 ||
		    !required_properties.distribution.is_replicated) {
			return false;
		}
		// Right only where every node reads the same data: shared storage, or all in one process
		return step.read.shared_storage || memo.GetContext().distributed_plan_execute_locally;
	}
	Promise GetPromise() const override {
		return 5000;
	}
	bool IsTransformation() const override {
		return false;
	}

protected:
	GroupExpressions ApplyImpl(const GroupExpressionPtr &expression, const ExpressionProperties &required_properties,
	                           Memo &memo) const override {
		const size_t node_count = required_properties.distribution.node_count;
		auto replicated_read_expression = TryMakeBucketedReadVariant(
		    expression, node_count, 1, GetStrategy(StrategyId::REPLICATED_READ), "ReplicatedRead", true, memo);
		if (!replicated_read_expression) {
			// It cannot be pinned into one bucket: a broadcast serves the requirement
			return GroupExpressions();
		}
		return AddPhysicalToMemo(replicated_read_expression, required_properties, memo);
	}
};

} // namespace

RulePtr CreateLocalReadImplementation() {
	return std::make_shared<LocalReadImplementation>();
}

RulePtr CreateParallelReadImplementation() {
	return std::make_shared<ParallelReadImplementation>();
}

RulePtr CreateReplicatedReadImplementation() {
	return std::make_shared<ReplicatedReadImplementation>();
}

} // namespace cascades
} // namespace skein
