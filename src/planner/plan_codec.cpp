// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/planner/plan_codec.hpp"
#include "skein/contracts/binary_codec.hpp"
#include "skein/planner/session.hpp"

#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"

namespace skein {

using namespace duckdb;

namespace {

//! The aggregates of a plan that carry statistics of their groups.
void CollectGroupStatistics(const LogicalOperator &op, vector<reference<const LogicalAggregate>> &result) {
	if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		auto &aggr = op.Cast<LogicalAggregate>();
		for (auto &stats : aggr.group_stats) {
			if (stats) {
				result.push_back(aggr);
				break;
			}
		}
	}
	for (auto &child : op.children) {
		CollectGroupStatistics(*child, result);
	}
}

optional_ptr<LogicalAggregate> FindAggregate(LogicalOperator &op, TableIndex group_index) {
	if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		auto &aggr = op.Cast<LogicalAggregate>();
		if (aggr.group_index == group_index) {
			return aggr;
		}
	}
	for (auto &child : op.children) {
		auto found = FindAggregate(*child, group_index);
		if (found) {
			return found;
		}
	}
	return nullptr;
}

//! The operators of a plan in pre-order.
template <class OPERATOR>
void CollectOperators(OPERATOR &op, vector<reference<OPERATOR>> &result) {
	result.push_back(op);
	for (auto &child : op.children) {
		CollectOperators<OPERATOR>(*child, result);
	}
}

} // namespace

string SerializePlan(const LogicalOperator &plan) {
	SerializationOptions options;
	options.storage_compatibility = StorageCompatibility::Latest();

	// DuckDB does not serialize LogicalAggregate::group_stats. A worker runs the plan with the optimizer off and
	// cannot derive them again, so they travel next to the plan, keyed by the aggregate's group index.
	vector<reference<const LogicalAggregate>> aggregates;
	CollectGroupStatistics(plan, aggregates);

	MemoryStream stream;
	BinarySerializer serializer(stream, options);
	serializer.Begin();
	// (the plan as an object of its own, as BinarySerializer::Serialize writes it: not as a string, which the reader
	// would copy once more)
	serializer.WriteObject(100, "plan", [&](Serializer &object) { plan.Serialize(object); });
	serializer.WriteList(101, "group_statistics", aggregates.size(), [&](Serializer::List &list, idx_t i) {
		auto &aggr = aggregates[i].get();
		list.WriteObject([&](Serializer &entry) {
			entry.WriteProperty(100, "group_index", aggr.group_index);
			entry.WriteList(101, "groups", aggr.group_stats.size(), [&](Serializer::List &groups, idx_t g) {
				auto &stats = aggr.group_stats[g];
				groups.WriteObject([&](Serializer &group) {
					group.WriteProperty(100, "present", stats != nullptr);
					if (stats) {
						group.WriteProperty(101, "type", stats->GetType());
						group.WriteProperty(102, "statistics", *stats);
					}
				});
			});
		});
	});
	// Nor LogicalOperator::estimated_cardinality: without it a worker estimates its scans at one row, and its joins
	// then push no filter that drops rows.
	vector<reference<const LogicalOperator>> operators;
	CollectOperators(plan, operators);
	serializer.WriteList(102, "estimated_cardinalities", operators.size(), [&](Serializer::List &list, idx_t i) {
		auto &op = operators[i].get();
		list.WriteObject([&](Serializer &entry) {
			entry.WriteProperty(100, "present", op.has_estimated_cardinality);
			if (op.has_estimated_cardinality) {
				entry.WriteProperty<idx_t>(101, "cardinality", op.estimated_cardinality);
			}
		});
	});
	serializer.End();
	return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

unique_ptr<LogicalOperator> DeserializePlan(ClientContext &context, const string &bytes, bool estimates) {
	bound_parameter_map_t parameters;
	return DecodeBinary(bytes, [&](Deserializer &deserializer) {
		deserializer.Set<ClientContext &>(context);
		deserializer.Set<bound_parameter_map_t &>(parameters);
		unique_ptr<LogicalOperator> plan;
		deserializer.ReadObject(100, "plan",
		                        [&](Deserializer &object) { plan = LogicalOperator::Deserialize(object); });
		plan->ResolveOperatorTypes();

		deserializer.ReadList(101, "group_statistics", [&](Deserializer::List &list, idx_t) {
			list.ReadObject([&](Deserializer &entry) {
				auto group_index = entry.ReadProperty<TableIndex>(100, "group_index");
				vector<unique_ptr<BaseStatistics>> group_stats;
				entry.ReadList(101, "groups", [&](Deserializer::List &groups, idx_t) {
					groups.ReadObject([&](Deserializer &group) {
						unique_ptr<BaseStatistics> stats;
						if (group.ReadProperty<bool>(100, "present")) {
							auto type = group.ReadProperty<LogicalType>(101, "type");
							// BaseStatistics reads the type it describes from the deserializer.
							group.Set<const LogicalType &>(type);
							stats = group.ReadProperty<BaseStatistics>(102, "statistics").ToUnique();
							group.Unset<LogicalType>();
						}
						group_stats.push_back(std::move(stats));
					});
				});
				auto aggr = FindAggregate(*plan, group_index);
				if (!aggr || aggr->groups.size() != group_stats.size()) {
					throw InvalidInputException(
					    "skein: the sub-plan has group statistics of an aggregate it does not contain");
				}
				for (idx_t g = 0; g < group_stats.size(); g++) {
					if (group_stats[g] && group_stats[g]->GetType() != aggr->groups[g]->GetReturnType()) {
						throw InvalidInputException(
						    "skein: group statistics of the sub-plan do not match the type of the group");
					}
				}
				aggr->group_stats = std::move(group_stats);
			});
		});
		vector<std::pair<bool, idx_t>> cardinalities;
		deserializer.ReadList(102, "estimated_cardinalities", [&](Deserializer::List &list, idx_t) {
			list.ReadObject([&](Deserializer &entry) {
				std::pair<bool, idx_t> cardinality(entry.ReadProperty<bool>(100, "present"), 0);
				if (cardinality.first) {
					cardinality.second = entry.ReadProperty<idx_t>(101, "cardinality");
				}
				cardinalities.push_back(cardinality);
			});
		});
		if (estimates) {
			vector<reference<LogicalOperator>> operators;
			CollectOperators(*plan, operators);
			if (operators.size() != cardinalities.size()) {
				throw InvalidInputException(
				    "skein: the sub-plan has estimated cardinalities of %llu operators, not %llu", cardinalities.size(),
				    operators.size());
			}
			for (idx_t i = 0; i < operators.size(); i++) {
				if (cardinalities[i].first) {
					operators[i].get().SetEstimatedCardinality(cardinalities[i].second);
				}
			}
		}
		return plan;
	});
}

void CheckWorkerPlan(const LogicalOperator &plan, const string &node_id) {
	switch (plan.type) {
	case LogicalOperatorType::LOGICAL_GET: {
		// the scans of splits and files the planner puts in place of a table, and a consuming stage's input
		auto name = plan.Cast<LogicalGet>().function.GetName().GetIdentifierName();
		if (name != "skein_split_scan" && name != "skein_file_scan" && name != "skein_exchange_scan") {
			throw InvalidInputException("skein: node %s does not run a sub-plan with table function %s", node_id, name);
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
	case LogicalOperatorType::LOGICAL_DISTINCT:
	case LogicalOperatorType::LOGICAL_TOP_N:
	case LogicalOperatorType::LOGICAL_LIMIT:
	case LogicalOperatorType::LOGICAL_ORDER_BY:
	case LogicalOperatorType::LOGICAL_WINDOW:
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_INTERSECT:
	case LogicalOperatorType::LOGICAL_EXCEPT:
	case LogicalOperatorType::LOGICAL_COPY_TO_FILE:
	// (rows that are part of the plan: the values of an IN list, a scan of one row or of none)
	case LogicalOperatorType::LOGICAL_CHUNK_GET:
	case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
	case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
	case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
		break;
	default:
		throw InvalidInputException("skein: node %s does not run a sub-plan with %s", node_id,
		                            LogicalOperatorToString(plan.type));
	}
	for (auto &child : plan.children) {
		CheckWorkerPlan(*child, node_id);
	}
}

void ConfigureWorkerSession(Connection &connection) {
	// SESSION: enable_optimizer is GLOBAL by default and would switch it off for every connection.
	SetSessionValue(*connection.context, "enable_optimizer", Value::BOOLEAN(false));
}

} // namespace skein
