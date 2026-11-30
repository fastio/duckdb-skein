// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/bloom.hpp"

#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/expression_executor_state.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"

namespace skein {

using namespace duckdb;

namespace {

constexpr const char *BLOOM_PROBE_NAME = "skein_bloom_probe";

struct BloomProbeData : public FunctionData {
	explicit BloomProbeData(shared_ptr<const SkeinBloom> bloom_p) : bloom(std::move(bloom_p)) {
	}

	//! Shared by the copies of the expression; never changed once built
	shared_ptr<const SkeinBloom> bloom;

	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<BloomProbeData>(bloom);
	}
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<BloomProbeData>();
		return bloom == other.bloom || (bloom && other.bloom && *bloom == *other.bloom);
	}
};

//! What a thread that evaluates the probe keeps between its chunks: it runs on every row a filtered scan reads
struct BloomProbeState : public FunctionLocalState {
	BloomProbeState() : hashes(make_uniq<Vector>(LogicalType::HASH, STANDARD_VECTOR_SIZE)), sel(STANDARD_VECTOR_SIZE) {
	}

	//! Room for `count` rows
	void Reserve(idx_t count) {
		if (count > capacity) {
			hashes = make_uniq<Vector>(LogicalType::HASH, count);
			sel.Initialize(count);
			capacity = count;
		}
	}

	unique_ptr<Vector> hashes;
	SelectionVector sel;
	idx_t capacity = STANDARD_VECTOR_SIZE;
};

unique_ptr<FunctionData> BloomProbeBind(BindScalarFunctionInput &) {
	throw BinderException("skein_bloom_probe is for the runtime filters of skein only");
}

unique_ptr<FunctionLocalState> BloomProbeInitState(ExpressionState &, const BoundFunctionExpression &, FunctionData *) {
	return make_uniq<BloomProbeState>();
}

void BloomProbeFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &data = state.expr.Cast<BoundFunctionExpression>().BindInfo()->Cast<BloomProbeData>();
	// (an executor sets the state up; a caller that evaluates the expression without one gets its own)
	unique_ptr<BloomProbeState> own;
	auto local_state = ExecuteFunctionState::GetFunctionState(state);
	if (!local_state) {
		own = make_uniq<BloomProbeState>();
	}
	auto &local = local_state ? local_state->Cast<BloomProbeState>() : *own;
	const auto count = args.size();
	auto &input = args.data[0];
	local.Reserve(count);
	auto &hashes = *local.hashes;
	auto &sel = local.sel;
	VectorOperations::Hash(input, hashes, count);
	idx_t found = 0;
	data.bloom->Probe(hashes, count, sel, found);
	auto validity = input.Validity();
	auto writer = FlatVector::Writer<bool>(result, count);
	idx_t next = 0;
	for (idx_t i = 0; i < count; i++) {
		const bool hit = next < found && sel.get_index(next) == i;
		next += hit ? 1 : 0;
		writer.WriteValue(hit && validity.IsValid(i));
	}
}

void BloomProbeSerialize(Serializer &serializer, const optional_ptr<FunctionData> bind_data,
                         const BoundScalarFunction &) {
	if (!bind_data) {
		throw SerializationException("skein_bloom_probe has no bloom filter to serialize");
	}
	auto &data = bind_data->Cast<BloomProbeData>();
	serializer.WriteObject(100, "bloom", [&](Serializer &object) { data.bloom->Serialize(object); });
}

unique_ptr<FunctionData> BloomProbeDeserialize(Deserializer &deserializer, BoundScalarFunction &) {
	shared_ptr<const SkeinBloom> bloom;
	deserializer.ReadObject(100, "bloom", [&](Deserializer &object) {
		bloom = make_shared_ptr<const SkeinBloom>(SkeinBloom::Deserialize(object));
	});
	return make_uniq<BloomProbeData>(std::move(bloom));
}

ScalarFunction BloomProbeFunctionOf(const LogicalType &type) {
	ScalarFunction function(BLOOM_PROBE_NAME, vector<LogicalType> {type}, LogicalType::BOOLEAN, BloomProbeFunction,
	                        BloomProbeBind);
	function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	function.SetInitStateCallback(BloomProbeInitState);
	function.SetSerializeCallback(BloomProbeSerialize);
	function.SetDeserializeCallback(BloomProbeDeserialize);
	return function;
}

} // namespace

ScalarFunction GetBloomProbeFunction() {
	return BloomProbeFunctionOf(LogicalType::ANY);
}

unique_ptr<Expression> BloomProbe(shared_ptr<const SkeinBloom> bloom, const LogicalType &type,
                                  unique_ptr<Expression> input) {
	D_ASSERT(bloom && input->GetReturnType() == type);
	vector<unique_ptr<Expression>> arguments;
	arguments.push_back(std::move(input));
	return make_uniq<BoundFunctionExpression>(BoundScalarFunction(BloomProbeFunctionOf(type)), std::move(arguments),
	                                          make_uniq<BloomProbeData>(std::move(bloom)));
}

} // namespace skein
