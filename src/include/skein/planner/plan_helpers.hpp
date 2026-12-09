// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// What several planner files use alike
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/exception.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/unique_ptr.hpp"

namespace skein {

using duckdb::unique_ptr;

//! What putting a plan into stages throws when the workers cannot run a part of it as it is: whoever puts it
//! into stages catches it, puts the plan back and notes why (a no-cut). Neither an error of the
//! statement (InvalidInputException) nor a broken invariant (InternalException, which MustPropagate lets through).
class CutRefusedException : public duckdb::Exception {
public:
	explicit CutRefusedException(const duckdb::string &msg) : Exception(duckdb::ExceptionType::NOT_IMPLEMENTED, msg) {
	}
	template <typename... ARGS>
	explicit CutRefusedException(const duckdb::string &msg, ARGS &&...params)
	    : CutRefusedException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {
	}
};

//! Gives `target` `value` for as long as it lives, and puts back what it had, also when what runs meanwhile throws
template <class T>
class ScopedValue {
public:
	ScopedValue(T &target_p, T value) : target(target_p), previous(std::move(target_p)) {
		target = std::move(value);
	}
	~ScopedValue() {
		target = std::move(previous);
	}
	ScopedValue(const ScopedValue &) = delete;
	ScopedValue &operator=(const ScopedValue &) = delete;

private:
	T &target;
	T previous;
};

//! Where an estimate of rows or bytes stops growing: below the largest idx_t, which optional_idx takes for no value
inline constexpr duckdb::idx_t SATURATED_ESTIMATE = duckdb::NumericLimits<duckdb::idx_t>::Maximum() - 1;

//! a + b, or SATURATED_ESTIMATE when that is more
inline duckdb::idx_t SaturatingAdd(duckdb::idx_t a, duckdb::idx_t b) {
	return a > SATURATED_ESTIMATE - b ? SATURATED_ESTIMATE : a + b;
}

//! a * b, or SATURATED_ESTIMATE when that is more
inline duckdb::idx_t SaturatingMultiply(duckdb::idx_t a, duckdb::idx_t b) {
	return b != 0 && a > SATURATED_ESTIMATE / b ? SATURATED_ESTIMATE : a * b;
}

} // namespace skein
