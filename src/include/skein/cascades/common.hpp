// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#pragma once

// This directory uses the standard library only, so that a case file replays without a database.

#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace skein {
namespace cascades {

using std::string;
using std::vector;

typedef size_t GroupId;
static const GroupId INVALID_GROUP_ID = std::numeric_limits<GroupId>::max();

//! The names of columns that hold equal values. Ordered, so that what is printed from it does not depend on a hash.
typedef std::set<string> NameSet;
typedef vector<string> Names;

//! A bug in the optimizer, a bad argument, a wrong setting or a query that it does not plan
enum class ErrorKind : uint8_t { LOGICAL, BAD_ARGUMENTS, INVALID_SETTING, UNSUPPORTED };

class Error : public std::runtime_error {
public:
	Error(ErrorKind kind_p, const string &message) : std::runtime_error(message), kind(kind_p) {
	}

	ErrorKind kind;
};

//! A value that may be absent (std::optional is not there in the C++ that skein is built as)
template <class T>
class Optional {
public:
	Optional() : has(false), value() {
	}
	Optional(const T &value_p) : has(true), value(value_p) { // NOLINT: implicit, as std::optional
	}

	bool HasValue() const {
		return has;
	}
	explicit operator bool() const {
		return has;
	}
	const T &operator*() const {
		return value;
	}
	T &operator*() {
		return value;
	}
	const T *operator->() const {
		return &value;
	}
	T *operator->() {
		return &value;
	}
	T ValueOr(const T &other) const {
		return has ? value : other;
	}
	void Reset() {
		has = false;
		value = T();
	}
	bool operator==(const Optional &other) const {
		return has == other.has && (!has || value == other.value);
	}

private:
	bool has;
	T value;
};

//! A double as the memo dump writes one: the shortest digits that give the same double back, an integer without a
//! decimal point
string FormatFloat(double value);
//! A double as the fmt library formats one with "{}" (the costs of the memo dump): the same digits, with an exponent
//! from 1e+16 on
string FormatFloatFmt(double value);

} // namespace cascades
} // namespace skein
