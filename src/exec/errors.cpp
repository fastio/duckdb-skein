// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/errors.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"

#include <atomic>
#include <new>

namespace skein {

using namespace duckdb;

namespace {

std::atomic<int64_t> swallowed_errors {0};

bool MustPropagate(const ErrorData &error) {
	switch (error.Type()) {
	case ExceptionType::INTERRUPT:
	case ExceptionType::INTERNAL:
	case ExceptionType::FATAL:
	case ExceptionType::OUT_OF_MEMORY:
		return true;
	default:
		return false;
	}
}

template <class SOURCE>
void LogError(SOURCE &source, const string &what, const std::exception &ex) {
	swallowed_errors++;
	ErrorData error(ex);
	auto message = StringUtil::Format("skein: %s failed, going on without it: %s Error: %s", what,
	                                  EnumUtil::ToString(error.Type()), error.RawMessage());
	if (MustPropagate(error)) {
		DUCKDB_LOG_ERROR(source, message);
	} else {
		DUCKDB_LOG_WARNING(source, message);
	}
}

} // namespace

bool MustPropagate(const std::exception &ex) {
	// (ErrorData reads std::bad_alloc as OUT_OF_MEMORY by its message, which bad_array_new_length does not share)
	if (dynamic_cast<const std::bad_alloc *>(&ex)) {
		return true;
	}
	return MustPropagate(ErrorData(ex));
}

void ThrowRemoteError(const string &exception_type, const string &message) {
	auto type = EnumUtil::FromString<ExceptionType>(exception_type.c_str());
	if (Exception::InvalidatesDatabase(type)) {
		throw IOException("skein: a node failed with a fatal error and runs nothing more until it is restarted: %s",
		                  message);
	}
	throw Exception(type, message);
}

void LogSwallowed(optional_ptr<DatabaseInstance> db, const string &what, const std::exception &ex) {
	if (!db) {
		swallowed_errors++;
		return;
	}
	LogError(*db, what, ex);
}

void LogSwallowed(ClientContext &context, const string &what, const std::exception &ex) {
	LogError(context, what, ex);
}

void CountSwallowed() {
	swallowed_errors++;
}

int64_t SwallowedErrors() {
	return swallowed_errors;
}

} // namespace skein
