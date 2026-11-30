// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/iceberg/backend.hpp"

#include "duckdb/common/string_util.hpp"

#include <cstdlib>

namespace skein {

using namespace duckdb;

static IcebergBackend &SelectBackend() {
	auto name = std::getenv("SKEIN_ICEBERG_BACKEND");
#ifdef SKEIN_ICEBERG_INTERNAL
	if (!name || !*name || StringUtil::CIEquals(name, "internal")) {
		return InternalIcebergBackend();
	}
	if (StringUtil::CIEquals(name, "functions")) {
		return FunctionIcebergBackend();
	}
	throw InvalidInputException("SKEIN_ICEBERG_BACKEND is '%s': expected 'internal' or 'functions'", name);
#else
	if (!name || !*name || StringUtil::CIEquals(name, "functions")) {
		return FunctionIcebergBackend();
	}
	throw InvalidInputException("SKEIN_ICEBERG_BACKEND is '%s': this build of skein has the 'functions' backend only",
	                            name);
#endif
}

IcebergBackend &IcebergBackend::Get() {
	static IcebergBackend &backend = SelectBackend();
	return backend;
}

} // namespace skein
