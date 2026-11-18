#include "skein/iceberg/backend.hpp"

#include "duckdb/common/string_util.hpp"

#include <cstdlib>

namespace skein {

using namespace duckdb;

static IcebergBackend &SelectBackend() {
	auto name = std::getenv("SKEIN_ICEBERG_BACKEND");
	if (!name || !*name || StringUtil::CIEquals(name, "internal")) {
		return InternalIcebergBackend();
	}
	if (StringUtil::CIEquals(name, "functions")) {
		return FunctionIcebergBackend();
	}
	throw InvalidInputException("SKEIN_ICEBERG_BACKEND is '%s': expected 'internal' or 'functions'", name);
}

IcebergBackend &IcebergBackend::Get() {
	static IcebergBackend &backend = SelectBackend();
	return backend;
}

} // namespace skein
