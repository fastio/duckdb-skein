// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#pragma once

#include "duckdb.hpp"

namespace duckdb {

class SkeinExtension : public Extension {
public:
	void Load(ExtensionLoader &loader) override;
	std::string Name() override;
	std::string Version() const override;
};

} // namespace duckdb
