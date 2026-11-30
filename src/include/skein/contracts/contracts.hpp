// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// skein shared contracts
//
// Types, interfaces and their serialization only; no business logic. Sub-modules interact exclusively through
// these. Changing a contract needs a review by the owners of every affected sub-module.
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/contracts/node.hpp"
#include "skein/contracts/plan.hpp"
#include "skein/contracts/scan_binding.hpp"
#include "skein/contracts/split.hpp"
#include "skein/contracts/subquery.hpp"
#include "skein/contracts/task.hpp"

namespace skein {

static constexpr const char *SKEIN_VERSION = "0.1.0-dev";

} // namespace skein
