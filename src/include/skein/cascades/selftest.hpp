// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#pragma once

#include "skein/cascades/common.hpp"

namespace skein {
namespace cascades {

//! Runs the cases of the Cascades library: the unit tests of its properties, memo, cost, rules and statistics.
//! Returns `ok: N cases`, or throws an `Error` that names the case.
string RunCascadesSelftest();

} // namespace cascades
} // namespace skein
