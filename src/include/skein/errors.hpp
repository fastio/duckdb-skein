// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// What a catch that only falls back may swallow, and how what it swallowed is seen
//
// Many failures in skein only cost an optimization: a cut that is not made, a runtime filter that is left out, a
// bound that is not passed on. Such a catch swallows what failed, but not everything that can fail there:
// MustPropagate names what still reaches the caller. What is swallowed is counted (SwallowedErrors, the
// swallowed_errors of skein_cluster_status()) and, where a database is at hand, written to its log.
//===----------------------------------------------------------------------===//
#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_ptr.hpp"

#include <exception>

namespace duckdb {
class ClientContext;
class DatabaseInstance;
} // namespace duckdb

namespace skein {

using duckdb::string;

//! Whether `ex`, caught where failing only means falling back, must reach the caller all the same: the statement
//! was cancelled (INTERRUPT), an invariant broke (INTERNAL: a bug the fallback would hide), the database cannot go
//! on (FATAL), or memory ran out (OUT_OF_MEMORY, std::bad_alloc: what comes next would fail as well). DuckDB's own
//! probes catch only the one exception they expect (LogicalOperator::Copy catches NotImplementedException); these
//! catches meet errors of many kinds, from serialization, binding and storage, and keep only those apart.
bool MustPropagate(const std::exception &ex);

//! Called in the handler of a fallback: rethrows the exception being handled, as it is, when MustPropagate(`ex`)
inline void RethrowIfFatal(const std::exception &ex) {
	if (MustPropagate(ex)) {
		throw; // NOLINT: the exception being handled, not a copy of `ex`
	}
}

//! Throws the error another node reported, of type `exception_type` (the name of an ExceptionType) with `message`. A
//! FATAL one is thrown as an IOException: the database of that node cannot go on, the one of this node can, and a
//! FATAL exception thrown here would invalidate it too.
[[noreturn]] void ThrowRemoteError(const string &exception_type, const string &message);

//! Counts an error a fallback swallowed, and logs it to `db` (or the database of `context`): `what` is what
//! failed, as in "adding the late runtime filters to a stage". A warning, or an error when the exception is of a
//! kind MustPropagate names (where it cannot be rethrown: a destructor, a callback of the RPC threads).
//! Without `db` (the database is closing, or the caller has none at hand) it is counted only.
void LogSwallowed(duckdb::optional_ptr<duckdb::DatabaseInstance> db, const string &what, const std::exception &ex);
void LogSwallowed(duckdb::ClientContext &context, const string &what, const std::exception &ex);
//! Counts it only: where no database is at hand (a thread that must not hold one, see ReleaseDatabase), or in a
//! catch (...), which has no exception to log
void CountSwallowed();

//! Errors swallowed in this process since it started
int64_t SwallowedErrors();

} // namespace skein
