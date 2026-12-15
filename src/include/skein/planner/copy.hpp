// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

//===----------------------------------------------------------------------===//
// COPY ... TO a directory, written by the workers
//===----------------------------------------------------------------------===//
#pragma once

#include "skein/planner/planning.hpp"

namespace skein {

//! `op`, in `plan`: a COPY ... TO a directory that reads the gather of a distributed scan: it becomes the top of the
//! last stage of that scan, whose tasks write files of their own instead of returning their rows; a gather and what
//! adds up their results take its place. Notes `copy`, or `no-copy` with the reason. False: nothing was changed.
bool TryCutCopy(Planning &planning, unique_ptr<duckdb::LogicalOperator> &plan, unique_ptr<duckdb::LogicalOperator> &op);

//! Whether `op` is a COPY ... TO a directory, the files of which several tasks can write at once
bool WritesFilesOfTasks(const duckdb::LogicalOperator &op);

//! The file a statement that succeeded leaves in its target when skein_copy_success_file is set
inline constexpr const char *COPY_SUCCESS_FILE = "_SUCCESS";

//! What the names of the files a statement writes carry: the first 16 letters and digits of its id
string CopyFileTag(const string &statement_id);
//! Whether the name of `file` (a path) carries `tag`
bool IsCopyFileOf(const string &file, const string &tag);

//! planner-copy, on a worker: gives the files the COPY of `plan` writes names no other worker gives, with the name
//! of the node (unless the name has a UUID) and the tag of the statement in front of the counter or UUID
void NameWorkerFiles(duckdb::LogicalOperator &plan, const string &node_id, const string &statement_id);

} // namespace skein
