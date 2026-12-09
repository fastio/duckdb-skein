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

//! planner-copy, on a worker: gives the files the COPY of `plan` writes names no other worker gives, with the name
//! of the node in them
void NameWorkerFiles(duckdb::LogicalOperator &plan, const string &node_id);

} // namespace skein
