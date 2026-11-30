#include "skein/split/split_scan.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

#include "skein/exec/exec_helpers.hpp"
#include "skein/exec/late_filter.hpp"
#include "skein/iceberg/backend.hpp"
#include "skein/iceberg/task_scan.hpp"
#include "skein/rpc/rpc_pool.hpp"
#include "skein/settings.hpp"
#include "skein/split/file_scan.hpp"

#include <chrono>
#include <cmath>
#include <deque>

namespace skein {

using namespace duckdb;

shared_ptr<WorkerSessionState> WorkerSessionState::Get(ClientContext &context) {
	return context.registered_state->Get<WorkerSessionState>(KEY);
}

namespace {

struct SplitScanBindData : public TableFunctionData {
	explicit SplitScanBindData(ScanBinding binding_p) : binding(std::move(binding_p)) {
		if (binding.format == ScanFormat::ICEBERG) {
			scan = IcebergBackend::Get().Bind(binding.iceberg);
		}
	}

	ScanBinding binding;
	//! Of a scan of an Iceberg table: the scan rebuilt from the binding, shared by every task of it
	unique_ptr<IcebergBoundScan> scan;
};

struct SplitScanGlobalState;

//! Where the answer to a split request finds its scan. The answer can arrive after the scan is gone (a LIMIT
//! that was satisfied, an error), so the source holds this and not the scan.
struct SplitMailbox {
	mutex lock;
	SplitScanGlobalState *scan = nullptr;
};

//! The splits of the scan are kept `readahead` ahead of the scan threads: when the buffer is down to half of that,
//! the next ones are requested, and the threads keep reading while the request is under way. A scan whose buffer
//! still ran dry doubles its read-ahead, up to what its threads consume in two round trips to the initiator; it
//! never holds more than that, so the rest stays available to the other nodes.
struct SplitScanGlobalState : public TaskScanGlobalState {
	//! Upper bound of the read-ahead, whatever the round trip takes
	static constexpr idx_t MAX_READAHEAD = 256;

	SplitScanGlobalState(const SplitScanBindData &bind_p, shared_ptr<WorkerSessionState> session_p, idx_t readahead_p,
	                     TableFunctionInitInput &input)
	    : TaskScanGlobalState(input.column_indexes, input.filters), bind(bind_p), session(std::move(session_p)),
	      source(session->source), readahead(readahead_p), projection_ids(input.projection_ids),
	      mailbox(make_shared_ptr<SplitMailbox>()) {
		mailbox->scan = this;
		if (bind.binding.format == ScanFormat::FILES) {
			files = MakeFileScanWorker(bind.binding.files);
		}
		if (session->late_filters && session->late_filter_scan == bind.binding.scan_id) {
			late = session->late_filters;
		}
	}

	~SplitScanGlobalState() override {
		lock_guard<mutex> guard(mailbox->lock);
		mailbox->scan = nullptr;
	}

	const SplitScanBindData &bind;
	const shared_ptr<WorkerSessionState> session;
	const shared_ptr<TaskSource> source;
	//! Splits to have buffered after a request
	idx_t readahead;
	//! Of a scan of files: the columns it returns, by position in its column indexes (the others are only filtered)
	const vector<idx_t> projection_ids;
	const shared_ptr<SplitMailbox> mailbox;
	//! Of a scan of files: what is kept between the files
	shared_ptr<FileScanWorker> files;
	//! Splits received and not yet started
	std::deque<SplitDesc> buffer;
	//! Answers whose splits no scan thread has read yet (TaskSourceResult::encoded_splits)
	vector<string> unread;
	bool exhausted = false;
	//! A request is under way
	bool requesting = false;
	//! A scan thread is reading the splits of an answer
	bool reading = false;
	int64_t request_sent = 0;
	//! A scan thread found the buffer empty while the current request was under way
	bool ran_dry = false;
	//! First answer and the splits started since then: the rate the scan consumes splits at
	int64_t first_answer = 0;
	idx_t started = 0;
	//! Where the filters come that reach the scan after it started; null when none can. What it took from there
	//! last: its version, the filters, and those together with the scan's own.
	shared_ptr<LateFilterSlot> late;
	idx_t late_seen = 0;
	//! Whether what it took holds runtime filters, and a bound of the stage's top-n
	bool late_merged = false;
	bool late_bounded = false;
	shared_ptr<const TableFilterSet> late_filters;
	shared_ptr<const TableFilterSet> with_late_filters;

	void OnStarved(int64_t micros) override {
		session->scan_idle_us += micros;
	}

	void OnTaskRead(idx_t rows, idx_t bytes, idx_t output_rows) override {
		source->SplitRead(bind.binding.scan_id, rows, bytes, output_rows);
	}

	//! The answer to a request. Takes the scan's lock. The caller may be a thread of the network's: splits that
	//! came encoded are kept as they are, for the next scan thread that asks for a task. Returns the scan threads
	//! to call back, which the caller does once it holds no lock of the scan's.
	vector<InterruptState> Deliver(TaskSourceResult result) {
		lock_guard<mutex> guard(lock);
		auto now = NowUs();
		if (first_answer == 0) {
			first_answer = now;
		} else if (ran_dry) {
			// what the threads start during two round trips
			auto round_trip = double(now - request_sent);
			auto per_micro = double(started) / double(MaxValue<int64_t>(now - first_answer, 1));
			auto needed = static_cast<idx_t>(std::ceil(per_micro * 2 * round_trip));
			auto limit = MinValue<idx_t>(needed, MAX_READAHEAD);
			if (limit > readahead) {
				readahead = MinValue<idx_t>(readahead * 2, limit);
			}
		}
		ran_dry = false;
		const bool nothing = result.splits.empty() && result.encoded_splits.empty();
		for (auto &split : result.splits) {
			buffer.push_back(std::move(split));
		}
		exhausted = exhausted || result.exhausted || nothing;
		if (result.encoded_splits.empty()) {
			requesting = false;
		} else {
			// (the request counts as under way until they are read: nothing more is asked for meanwhile)
			unread.push_back(std::move(result.encoded_splits));
		}
		return TakeBlocked();
	}

	//! Reads the splits that came encoded, on the scan thread that calls and without the scan's lock
	void ReadSplits(unique_lock<mutex> &guard) {
		auto encoded = std::move(unread);
		unread.clear();
		reading = true;
		guard.unlock();
		NoteOffRpcThread();
		vector<SplitDesc> splits;
		string error;
		try {
			for (auto &bytes : encoded) {
				for (auto &split : DecodeSplits(bytes)) {
					splits.push_back(std::move(split));
				}
			}
		} catch (std::exception &ex) {
			error = ErrorData(ex).RawMessage();
		}
		guard.lock();
		reading = false;
		requesting = false;
		exhausted = exhausted || !error.empty() || splits.empty();
		for (auto &split : splits) {
			buffer.push_back(std::move(split));
		}
		// (once the buffer is filled: a thread that is woken looks at it right away)
		WakeScanThreads(guard);
		if (!error.empty()) {
			throw IOException("skein: the splits from the initiator cannot be read: %s", error);
		}
	}

	//! Takes the filters that came late since it last looked; under the lock
	void TakeLateFilters() {
		idx_t version;
		shared_ptr<const TableFilterSet> added;
		bool merged = false;
		bool bounded = false;
		if (!late || !late->Newer(late_seen, version, added, merged, bounded)) {
			return;
		}
		late_seen = version;
		// A filter of a column the scan does not have is left out, the others still filter: every later version
		// holds that filter as well, and dropping the whole version would drop all that come after it too.
		bool all_usable = true;
		for (auto &entry : *added) {
			all_usable = all_usable && entry.GetIndex().GetIndex() < column_indexes.size();
		}
		if (!all_usable) {
			auto usable = make_uniq<TableFilterSet>();
			for (auto &entry : *added) {
				if (entry.GetIndex().GetIndex() < column_indexes.size()) {
					usable->PushFilter(entry.GetIndex(),
					                   ExpressionFilter::GetExpressionFilter(entry.Filter(), "skein").Copy());
				}
			}
			added = usable->HasFilters() ? shared_ptr<const TableFilterSet>(std::move(usable)) : nullptr;
		}
		if (!added) {
			late_filters.reset();
			with_late_filters.reset();
			late_merged = false;
			late_bounded = false;
			return;
		}
		auto combined = filters->Copy();
		for (auto &entry : *added) {
			combined->PushFilter(entry.GetIndex(),
			                     ExpressionFilter::GetExpressionFilter(entry.Filter(), "skein").Copy());
		}
		late_filters = std::move(added);
		with_late_filters = shared_ptr<const TableFilterSet>(std::move(combined));
		late_merged = merged;
		late_bounded = bounded;
	}

	//! The task of a split; under the lock
	TaskStart StartSplit(SplitDesc split) {
		const auto bytes = split.weight;
		TakeLateFilters();
		auto split_filters = with_late_filters;
		auto prune_filters = late_filters;
		if (split_filters && late_merged) {
			session->late_filter_splits++;
		}
		if (split_filters && late_bounded) {
			session->topn_filter_splits++;
		}
		if (bind.binding.format == ScanFormat::ICEBERG) {
			// (the pieces of a file share its rows as the manifest counts them, whichever piece a row group is in)
			const auto rows = split.record_count;
			const auto row_begin = split.row_begin;
			const auto row_end = split.row_end;
			auto payload = std::move(split.payload);
			// (decoded by the thread that opens it, without the lock of the scan, which every thread of the scan takes
			// to start a split)
			return [this, payload, row_begin, row_end, split_filters, rows, bytes](ClientContext &context,
			                                                                         TaskExecutor &executor) {
				executor.rows = rows;
				executor.bytes = bytes;
				auto task = IcebergTask(bind.scan->Decode(payload), row_begin, row_end, split_filters);
				return task(context, executor);
			};
		}
		return [this, split, bytes, split_filters, prune_filters](ClientContext &context, TaskExecutor &executor) {
			optional_idx rows;
			auto &scan_filters = split_filters ? *split_filters : *filters;
			executor.executor =
			    files->Open(context, split, column_indexes, projection_ids, scan_filters, rows, prune_filters.get());
			executor.rows = rows.IsValid() ? rows.GetIndex() : 0;
			executor.count_output = !rows.IsValid();
			executor.bytes = bytes;
			return executor.executor != nullptr;
		};
	}

	TaskPoll PollTask(ClientContext &, unique_lock<mutex> &guard, TaskStart &task) override {
		if (!exhausted && !requesting && buffer.size() <= readahead / 2) {
			requesting = true;
			request_sent = NowUs();
			auto count = readahead - buffer.size();
			auto box = mailbox;
			// Outside the lock: writing the request can wait for the connection, and a source that answers at once
			// delivers before it returns.
			guard.unlock();
			try {
				source->RequestAsync(bind.binding.scan_id, count, [box](TaskSourceResult result) {
					vector<InterruptState> wake;
					{
						lock_guard<mutex> alive(box->lock);
						if (box->scan) {
							wake = box->scan->Deliver(std::move(result));
						}
					}
					for (auto &waiter : wake) {
						waiter.Callback();
					}
				});
			} catch (...) {
				guard.lock();
				requesting = false;
				exhausted = true;
				WakeScanThreads(guard);
				throw;
			}
			guard.lock();
		}
		if (!unread.empty()) {
			ReadSplits(guard);
		}
		if (!buffer.empty()) {
			auto split = std::move(buffer.front());
			buffer.pop_front();
			started++;
			task = StartSplit(std::move(split));
			return TaskPoll::TASK;
		}
		// (the last answer may still be with the thread that reads it)
		if (exhausted && !reading) {
			return TaskPoll::DONE;
		}
		// (not while an answer is being read: the buffer is about to fill)
		ran_dry = ran_dry || !reading;
		return TaskPoll::PENDING;
	}
};

unique_ptr<FunctionData> SplitScanBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &,
                                       vector<Identifier> &) {
	throw BinderException("skein_split_scan and skein_file_scan are internal: they only run as part of a "
	                      "distributed sub-plan");
}

unique_ptr<GlobalTableFunctionState> SplitScanInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind = input.bind_data->Cast<SplitScanBindData>();
	auto session = WorkerSessionState::Get(context);
	if (!session || !session->source) {
		throw InvalidInputException("skein_split_scan can only run inside a worker session");
	}
	const auto request_size =
	    MaxValue<idx_t>(1, UBigIntSetting(context, "skein_split_readahead", DEFAULT_SPLIT_READAHEAD));
	// (the joins of the sub-plan have completed their build sides by now and left their filters in the scan's)
	if (input.op && input.op->type == PhysicalOperatorType::TABLE_SCAN) {
		auto &op = input.op->Cast<PhysicalTableScan>();
		if (op.dynamic_filters && op.dynamic_filters->HasFilters()) {
			auto filters = op.dynamic_filters->GetFinalTableFilters(op, nullptr);
			session->source->ScanFiltered(bind.binding.scan_id, filters->FilterCount());
		}
	}
	auto state = make_uniq<SplitScanGlobalState>(bind, session, request_size, input);
	state->max_threads = NumericCast<idx_t>(TaskScheduler::GetScheduler(context).NumberOfThreads());
	// skein_worker_threads of the initiator's session: what its sub-queries may use of this node
	auto threads = UBigIntSetting(context, "skein_worker_threads", DEFAULT_WORKER_THREADS);
	if (threads > 0) {
		state->max_threads = MinValue<idx_t>(state->max_threads, threads);
	}
	if (session->max_threads > 0) {
		state->max_threads = MinValue(state->max_threads, session->max_threads);
	}
	return std::move(state);
}

void SplitScanSerialize(Serializer &serializer, const optional_ptr<FunctionData> bind_data,
                        const BoundTableFunction &) {
	serializer.WriteProperty(100, "binding", bind_data->Cast<SplitScanBindData>().binding);
}

unique_ptr<FunctionData> SplitScanDeserialize(Deserializer &deserializer, BoundTableFunction &) {
	return make_uniq<SplitScanBindData>(deserializer.ReadProperty<ScanBinding>(100, "binding"));
}

//! A scan that returns no column reads the one that stands for "any", as the scan of files does.
virtual_column_map_t FileScanVirtualColumns(ClientContext &, optional_ptr<FunctionData>) {
	virtual_column_map_t result;
	result.insert(make_pair(COLUMN_IDENTIFIER_EMPTY, TableColumn("", LogicalType::BOOLEAN)));
	return result;
}

} // namespace

unique_ptr<FunctionData> MakeSplitScanBindData(ScanBinding binding) {
	return make_uniq<SplitScanBindData>(std::move(binding));
}

string SplitScanIdOf(LogicalOperator &plan, idx_t table_index) {
	if (plan.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = plan.Cast<LogicalGet>();
		auto name = get.function.GetName().GetIdentifierName();
		if (get.table_index.index == table_index && get.bind_data &&
		    (name == "skein_split_scan" || name == "skein_file_scan")) {
			return get.bind_data->Cast<SplitScanBindData>().binding.scan_id;
		}
	}
	for (auto &child : plan.children) {
		auto found = SplitScanIdOf(*child, table_index);
		if (!found.empty()) {
			return found;
		}
	}
	return string();
}

TableFunction GetFileScanFunction() {
	TableFunction function("skein_file_scan", {}, nullptr, SplitScanBind, SplitScanInitGlobal);
	SetTaskScanCallbacks(function);
	// as the scan of files it stands for: the columns that are only filtered are not returned
	function.filter_prune = true;
	function.get_virtual_columns = FileScanVirtualColumns;
	function.serialize = SplitScanSerialize;
	function.deserialize = SplitScanDeserialize;
	return function;
}

TableFunction GetSplitScanFunction() {
	TableFunction function("skein_split_scan", {}, nullptr, SplitScanBind, SplitScanInitGlobal);
	SetTaskScanCallbacks(function);
	function.serialize = SplitScanSerialize;
	function.deserialize = SplitScanDeserialize;
	return function;
}

} // namespace skein
