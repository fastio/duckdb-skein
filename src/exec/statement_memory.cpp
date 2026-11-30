// Copyright 2026 fastio
// SPDX-License-Identifier: MIT

#include "skein/exec/statement_memory.hpp"

#include "skein/exec/exec_helpers.hpp"
#include "skein/settings.hpp"

#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parallel/async_result.hpp"
#include "duckdb/storage/buffer/block_handle.hpp"

#include <algorithm>

namespace skein {

using namespace duckdb;

namespace {

//! Statements no connection counts toward that are kept, for their peak to be read
constexpr idx_t KEEP_IDLE = 256;
//! Blocks a statement records before it drops those that are gone, at the least
constexpr idx_t COMPACT_BLOCKS = 1024;

void DropGone(vector<weak_ptr<BlockHandle>> &blocks) {
	blocks.erase(std::remove_if(blocks.begin(), blocks.end(),
	                            [](const weak_ptr<BlockHandle> &block) { return block.expired(); }),
	             blocks.end());
}

} // namespace

//! Of an allocator StatementMemory lends: where it allocates, what it holds of that now, and the usage it counts
//! toward. An allocation only adds to `allocated`; a usage reads it when it is sampled, as the difference to the
//! count when the allocator started to count toward it (StatementUsage::allocators). No lock is taken and no usage is
//! touched on the threads that allocate, and the allocator outlives every usage that refers to it (StatementMemory
//! keeps what it lent).
struct CountingAllocatorData : public PrivateAllocatorData {
	explicit CountingAllocatorData(Allocator &inner_p) : inner(inner_p) {
	}

	Allocator &inner;
	atomic<int64_t> allocated {0};
	//! One CountTo at a time
	mutex lock;
	shared_ptr<StatementUsage> usage;

	void Count(int64_t bytes) {
		// (relaxed: a sample is a snapshot, which counts an allocation that races it now or the next time)
		allocated.fetch_add(bytes, std::memory_order_relaxed);
	}
};

namespace {

data_ptr_t CountingAllocate(PrivateAllocatorData *private_data, idx_t size) {
	auto &data = private_data->Cast<CountingAllocatorData>();
	auto result = data.inner.AllocateData(size);
	data.Count(NumericCast<int64_t>(size));
	return result;
}

void CountingFree(PrivateAllocatorData *private_data, data_ptr_t pointer, idx_t size) {
	auto &data = private_data->Cast<CountingAllocatorData>();
	data.inner.FreeData(pointer, size);
	data.Count(-NumericCast<int64_t>(size));
}

data_ptr_t CountingReallocate(PrivateAllocatorData *private_data, data_ptr_t pointer, idx_t old_size, idx_t size) {
	auto &data = private_data->Cast<CountingAllocatorData>();
	auto result = data.inner.ReallocateData(pointer, old_size, size);
	data.Count(NumericCast<int64_t>(size) - NumericCast<int64_t>(old_size));
	return result;
}

//! Whether a value of skein_statement_memory_limit is a percentage like '80%', which goes to `percent`
bool ParsePercent(const string &value, double &percent) {
	auto text = value;
	StringUtil::Trim(text);
	if (text.empty() || text.back() != '%') {
		return false;
	}
	auto number = text.substr(0, text.size() - 1);
	StringUtil::Trim(number);
	if (!TryCast::Operation<string_t, double>(string_t(number), percent) || !(percent > 0) || percent > 100) {
		throw InvalidInputException("skein_statement_memory_limit: \"%s\" is not a size, nor a percentage of "
		                            "memory_limit above 0%% and up to 100%%",
		                            value);
	}
	return true;
}

} // namespace

string StatementMemoryKey(const string &statement_id, const string &node_id) {
	if (statement_id.empty()) {
		return string();
	}
	auto replaced = node_id.find('~');
	return statement_id + "@" + (replaced == string::npos ? node_id : node_id.substr(0, replaced));
}

void CheckStatementMemoryLimit(const string &value) {
	double percent;
	if (ParsePercent(value, percent)) {
		return;
	}
	auto text = value;
	StringUtil::Trim(text);
	if (!text.empty()) {
		DBConfig::ParseMemoryLimit(text);
	}
}

idx_t StatementMemoryLimit(DatabaseInstance &db) {
	const auto none = NumericLimits<idx_t>::Maximum();
	// (NULL, like empty, is no limit)
	string value = DEFAULT_STATEMENT_MEMORY_LIMIT;
	Value setting;
	if (db.TryGetCurrentSetting(Identifier("skein_statement_memory_limit"), setting)) {
		value = setting.IsNull() ? string() : setting.ToString();
	}
	double percent;
	if (ParsePercent(value, percent)) {
		auto memory_limit = BufferManager::GetBufferManager(db).GetMaxMemory();
		if (memory_limit == none) {
			return none;
		}
		return LossyNumericCast<idx_t>(static_cast<double>(memory_limit) * percent / 100.0);
	}
	StringUtil::Trim(value);
	if (value.empty()) {
		return none;
	}
	auto limit = DBConfig::ParseMemoryLimit(value);
	return limit.IsValid() ? limit.GetIndex() : none;
}

//===--------------------------------------------------------------------===//
// StatementUsage
//===--------------------------------------------------------------------===//
void StatementUsage::Add(const shared_ptr<BlockHandle> &block) {
	lock_guard<mutex> guard(lock);
	if (blocks.size() >= MaxValue<idx_t>(COMPACT_BLOCKS, blocks.capacity())) {
		DropGone(blocks);
	}
	blocks.push_back(block);
}

idx_t StatementUsage::Sum(idx_t &held) {
	idx_t total = 0;
	held = 0;
	int64_t allocated = 0;
	vector<shared_ptr<BlockHandle>> released;
	{
		lock_guard<mutex> guard(lock);
		for (idx_t i = 0; i < blocks.size();) {
			auto block = blocks[i].lock();
			if (!block) {
				blocks[i] = std::move(blocks.back());
				blocks.pop_back();
				continue;
			}
			auto &memory = block->GetMemory();
			if (memory.GetState() == BlockState::BLOCK_LOADED) {
				total += memory.GetMemoryUsage();
				if (memory.GetReaders() > 0) {
					held += memory.GetMemoryUsage();
				}
			}
			// (a block whose last owner let go meanwhile is freed outside the lock: only those are kept until then.
			// One whose other owner lets go after this looked is freed here, which is correct, only slower)
			if (block.use_count() == 1) {
				released.push_back(std::move(block));
			}
			i++;
		}
		allocated = allocated_before;
		for (auto &entry : allocators) {
			allocated += entry.first->allocated.load(std::memory_order_relaxed) - entry.second;
		}
	}
	released.clear();
	for (auto bytes : {extra.load(), allocated}) {
		if (bytes > 0) {
			total += NumericCast<idx_t>(bytes);
			held += NumericCast<idx_t>(bytes);
		}
	}
	return total;
}

void StatementUsage::StartCounting(CountingAllocatorData &allocator, int64_t count) {
	lock_guard<mutex> guard(lock);
	allocators[&allocator] = count;
}

void StatementUsage::StopCounting(CountingAllocatorData &allocator, int64_t count) {
	lock_guard<mutex> guard(lock);
	auto entry = allocators.find(&allocator);
	if (entry == allocators.end()) {
		return;
	}
	allocated_before += count - entry->second;
	allocators.erase(entry);
}

//===--------------------------------------------------------------------===//
// TrackingBufferManager
//===--------------------------------------------------------------------===//
TrackingBufferManager::TrackingBufferManager(unique_ptr<BufferManager> inner_p, shared_ptr<StatementMemory> memory_p)
    : inner(std::move(inner_p)), memory(std::move(memory_p)),
      allocator(memory->LendAllocator(inner->GetBufferAllocator())) {
	D_ASSERT(inner);
}

TrackingBufferManager::~TrackingBufferManager() {
	StatementMemory::CountTo(allocator, nullptr);
	memory->ReturnAllocator(allocator);
}

void TrackingBufferManager::Track(shared_ptr<StatementUsage> usage_p) {
	StatementMemory::CountTo(allocator, usage_p);
	lock_guard<mutex> guard(lock);
	usage = std::move(usage_p);
}

void TrackingBufferManager::Record(const shared_ptr<BlockHandle> &block) {
	if (!block) {
		return;
	}
	shared_ptr<StatementUsage> target;
	{
		lock_guard<mutex> guard(lock);
		target = usage;
	}
	if (target) {
		target->Add(block);
	}
}

shared_ptr<BlockHandle> TrackingBufferManager::AllocateTemporaryMemory(MemoryTag tag, idx_t block_size,
                                                                       bool can_destroy) {
	auto result = inner->AllocateTemporaryMemory(tag, block_size, can_destroy);
	Record(result);
	return result;
}

shared_ptr<BlockHandle> TrackingBufferManager::AllocateMemory(MemoryTag tag, BlockManager *block_manager,
                                                              bool can_destroy) {
	auto result = inner->AllocateMemory(tag, block_manager, can_destroy);
	Record(result);
	return result;
}

BufferHandle TrackingBufferManager::Allocate(MemoryTag tag, idx_t block_size, bool can_destroy) {
	auto result = inner->Allocate(tag, block_size, can_destroy);
	Record(result.GetBlockHandle());
	return result;
}

BufferHandle TrackingBufferManager::Allocate(MemoryTag tag, BlockManager *block_manager, bool can_destroy) {
	auto result = inner->Allocate(tag, block_manager, can_destroy);
	Record(result.GetBlockHandle());
	return result;
}

BufferHandle TrackingBufferManager::Allocate(QueryContext context, MemoryTag tag, idx_t block_size, bool can_destroy) {
	auto result = inner->Allocate(context, tag, block_size, can_destroy);
	Record(result.GetBlockHandle());
	return result;
}

BufferHandle TrackingBufferManager::Allocate(QueryContext context, MemoryTag tag, BlockManager *block_manager,
                                             bool can_destroy) {
	auto result = inner->Allocate(context, tag, block_manager, can_destroy);
	Record(result.GetBlockHandle());
	return result;
}

BufferHandle TrackingBufferManager::Pin(shared_ptr<BlockHandle> &handle) {
	return inner->Pin(handle);
}

BufferHandle TrackingBufferManager::Pin(const QueryContext &context, shared_ptr<BlockHandle> &handle) {
	return inner->Pin(context, handle);
}

void TrackingBufferManager::Prefetch(QueryContext context, vector<shared_ptr<BlockHandle>> &handles) {
	inner->Prefetch(context, handles);
}

vector<unique_ptr<AsyncTask>> TrackingBufferManager::CreatePrefetchTasks(QueryContext context,
                                                                         vector<shared_ptr<BlockHandle>> &handles) {
	return inner->CreatePrefetchTasks(context, handles);
}

void TrackingBufferManager::Unpin(shared_ptr<BlockHandle> &handle) {
	inner->Unpin(handle);
}

idx_t TrackingBufferManager::GetUsedMemory() const {
	return inner->GetUsedMemory();
}

idx_t TrackingBufferManager::GetMaxMemory() const {
	return inner->GetMaxMemory();
}

idx_t TrackingBufferManager::GetUsedSwap() const {
	return inner->GetUsedSwap();
}

optional_idx TrackingBufferManager::GetMaxSwap() const {
	return inner->GetMaxSwap();
}

idx_t TrackingBufferManager::GetBlockAllocSize() const {
	return inner->GetBlockAllocSize();
}

idx_t TrackingBufferManager::GetBlockSize() const {
	return inner->GetBlockSize();
}

idx_t TrackingBufferManager::GetOperatorMemoryLimit() const {
	return inner->GetOperatorMemoryLimit();
}

shared_ptr<BlockHandle> TrackingBufferManager::RegisterTransientMemory(const idx_t size, BlockManager &block_manager) {
	auto result = inner->RegisterTransientMemory(size, block_manager);
	Record(result);
	return result;
}

shared_ptr<BlockHandle> TrackingBufferManager::RegisterSmallMemory(const idx_t size) {
	auto result = inner->RegisterSmallMemory(size);
	Record(result);
	return result;
}

shared_ptr<BlockHandle> TrackingBufferManager::RegisterSmallMemory(MemoryTag tag, const idx_t size) {
	auto result = inner->RegisterSmallMemory(tag, size);
	Record(result);
	return result;
}

Allocator &TrackingBufferManager::GetBufferAllocator() {
	return allocator;
}

void TrackingBufferManager::ReserveMemory(idx_t size) {
	inner->ReserveMemory(size);
}

void TrackingBufferManager::FreeReservedMemory(idx_t size) {
	inner->FreeReservedMemory(size);
}

vector<MemoryInformation> TrackingBufferManager::GetMemoryUsageInfo() const {
	return inner->GetMemoryUsageInfo();
}

void TrackingBufferManager::SetMemoryLimit(idx_t limit) {
	inner->SetMemoryLimit(limit);
}

void TrackingBufferManager::SetSwapLimit(optional_idx limit) {
	inner->SetSwapLimit(limit);
}

BlockManager &TrackingBufferManager::GetTemporaryBlockManager() {
	return inner->GetTemporaryBlockManager();
}

vector<TemporaryFileInformation> TrackingBufferManager::GetTemporaryFiles() {
	return inner->GetTemporaryFiles();
}

const string &TrackingBufferManager::GetTemporaryDirectory() const {
	return inner->GetTemporaryDirectory();
}

void TrackingBufferManager::SetTemporaryDirectory(const string &new_dir) {
	inner->SetTemporaryDirectory(new_dir);
}

bool TrackingBufferManager::HasTemporaryDirectory() const {
	return inner->HasTemporaryDirectory();
}

bool TrackingBufferManager::HasFilesInTemporaryDirectory() const {
	return inner->HasFilesInTemporaryDirectory();
}

unique_ptr<FileBuffer> TrackingBufferManager::ConstructManagedBuffer(idx_t size, idx_t block_header_size,
                                                                     unique_ptr<FileBuffer> &&source,
                                                                     FileBufferType type) {
	return inner->ConstructManagedBuffer(size, block_header_size, std::move(source), type);
}

BufferPool &TrackingBufferManager::GetBufferPool() const {
	return inner->GetBufferPool();
}

const DatabaseInstance &TrackingBufferManager::GetDatabase() const {
	return static_cast<const BufferManager &>(*inner).GetDatabase();
}

DatabaseInstance &TrackingBufferManager::GetDatabase() {
	return inner->GetDatabase();
}

TemporaryMemoryManager &TrackingBufferManager::GetTemporaryMemoryManager() {
	return inner->GetTemporaryMemoryManager();
}

void TrackingBufferManager::PurgeQueue(const BlockHandle &handle) {
	inner->PurgeQueue(handle);
}

void TrackingBufferManager::AddToEvictionQueue(shared_ptr<BlockHandle> &handle) {
	inner->AddToEvictionQueue(handle);
}

void TrackingBufferManager::WriteTemporaryBuffer(QueryContext context, MemoryTag tag, block_id_t block_id,
                                                 FileBuffer &buffer) {
	inner->WriteTemporaryBuffer(context, tag, block_id, buffer);
}

unique_ptr<FileBuffer> TrackingBufferManager::ReadTemporaryBuffer(QueryContext context, MemoryTag tag,
                                                                  BlockHandle &block, unique_ptr<FileBuffer> buffer) {
	return inner->ReadTemporaryBuffer(context, tag, block, std::move(buffer));
}

void TrackingBufferManager::DeleteTemporaryFile(BlockMemory &memory) {
	inner->DeleteTemporaryFile(memory);
}

//===--------------------------------------------------------------------===//
// StatementMemory
//===--------------------------------------------------------------------===//
shared_ptr<StatementMemory> StatementMemory::Get(DatabaseInstance &db) {
	auto result = db.GetObjectCache().GetOrCreate<StatementMemory>(ObjectType());
	if (!result) {
		throw InternalException("skein: the object cache holds something else under \"%s\"", ObjectType());
	}
	return result;
}

shared_ptr<StatementUsage> StatementMemory::Attach(const string &statement_id, ClientContext &context) {
	if (statement_id.empty()) {
		return nullptr;
	}
	shared_ptr<StatementUsage> usage;
	{
		lock_guard<mutex> guard(lock);
		auto &entry = statements[statement_id];
		if (!entry) {
			entry = make_shared_ptr<StatementUsage>();
		}
		if (entry->attached++ == 0) {
			auto waiting = std::find(idle.begin(), idle.end(), statement_id);
			if (waiting != idle.end()) {
				idle.erase(waiting);
			}
		}
		usage = entry;
	}
	auto &data = ClientData::Get(context);
	auto tracking = dynamic_cast<TrackingBufferManager *>(data.client_buffer_manager.get());
	if (!tracking) {
		// (installed for the life of the connection: what its queries planned keeps referring to it)
		auto installed = make_uniq<TrackingBufferManager>(std::move(data.client_buffer_manager), Get(*context.db));
		tracking = installed.get();
		data.client_buffer_manager = std::move(installed);
	}
	tracking->Track(usage);
	return usage;
}

void StatementMemory::Detach(const string &statement_id, ClientContext &context) {
	if (statement_id.empty()) {
		return;
	}
	auto tracking = dynamic_cast<TrackingBufferManager *>(ClientData::Get(context).client_buffer_manager.get());
	if (tracking) {
		tracking->Track(nullptr);
	}
	lock_guard<mutex> guard(lock);
	auto entry = statements.find(statement_id);
	if (entry == statements.end() || entry->second->attached == 0) {
		return;
	}
	if (--entry->second->attached == 0) {
		idle.push_back(statement_id);
		Trim();
	}
}

idx_t StatementMemory::Attached(const StatementUsage &usage) {
	lock_guard<mutex> guard(lock);
	return usage.attached;
}

void StatementMemory::AddExtra(const string &statement_id, int64_t bytes) {
	if (statement_id.empty() || bytes == 0) {
		return;
	}
	lock_guard<mutex> guard(lock);
	auto &entry = statements[statement_id];
	if (!entry) {
		entry = make_shared_ptr<StatementUsage>();
		idle.push_back(statement_id);
		Trim();
	}
	entry->extra += bytes;
}

void StatementMemory::Sample(idx_t min_interval_ms) {
	const auto now = NowUs();
	const auto interval_us = NumericCast<int64_t>(MinValue<idx_t>(min_interval_ms, 1000000000ULL) * 1000);
	if (interval_us == 0 || now - sampled_us.load() >= interval_us) {
		lock_guard<mutex> sampling(sample_lock);
		if (interval_us == 0 || now - sampled_us.load() >= interval_us) {
			vector<shared_ptr<StatementUsage>> usages;
			{
				lock_guard<mutex> guard(lock);
				for (auto &entry : statements) {
					usages.push_back(entry.second);
				}
			}
			for (auto &usage : usages) {
				idx_t held = 0;
				auto bytes = usage->Sum(held);
				usage->current = bytes;
				usage->held = held;
				if (bytes > usage->peak) {
					usage->peak = bytes;
				}
			}
			sampled_us = NowUs();
		}
	}
}

Allocator &StatementMemory::LendAllocator(Allocator &inner) {
	lock_guard<mutex> guard(allocators_lock);
	for (idx_t i = 0; i < spare_allocators.size(); i++) {
		auto &spare = *spare_allocators[i];
		if (&spare.GetPrivateData()->Cast<CountingAllocatorData>().inner == &inner) {
			spare_allocators.erase(spare_allocators.begin() + NumericCast<int64_t>(i));
			return spare;
		}
	}
	allocators.push_back(make_uniq<Allocator>(CountingAllocate, CountingFree, CountingReallocate,
	                                          make_uniq<CountingAllocatorData>(inner)));
	return *allocators.back();
}

void StatementMemory::ReturnAllocator(Allocator &allocator) {
	lock_guard<mutex> guard(allocators_lock);
	spare_allocators.push_back(&allocator);
}

void StatementMemory::CountTo(Allocator &allocator, shared_ptr<StatementUsage> usage) {
	auto &data = allocator.GetPrivateData()->Cast<CountingAllocatorData>();
	lock_guard<mutex> guard(data.lock);
	// (what it allocated until now counts toward the usage it leaves, what it allocates from now on toward the next)
	const auto count = data.allocated.load();
	if (data.usage) {
		data.usage->StopCounting(data, count);
	}
	data.usage = std::move(usage);
	if (data.usage) {
		data.usage->StartCounting(data, count);
	}
}

void StatementMemory::Trim() {
	while (idle.size() > KEEP_IDLE) {
		auto entry = statements.find(idle.front());
		if (entry != statements.end() && entry->second->attached == 0) {
			statements.erase(entry);
		}
		idle.pop_front();
	}
}

} // namespace skein
