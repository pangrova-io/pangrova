// PartialUpdateMergeReader implementation.
// Validates: Requirements R8.5

#include "engine/merge/PartialUpdateMergeReader.h"

#include <algorithm>
#include <stdexcept>

#include "velox/vector/BaseVector.h"
#include "velox/vector/FlatVector.h"
#include "engine/merge/SequenceNumberReader.h"
#include "engine/merge/MergeVersionGroup.h"
#include "engine/merge/PartialUpdateColumnOrigins.h"

namespace pangrova::merge {

// =============================================================================
// PartialUpdateMergeReader
// =============================================================================

PartialUpdateMergeReader::PartialUpdateMergeReader(
    std::vector<facebook::velox::column_index_t> primary_key_indices,
    facebook::velox::column_index_t sequence_column_index,
    facebook::velox::RowTypePtr output_type, MergeDeletePolicy delete_policy)
    : key_indices_(std::move(primary_key_indices)),
      sequence_index_(sequence_column_index),
      output_type_(std::move(output_type)), delete_policy_(delete_policy) {
  if (key_indices_.empty()) {
    throw std::invalid_argument(
        "PartialUpdateMergeReader requires at least one primary key "
        "column");
  }
}

void PartialUpdateMergeReader::initialize(
    std::vector<std::unique_ptr<RowReaderWrapper>> readers) {
  if (initialized_) {
    throw std::logic_error(
        "PartialUpdateMergeReader::initialize() called more than once");
  }
  initialized_ = true;

  if (readers.empty()) {
    return;
  }

  readers_.reserve(readers.size());
  for (auto& r : readers) {
    ReaderState state;
    state.reader = std::move(r);
    state.exhausted = false;
    readers_.push_back(std::move(state));
  }

  heap_ = std::make_unique<MinHeap>(
      HeapComparator(key_indices_));

  // Heap priming is deferred to the first next() call where a valid
  // MemoryPool is available. RowReaderWrapper::next() requires a non-null
  // pool for vector allocation.
  heap_primed_ = false;
}

facebook::velox::RowVectorPtr PartialUpdateMergeReader::next(
    uint64_t size,
    facebook::velox::memory::MemoryPool* pool,
    const MergeCheckpoint& checkpoint) {
  checkpoint();
  if (!initialized_ || !pool || !heap_) {
    return nullptr;
  }

  // Lazy-prime the heap on first next() call with a valid pool.
  if (!heap_primed_) {
    heap_primed_ = true;
    for (int i = 0; i < static_cast<int>(readers_.size()); ++i) {
      advanceReader(i, pool, checkpoint);
    }
  }

  if (heap_->empty()) {
    return nullptr;
  }

  auto batch_size = (size > 0) ? size : kDefaultBatchSize;
  std::vector<facebook::velox::RowVectorPtr> output_rows;
  output_rows.reserve(std::min(batch_size, static_cast<uint64_t>(1024)));

  while (!heap_->empty() && output_rows.size() < batch_size) {
    auto versions = collectKeyVersions(*heap_, stats_,
        [&](const auto& first, const auto& second) { return keysEqual(first, second); },
        [&](const auto& entry) {
          readers_[entry.reader_index].current_row = entry.row + 1;
          advanceReader(entry.reader_index, pool, checkpoint);
        }, checkpoint);
    auto origins = partialUpdateColumnOrigins(versions, output_type_->size(),
        delete_policy_.ignore_delete, delete_policy_.remove_record_on_delete, persistedValueKind,
        [](const auto& version, size_t column) {
          // Velox requires wrapper initialization before null access, not
          // only loading the underlying LazyVector. Preserve its row mapping.
          return version.batch->childAt(column)->loadedVector()->isNullAt(version.row);
        },
        [this](size_t column) { return isKeyOrSequenceColumn(column); }, checkpoint);
    if (origins) {
      output_rows.push_back(copySelectedRow(*origins, pool));
      stats_.output_rows++;
    }
  }

  if (output_rows.empty()) {
    checkpoint();
    return nullptr;
  }

  auto result = assembleOutput(output_rows, pool, checkpoint);
  checkpoint();
  return result;
}

bool PartialUpdateMergeReader::hasNext() const {
  if (!initialized_ || !heap_) {
    return false;
  }
  if (!heap_primed_) {
    for (const auto& state : readers_) {
      if (!state.exhausted && state.reader && state.reader->hasNext()) {
        return true;
      }
    }
    return false;
  }
  return !heap_->empty();
}

MergeStats PartialUpdateMergeReader::getStats() const {
  return stats_;
}

void PartialUpdateMergeReader::close() {
  if (closed_) {
    return;
  }
  closed_ = true;
  readers_.clear();
  heap_.reset();
}

// =============================================================================
// Private helpers
// =============================================================================

void PartialUpdateMergeReader::advanceReader(
    int reader_index,
    facebook::velox::memory::MemoryPool* pool,
    const MergeCheckpoint& checkpoint) {
  auto& state = readers_[reader_index];
  if (state.exhausted) {
    return;
  }

  while (!state.current_batch ||
         state.current_row >= state.current_batch->size()) {
    checkpoint();
    if (!state.reader->hasNext()) {
      state.exhausted = true;
      state.current_batch = nullptr;
      return;
    }
    state.current_batch = state.reader->next(kDefaultBatchSize, pool);
    checkpoint();
    state.current_row = 0;

    if (!state.current_batch || state.current_batch->size() == 0) {
      state.current_batch = nullptr;
      continue;
    }
  }

  pushCurrentRow(reader_index);
}

void PartialUpdateMergeReader::pushCurrentRow(int reader_index) {
  auto& state = readers_[reader_index];
  if (state.exhausted || !state.current_batch ||
      state.current_row >= state.current_batch->size()) {
    return;
  }

  HeapEntry entry;
  entry.reader_index = reader_index;
  entry.row = state.current_row;
  entry.batch = state.current_batch;
  validatePrimaryKey(entry, key_indices_);
  entry.sequence_num = extractSequenceNumber(entry);

  heap_->push(std::move(entry));
}

bool PartialUpdateMergeReader::keysEqual(
    const HeapEntry& a,
    const HeapEntry& b) const {
  facebook::velox::CompareFlags flags;
  flags.nullsFirst = false;
  flags.ascending = true;

  for (auto idx : key_indices_) {
    auto cmp = a.batch->childAt(idx)->compare(
        b.batch->childAt(idx).get(), a.row, b.row, flags);
    if (cmp.has_value() && cmp.value() != 0) {
      return false;
    }
  }
  return true;
}

int64_t PartialUpdateMergeReader::extractSequenceNumber(
    const HeapEntry& entry) const {
  if (sequence_index_ == kNoSequenceColumn) {
    // No explicit sequence column: use reader_index as synthetic ordering.
    // LSM levels are sorted high→low (old→new) by Java side, so higher
    // reader_index = newer data. Partial update needs newest record first
    // to overlay non-null fields onto older records.
    return static_cast<int64_t>(entry.reader_index);
  }
  return decodedSequenceNumber(entry.batch, sequence_index_, entry.row);
}

facebook::velox::RowVectorPtr PartialUpdateMergeReader::copySelectedRow(
    const std::vector<const HeapEntry*>& origins,
    facebook::velox::memory::MemoryPool* pool) const {
  std::vector<facebook::velox::VectorPtr> children(origins.size());

  for (size_t i = 0; i < origins.size(); ++i) {
    const auto& entry = *origins[i];
    const auto& source = entry.batch->childAt(i);
    // The selected first/constant column might not have been inspected
    // while resolving origins. Initialize its wrapper before copying.
    const auto* loaded = source->loadedVector();
    children[i] = facebook::velox::BaseVector::create(
        loaded->type(), 1, pool);
    children[i]->copy(loaded, 0, entry.row, 1);
  }

  return std::make_shared<facebook::velox::RowVector>(
      pool, output_type_, nullptr, 1, std::move(children));
}

bool PartialUpdateMergeReader::isKeyOrSequenceColumn(
    facebook::velox::column_index_t col) const {
  if (col == sequence_index_ || output_type_->nameOf(col) == "_VALUE_KIND") {
    return true;
  }
  return std::find(key_indices_.begin(), key_indices_.end(), col) !=
         key_indices_.end();
}

facebook::velox::RowVectorPtr PartialUpdateMergeReader::assembleOutput(
    std::vector<facebook::velox::RowVectorPtr>& rows,
    facebook::velox::memory::MemoryPool* pool, const MergeCheckpoint& checkpoint) const {
  if (rows.empty()) {
    return nullptr;
  }
  if (rows.size() == 1) {
    return rows[0];
  }

  auto total_rows = static_cast<facebook::velox::vector_size_t>(rows.size());
  auto num_children = output_type_->size();
  std::vector<facebook::velox::VectorPtr> children(num_children);

  for (decltype(num_children) col = 0; col < num_children; ++col) {
    auto col_type = output_type_->childAt(col);
    auto combined = facebook::velox::BaseVector::create(
        col_type, total_rows, pool);

    for (facebook::velox::vector_size_t r = 0; r < total_rows; ++r) {
      mergeCheckpointAt(r, checkpoint);
      combined->copy(rows[r]->childAt(col).get(), r, 0, 1);
    }
    children[col] = std::move(combined);
  }

  return std::make_shared<facebook::velox::RowVector>(
      pool, output_type_, nullptr, total_rows, std::move(children));
}

}  // namespace pangrova::merge
