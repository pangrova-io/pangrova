// ShufflePartitionAccumulator: Coalesces small per-partition row sets.
#include "engine/shuffle/ShufflePartitionAccumulator.h"

#include <algorithm>
#include <limits>

#include "velox/vector/BaseVector.h"

namespace pangrova::shuffle {
namespace {

using facebook::velox::BaseVector;
using facebook::velox::RowVector;
using facebook::velox::RowVectorPtr;
using facebook::velox::vector_size_t;

// Empty selections are the explicit "all rows" representation stored by
// accumulateAll, never a user-supplied empty partial selection.
RowVectorPtr selectPartitionRows(const RowVectorPtr& source, const std::vector<vector_size_t>& rows) {
  if (rows.empty()) return source;
  const auto count = static_cast<vector_size_t>(rows.size());
  bool contiguous = count <= source->size() - rows.front();
  for (vector_size_t i = 1; contiguous && i < count; ++i) {
    contiguous = rows[i] == rows.front() + i;
  }
  if (contiguous) {
    if (count == source->size()) return source;
    auto slice = std::dynamic_pointer_cast<RowVector>(source->slice(rows.front(), count));
    VELOX_CHECK_NOT_NULL(slice);
    return slice;
  }
  auto* pool = source->pool();
  // Preserve actual outer ROW validity. Child dictionaries alone cannot
  // represent a null parent, so use the existing Velox copy path in that case.
  if (source->mayHaveNulls() && std::any_of(rows.begin(), rows.end(), [&](auto row) {
        return source->isNullAt(row);
      })) {
    auto result = BaseVector::create<RowVector>(source->type(), count, pool);
    for (vector_size_t i = 0; i < count; ++i) {
      result->copy(source.get(), i, rows[i], 1);
    }
    return result;
  }
  auto indices = facebook::velox::allocateIndices(rows.size(), pool);
  std::copy(rows.begin(), rows.end(), indices->asMutable<vector_size_t>());
  std::vector<facebook::velox::VectorPtr> children(source->childrenSize());
  for (size_t column = 0; column < source->childrenSize(); ++column) {
    children[column] = BaseVector::wrapInDictionary(nullptr, indices, count, source->childAt(column));
  }
  return std::make_shared<RowVector>(pool, source->type(), nullptr, count, std::move(children));
}

bool fitsCoalescingBudget(const std::vector<RowVectorPtr>& sources, int64_t rows, size_t limit) {
  if (sources.size() <= 1 || rows > 2 * kMinPartitionFlushRows || limit <= kSerializedPageOverheadBytes) {
    return false;
  }
  auto bytes_remaining = limit - kSerializedPageOverheadBytes;
  const auto& fields = sources.front()->type()->asRow().children();
  if (std::all_of(fields.begin(), fields.end(), [](const auto& field) {
        return field->isFixedWidth();
      })) {
    // Bound the selected values and null flags in the copied vector. The
    // serializer enforces the exact Arrow page limit after encoding.
    size_t row_bytes = 0;
    for (const auto& field : fields) {
      row_bytes += field->cppSizeInBytes() + 1;
    }
    return row_bytes <= bytes_remaining / static_cast<size_t>(rows);
  }
  for (const auto& source : sources) {
    const auto estimated = source->estimateFlatSize();
    if (estimated > bytes_remaining) return false;
    bytes_remaining -= estimated;
  }
  return true;
}

RowVectorPtr coalescePartitionRows(const std::vector<RowVectorPtr>& sources,
    const std::vector<std::vector<vector_size_t>>& selections, vector_size_t count,
    facebook::velox::memory::MemoryPool* pool) {
  auto result = BaseVector::create<RowVector>(sources.front()->type(), count, pool);
  vector_size_t target = 0;
  std::vector<BaseVector::CopyRange> ranges;
  for (size_t source = 0; source < sources.size(); ++source) {
    VELOX_USER_CHECK(*sources[source]->type() == *result->type(), "Shuffle partition source schema changed");
    ranges.clear();
    if (selections[source].empty()) {
      const auto length = sources[source]->size();
      ranges.push_back({0, target, length});
      target += length;
    }
    for (const auto row : selections[source]) {
      BaseVector::CopyRange next{row, target, 1};
      if (!ranges.empty() && ranges.back().mergeable(next)) {
        ++ranges.back().count;
      } else {
        ranges.push_back(next);
      }
      ++target;
    }
    result->copyRanges(sources[source].get(), folly::Range<const BaseVector::CopyRange*>(ranges.data(), ranges.size()));
  }
  return result;
}

}  // namespace

ShufflePartitionAccumulator::ShufflePartitionAccumulator(
    int32_t num_partitions,
    ShuffleBatchSerializer* writer,
    SerializedShuffleQueue* queue,
    std::chrono::milliseconds push_timeout)
    : num_partitions_(num_partitions),
      writer_(writer),
      queue_(queue),
      push_timeout_(push_timeout),
      partition_mutexes_(num_partitions),
      buffers_(num_partitions) {}

bool ShufflePartitionAccumulator::accumulate(
    int32_t partition_id,
    facebook::velox::RowVectorPtr source_vector,
    std::vector<facebook::velox::vector_size_t> row_indices) {
  if (!source_vector || row_indices.empty()) return true;
  VELOX_USER_CHECK_LE(row_indices.size(), static_cast<size_t>(std::numeric_limits<vector_size_t>::max()),
      "Shuffle partition selection exceeds vector capacity");
  for (const auto row : row_indices) {
    VELOX_USER_CHECK(row >= 0 && row < source_vector->size(), "Shuffle partition row outside input");
  }
  return append(partition_id, std::move(source_vector), std::move(row_indices));
}

bool ShufflePartitionAccumulator::accumulateAll(int32_t partition_id, RowVectorPtr source_vector) {
  if (!source_vector || source_vector->size() == 0) return true;
  return append(partition_id, std::move(source_vector), {});
}

bool ShufflePartitionAccumulator::append(
    int32_t partition_id, RowVectorPtr source_vector, std::vector<vector_size_t> row_indices) {
  VELOX_USER_CHECK(partition_id >= 0 && partition_id < num_partitions_, "Invalid shuffle partition");
  // F-NATIVE-SHUF-03: Per-partition lock instead of global mutex
  std::lock_guard<std::mutex> lock(partition_mutexes_[partition_id]);
  auto& buf = buffers_[partition_id];
  buf.total_rows += row_indices.empty() ? source_vector->size() : static_cast<int64_t>(row_indices.size());
  buf.vectors.push_back(std::move(source_vector));
  buf.indices.push_back(std::move(row_indices));

  if (buf.total_rows >= kMinPartitionFlushRows) {
    return flushPartition(partition_id, buf.vectors.back()->pool());
  }
  return true;
}

bool ShufflePartitionAccumulator::flushPartition(
    int32_t partition_id,
    facebook::velox::memory::MemoryPool* pool) {
  auto& buf = buffers_[partition_id];
  if (buf.total_rows == 0) {
    return true;
  }

  // Streaming transfers the prefix exactly once. On rejection or exception
  // this append is not replayable: the owning producer must abort.
  auto pending = std::move(buf);
  buf = PartitionBuffer{};
  const auto payload_limit = queue_->maximumPayloadBytes();
  if (fitsCoalescingBudget(pending.vectors, pending.total_rows, payload_limit)) {
    auto combined = coalescePartitionRows(pending.vectors, pending.indices,
        static_cast<vector_size_t>(pending.total_rows), pool);
    pending = PartitionBuffer{};
    return pushVector(partition_id, combined);
  }

  for (size_t v = 0; v < pending.vectors.size(); ++v) {
    auto selected = selectPartitionRows(pending.vectors[v], pending.indices[v]);
    pending.vectors[v].reset();
    if (!pushVector(partition_id, selected)) return false;
  }
  return true;
}

bool ShufflePartitionAccumulator::pushVector(
    int32_t partition_id, const RowVectorPtr& selected) {
  return writer_->forEachSerializedBatch(selected, selected->pool(), queue_->maximumPayloadBytes(),
      [&](SerializedShuffleSlice page) {
        return queue_->push(ShuffleBatch{partition_id, std::move(page.data), page.row_count}, push_timeout_);
      });
}

bool ShufflePartitionAccumulator::flushAll(
    facebook::velox::memory::MemoryPool* pool) {
  for (int32_t pid = 0; pid < num_partitions_; ++pid) {
    std::lock_guard<std::mutex> lock(partition_mutexes_[pid]);
    if (buffers_[pid].total_rows > 0) {
      auto* flush_pool = pool;
      // Prefer the pool from the last accumulated vector if available.
      if (!buffers_[pid].vectors.empty() &&
          buffers_[pid].vectors.back()->pool()) {
        flush_pool = buffers_[pid].vectors.back()->pool();
      }
      if (!flushPartition(pid, flush_pool)) {
        return false;
      }
    }
  }
  return true;
}

}  // namespace pangrova::shuffle
