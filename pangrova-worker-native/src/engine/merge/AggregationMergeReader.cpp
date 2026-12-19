// AggregationMergeReader implementation.
// Validates: Requirements R8.6

#include "engine/merge/AggregationMergeReader.h"

#include <algorithm>
#include <stdexcept>
#include <type_traits>
#include <limits>

#include "velox/type/Type.h"
#include "velox/type/DecimalUtil.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/FlatVector.h"
#include "engine/columnar/JavaFloatingOrder.h"
#include "engine/merge/SequenceNumberReader.h"
#include "engine/merge/MergeVersionGroup.h"
#include "engine/velox/plan/OperatorMemoryResource.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/SimpleVector.h"

namespace pangrova::merge {

namespace {

void validateComplexAggregateInput(const facebook::velox::VectorPtr& input,
    facebook::velox::vector_size_t row, AggFunction function);
void updateArrayState(OrderedArrayAccumulator<AggregateElementReference>& state,
    const facebook::velox::TypePtr& type, const facebook::velox::VectorPtr& source,
    facebook::velox::vector_size_t row, bool retract, bool nested, bool raw,
    const MergeCheckpoint& checkpoint);
facebook::velox::VectorPtr materializeArray(const OrderedArrayAccumulator<AggregateElementReference>& state,
    const facebook::velox::TypePtr& type, facebook::velox::memory::MemoryPool* pool,
    const MergeCheckpoint& checkpoint);
void updateMapState(OrderedMapAccumulator<AggregateElementReference>& state,
    const facebook::velox::TypePtr& type, const facebook::velox::VectorPtr& source,
    facebook::velox::vector_size_t row, bool retract, bool raw,
    const MergeCheckpoint& checkpoint);
facebook::velox::VectorPtr materializeMap(const OrderedMapAccumulator<AggregateElementReference>& state,
    const facebook::velox::TypePtr& type, facebook::velox::memory::MemoryPool* pool,
    const MergeCheckpoint& checkpoint);

// Read a view only while the decoded input and its backing vector remain
// alive. The owner-backed accumulator copies or appends during this call.
void updateListagg(ListaggAccumulator& state, const facebook::velox::VectorPtr& source,
    facebook::velox::vector_size_t row, bool aggregate) {
  facebook::velox::DecodedVector decoded(*source);
  std::optional<std::string_view> text;
  if (decoded.isNullAt(row)) {
    if (!aggregate) state.resetRaw(std::nullopt);
    return;
  }
  const auto input = decoded.valueAt<facebook::velox::StringView>(row);
  text.emplace(input.data(), input.size());
  if (aggregate) state.add(text);
  else state.resetRaw(text);
}

// Convert string to uppercase for case-insensitive comparison.
std::string toUpper(const std::string& s) {
  std::string result = s;
  std::transform(result.begin(), result.end(), result.begin(), ::toupper);
  return result;
}

// Apply SUM aggregation for numeric types.
// Adds source value to target value. Null source is treated as zero.
// P1-TC-12: Use __builtin_add_overflow for integer types to detect overflow.
// P0-TC-SIGSEGV: Use SimpleVector for source to handle ConstantVector and
// DictionaryVector safely (asFlatVector returns nullptr for non-flat).
template <typename T>
void applySumTyped(
    const facebook::velox::VectorPtr& target,
    const facebook::velox::VectorPtr& source,
    facebook::velox::vector_size_t source_row) {
  auto target_flat = target->asFlatVector<T>();
  facebook::velox::DecodedVector decoded(*source);
  if (decoded.isNullAt(source_row)) {
    return;
  }
  T src_val = decoded.valueAt<T>(source_row);
  if (target_flat->isNullAt(0)) {
    target_flat->setNull(0, false);
    target_flat->set(0, src_val);
  } else {
    T cur = target_flat->valueAt(0);
    T result;
    if constexpr (std::is_integral_v<T> || std::is_same_v<T, facebook::velox::int128_t>) {
      if (__builtin_add_overflow(cur, src_val, &result)) {
        throw std::overflow_error(
            "AggregationMergeReader: integer SUM overflow detected");
      }
      target_flat->set(0, result);
    } else {
      target_flat->set(0, cur + src_val);
    }
  }
}

// Apply MAX aggregation for comparable types.
// P0-TC-SIGSEGV: Use SimpleVector for source (see applySumTyped comment).
template <typename T>
void applyMaxTyped(
    const facebook::velox::VectorPtr& target,
    const facebook::velox::VectorPtr& source,
    facebook::velox::vector_size_t source_row) {
  auto target_flat = target->asFlatVector<T>();
  facebook::velox::DecodedVector decoded(*source);
  if (decoded.isNullAt(source_row)) {
    return;
  }
  T src_val = decoded.valueAt<T>(source_row);
  if (target_flat->isNullAt(0)) {
    target_flat->setNull(0, false);
    target_flat->set(0, src_val);
  } else if constexpr (std::is_floating_point_v<T>) {
    if (columnar::compareJavaFloating(target_flat->valueAt(0), src_val) < 0) {
      target_flat->set(0, src_val);
    }
  } else if (src_val > target_flat->valueAt(0)) {
    target_flat->set(0, src_val);
  }
}

// Apply MIN aggregation for comparable types.
// P0-TC-SIGSEGV: Use SimpleVector for source (see applySumTyped comment).
template <typename T>
void applyMinTyped(
    const facebook::velox::VectorPtr& target,
    const facebook::velox::VectorPtr& source,
    facebook::velox::vector_size_t source_row) {
  auto target_flat = target->asFlatVector<T>();
  facebook::velox::DecodedVector decoded(*source);
  if (decoded.isNullAt(source_row)) {
    return;
  }
  T src_val = decoded.valueAt<T>(source_row);
  if (target_flat->isNullAt(0)) {
    target_flat->setNull(0, false);
    target_flat->set(0, src_val);
  } else if constexpr (std::is_floating_point_v<T>) {
    // The SDK MIN selects the right value on an equal comparison (including
    // equal NaNs with distinct physical payloads); MAX retains the left.
    if (columnar::compareJavaFloating(target_flat->valueAt(0), src_val) >= 0) {
      target_flat->set(0, src_val);
    }
  } else if (src_val < target_flat->valueAt(0)) {
    target_flat->set(0, src_val);
  }
}

}  // namespace

// =============================================================================
// parseAggFunction
// =============================================================================

AggFunction parseAggFunction(const std::string& name) {
  auto upper = toUpper(name);
  if (upper == "SUM") return AggFunction::SUM;
  if (upper == "MAX") return AggFunction::MAX;
  if (upper == "MIN") return AggFunction::MIN;
  if (upper == "LAST_VALUE") return AggFunction::LAST_VALUE;
  if (upper == "LAST_NON_NULL_VALUE") return AggFunction::LAST_NON_NULL_VALUE;
  if (upper == "LISTAGG") return AggFunction::LISTAGG;
  if (upper == "BOOL_AND") return AggFunction::BOOL_AND;
  if (upper == "BOOL_OR") return AggFunction::BOOL_OR;
  if (upper == "COLLECT") return AggFunction::COLLECT;
  if (upper == "MERGE_MAP") return AggFunction::MERGE_MAP;
  if (upper == "FIRST_VALUE") return AggFunction::FIRST_VALUE;
  if (upper == "FIRST_NON_NULL_VALUE") return AggFunction::FIRST_NON_NULL_VALUE;
  if (upper == "PRODUCT") return AggFunction::PRODUCT;
  if (upper == "NESTED_UPDATE") return AggFunction::NESTED_UPDATE;
  throw std::invalid_argument(
      "Unknown aggregation function: " + name);
}

// =============================================================================
// AggregationMergeReader
// =============================================================================

AggregationMergeReader::AggregationMergeReader(
    std::vector<facebook::velox::column_index_t> primary_key_indices,
    facebook::velox::column_index_t sequence_column_index,
    facebook::velox::RowTypePtr output_type,
    std::unordered_map<facebook::velox::column_index_t, AggFunction> agg_specs, MergeDeletePolicy delete_policy)
    : key_indices_(std::move(primary_key_indices)),
      sequence_index_(sequence_column_index),
      output_type_(std::move(output_type)),
      delete_policy_(delete_policy),
      agg_specs_(std::move(agg_specs)) {
  if (key_indices_.empty()) {
    throw std::invalid_argument(
        "AggregationMergeReader requires at least one primary key column");
  }
}

void AggregationMergeReader::initialize(
    std::vector<std::unique_ptr<RowReaderWrapper>> readers) {
  if (initialized_) {
    throw std::logic_error(
        "AggregationMergeReader::initialize() called more than once");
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

facebook::velox::RowVectorPtr AggregationMergeReader::next(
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

  velox::OperatorMemoryResource owner(pool);
  ColumnStates states(&owner);
  states.resize(output_type_->size());
  for (size_t col = 0; col < states.size(); ++col) {
    if (isKeyOrSequenceColumn(col)) continue;
    const auto function = getAggFunction(col);
    if (function == AggFunction::LISTAGG) states[col].listagg.emplace(owner);
    if (function == AggFunction::COLLECT || function == AggFunction::NESTED_UPDATE) {
      states[col].array.emplace(owner);
    }
    if (function == AggFunction::MERGE_MAP) states[col].map.emplace(owner);
  }
  while (!heap_->empty() && output_rows.size() < batch_size) {
    for (auto& state : states) state.first = FirstValueAccumulator{};
    auto versions = collectKeyVersions(*heap_, stats_,
        [&](const auto& first, const auto& second) { return keysEqual(first, second); },
        [&](const auto& entry) {
          readers_[entry.reader_index].current_row = entry.row + 1;
          advanceReader(entry.reader_index, pool, checkpoint);
        }, checkpoint);
    facebook::velox::RowVectorPtr accumulated;
    bool deleted = false;
    size_t replayed = 0;
    for (const auto& version : versions) {
      mergeCheckpointAt(replayed++, checkpoint);
      for (uint32_t column = 0; column < output_type_->size(); ++column) {
        if (!isKeyOrSequenceColumn(column)) {
          validateComplexAggregateInput(version.batch->childAt(column), version.row, getAggFunction(column));
        }
      }
      const auto kind = persistedValueKind(version);
      deleted = delete_policy_.remove_record_on_delete && kind == 3;
      if (deleted) accumulated = copyRow(version, pool, states, checkpoint);
      else if (!accumulated && (kind == 0 || kind == 2)) accumulated = copyRow(version, pool, states, checkpoint, true);
      else {
        if (!accumulated) {
          accumulated = copyRow(version, pool, states, checkpoint);
          for (uint32_t col = 0; col < output_type_->size(); ++col) {
            if (!isKeyOrSequenceColumn(col)) {
              accumulated->childAt(col)->setNull(0, true);
              if (states[col].array) states[col].array->release();
              if (states[col].map) states[col].map->release();
            }
          }
        }
        aggregateRow(accumulated, version, kind == 1 || kind == 3, states, checkpoint);
      }
    }
    if (accumulated && !deleted) {
      // LISTAGG, ordered arrays and maps become Velox values once, after the complete key history.
      // The final vectors own the selected values, independently of scratch state.
      for (size_t col = 0; col < states.size(); ++col) {
        if (states[col].listagg) {
          auto* text = accumulated->childAt(col)->asFlatVector<facebook::velox::StringView>();
          const auto value = states[col].listagg->value();
          text->setNull(0, !value);
          if (value) text->set(0, facebook::velox::StringView(*value));
        } else if (states[col].array && states[col].array->present()) {
          accumulated->childAt(col) = materializeArray(*states[col].array,
              output_type_->childAt(col), pool, checkpoint);
        } else if (states[col].map && states[col].map->present()) {
          accumulated->childAt(col) = materializeMap(*states[col].map,
              output_type_->childAt(col), pool, checkpoint);
        }
      }
      output_rows.push_back(std::move(accumulated));
      stats_.output_rows++;
    }
    for (auto& state : states) {
      if (state.listagg) state.listagg->release();
      if (state.array) state.array->release();
      if (state.map) state.map->release();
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

bool AggregationMergeReader::hasNext() const {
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

MergeStats AggregationMergeReader::getStats() const {
  return stats_;
}

void AggregationMergeReader::close() {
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

void AggregationMergeReader::advanceReader(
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

    // L4-10: Selectively materialize only key and sequence columns needed
    // for heap comparison. Payload columns remain lazy until accessed in
    // copyRow() or aggregateRow(), saving IO for wide tables where many
    // columns are not needed for ordering.
    for (auto idx : key_indices_) {
      state.current_batch->childAt(idx)->loadedVector();
    }
    if (sequence_index_ != kNoSequenceColumn) {
      state.current_batch->childAt(sequence_index_)->loadedVector();
    }
  }

  pushCurrentRow(reader_index);
}

void AggregationMergeReader::pushCurrentRow(int reader_index) {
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

bool AggregationMergeReader::keysEqual(
    const HeapEntry& a,
    const HeapEntry& b) const {
  return comparePersistedPrimaryKeys(a, b, key_indices_) == 0;
}

int64_t AggregationMergeReader::extractSequenceNumber(
    const HeapEntry& entry) const {
  if (sequence_index_ == kNoSequenceColumn) {
    // No explicit sequence column: use reader_index as synthetic ordering.
    // For aggregation, all versions are merged so ordering is less critical,
    // but consistent ordering ensures deterministic output.
    return static_cast<int64_t>(entry.reader_index);
  }
  return decodedSequenceNumber(entry.batch, sequence_index_, entry.row);
}

facebook::velox::RowVectorPtr AggregationMergeReader::copyRow(
    const HeapEntry& entry,
    facebook::velox::memory::MemoryPool* pool, ColumnStates& states,
    const MergeCheckpoint& checkpoint, bool initializeAggregates) const {
  auto num_children = entry.batch->childrenSize();
  std::vector<facebook::velox::VectorPtr> children(num_children);

  for (decltype(num_children) i = 0; i < num_children; ++i) {
    auto source = entry.batch->childAt(i);
    // L4-10: Materialize lazy payload columns before copy.
    source->loadedVector();
    children[i] = facebook::velox::BaseVector::create(
        source->type(), 1, pool);
    const auto function = getAggFunction(i);
    if (states[i].listagg) {
      children[i]->setNull(0, true);
      updateListagg(*states[i].listagg, source, entry.row, initializeAggregates);
    } else if (states[i].array) {
      children[i]->setNull(0, true);
      updateArrayState(*states[i].array, children[i]->type(), source, entry.row, false,
          function == AggFunction::NESTED_UPDATE, !initializeAggregates, checkpoint);
    } else if (states[i].map) {
      children[i]->setNull(0, true);
      updateMapState(*states[i].map, children[i]->type(), source, entry.row, false,
          !initializeAggregates, checkpoint);
    } else if (initializeAggregates && !isKeyOrSequenceColumn(i) &&
        (function == AggFunction::FIRST_VALUE || function == AggFunction::FIRST_NON_NULL_VALUE)) {
      // Unlike DELETE reset's literal row initialization, a first ordinary
      // input passes through the SDK aggregator from a NULL accumulator.
      children[i]->setNull(0, true);
      applyAggFunction(function, children[i], source, entry.row, states[i], checkpoint);
    } else {
      children[i]->copy(source.get(), 0, entry.row, 1);
    }
  }

  return std::make_shared<facebook::velox::RowVector>(
      pool, output_type_, nullptr, 1, std::move(children));
}

void AggregationMergeReader::aggregateRow(
    const facebook::velox::RowVectorPtr& target,
    const HeapEntry& source, bool retract, ColumnStates& states, const MergeCheckpoint& checkpoint) const {
  auto num_children = target->childrenSize();

  for (decltype(num_children) col = 0; col < num_children; ++col) {
    if (isKeyOrSequenceColumn(col)) {
      continue;
    }

    // L4-10: Materialize lazy payload column before aggregation access.
    source.batch->childAt(col)->loadedVector();
    auto func = getAggFunction(col);
    if (retract) applyRetractFunction(func, target->childAt(col), source.batch->childAt(col),
        source.row, states[col], checkpoint);
    else applyAggFunction(func, target->childAt(col), source.batch->childAt(col),
        source.row, states[col], checkpoint);
  }
}

// =============================================================================
// Type-dispatched aggregation helpers (reduces branch complexity per function)
// =============================================================================

namespace {

// Dispatch a typed aggregation across numeric types via template-template param.
template <template <typename> class TypedOp>
void dispatchNumericAgg(
    const facebook::velox::VectorPtr& target,
    const facebook::velox::VectorPtr& source,
    facebook::velox::vector_size_t source_row) {
  using namespace facebook::velox;
  if (target->type()->isLongDecimal()) {
    TypedOp<int128_t>::apply(target, source, source_row);
    return;
  }
  switch (target->typeKind()) {
    case TypeKind::BIGINT:
      TypedOp<int64_t>::apply(target, source, source_row);
      break;
    case TypeKind::INTEGER:
      TypedOp<int32_t>::apply(target, source, source_row);
      break;
    case TypeKind::SMALLINT:
      TypedOp<int16_t>::apply(target, source, source_row);
      break;
    // P1-TC-11: Add TINYINT case.
    case TypeKind::TINYINT:
      TypedOp<int8_t>::apply(target, source, source_row);
      break;
    case TypeKind::DOUBLE:
      TypedOp<double>::apply(target, source, source_row);
      break;
    case TypeKind::REAL:
      TypedOp<float>::apply(target, source, source_row);
      break;
    default:
      throw std::invalid_argument("Paimon numeric aggregator received a non-numeric physical type");
  }
}

template <typename T>
struct SumOp {
  static void apply(const facebook::velox::VectorPtr& t,
                    const facebook::velox::VectorPtr& s,
                    facebook::velox::vector_size_t r) { applySumTyped<T>(t, s, r); }
};
template <typename T>
struct MaxOp {
  static void apply(const facebook::velox::VectorPtr& t,
                    const facebook::velox::VectorPtr& s,
                    facebook::velox::vector_size_t r) { applyMaxTyped<T>(t, s, r); }
};
template <typename T>
struct MinOp {
  static void apply(const facebook::velox::VectorPtr& t,
                    const facebook::velox::VectorPtr& s,
                    facebook::velox::vector_size_t r) { applyMinTyped<T>(t, s, r); }
};

// Apply PRODUCT aggregation for numeric types.
// Multiplies source value into target value. Null source is treated as identity (1).
template <typename T>
void applyProductTyped(
    const facebook::velox::VectorPtr& target,
    const facebook::velox::VectorPtr& source,
    facebook::velox::vector_size_t source_row) {
  auto target_flat = target->asFlatVector<T>();
  facebook::velox::DecodedVector decoded(*source);
  if (decoded.isNullAt(source_row)) {
    return;
  }
  T src_val = decoded.valueAt<T>(source_row);
  if (target_flat->isNullAt(0)) {
    target_flat->setNull(0, false);
    target_flat->set(0, src_val);
  } else {
    T cur = target_flat->valueAt(0);
    if constexpr (std::is_integral_v<T> || std::is_same_v<T, facebook::velox::int128_t>) {
      T result;
      if (__builtin_mul_overflow(cur, src_val, &result)) {
        throw std::overflow_error(
            "AggregationMergeReader: integer PRODUCT overflow detected");
      }
      target_flat->set(0, result);
    } else {
      target_flat->set(0, cur * src_val);
    }
  }
}

template <typename T>
struct ProductOp {
  static void apply(const facebook::velox::VectorPtr& t,
                    const facebook::velox::VectorPtr& s,
                    facebook::velox::vector_size_t r) { applyProductTyped<T>(t, s, r); }
};

template <typename T, bool Product>
struct RetractNumericOp {
  static void apply(const facebook::velox::VectorPtr& target,
      const facebook::velox::VectorPtr& source, facebook::velox::vector_size_t row) {
    facebook::velox::DecodedVector decoded(*source);
    if (decoded.isNullAt(row)) return;
    auto* result = target->asFlatVector<T>();
    const T input = decoded.valueAt<T>(row);
    if constexpr (Product) {
      if (result->isNullAt(0)) return;
      if (input == 0) throw std::invalid_argument("Paimon PRODUCT retract divides by zero");
      if constexpr (std::is_integral_v<T> || std::is_same_v<T, facebook::velox::int128_t>) {
        if (input == -1 && result->valueAt(0) == std::numeric_limits<T>::min()) {
          throw std::overflow_error("Paimon PRODUCT retract overflow");
        }
      }
      result->set(0, result->valueAt(0) / input);
    } else {
      const bool first = result->isNullAt(0);
      const T previous = first ? 0 : result->valueAt(0);
      T value;
      if constexpr (std::is_integral_v<T> || std::is_same_v<T, facebook::velox::int128_t>) {
        if (__builtin_sub_overflow(previous, input, &value)) throw std::overflow_error("Paimon SUM retract overflow");
      } else {
        // The ordinary SDK SUM retract initializes a NULL accumulator by
        // negating the input; an existing accumulator uses subtraction.
        // +0 - +0 is not the first result of -input (negative zero).
        value = first ? -input : previous - input;
      }
      result->setNull(0, false);
      result->set(0, value);
    }
  }
};

template <typename T> using RetractSumOp = RetractNumericOp<T, false>;
template <typename T> using RetractProductOp = RetractNumericOp<T, true>;

void applyBoolAgg(const facebook::velox::VectorPtr& target,
                  const facebook::velox::VectorPtr& source,
                  facebook::velox::vector_size_t source_row,
                  bool is_and) {
  auto target_flat = target->asFlatVector<bool>();
  facebook::velox::DecodedVector decoded(*source);
  if (decoded.isNullAt(source_row)) return;
  bool src_val = decoded.valueAt<bool>(source_row);
  if (target_flat->isNullAt(0)) {
    target_flat->setNull(0, false);
    target_flat->set(0, src_val);
  } else {
    bool cur = target_flat->valueAt(0);
    target_flat->set(0, is_and ? (cur && src_val) : (cur || src_val));
  }
}

void validateComplexAggregateInput(const facebook::velox::VectorPtr& input,
    facebook::velox::vector_size_t row, AggFunction function) {
  if (function != AggFunction::COLLECT && function != AggFunction::NESTED_UPDATE && function != AggFunction::MERGE_MAP) return;
  facebook::velox::DecodedVector decoded(*input);
  if (decoded.isNullAt(row)) return;
  const auto* values = function == AggFunction::MERGE_MAP
      ? static_cast<const facebook::velox::ArrayVectorBase*>(decoded.base()->as<facebook::velox::MapVector>())
      : static_cast<const facebook::velox::ArrayVectorBase*>(decoded.base()->as<facebook::velox::ArrayVector>());
  if (!values) throw std::invalid_argument("Paimon complex aggregate requires exact physical type");
  if (values->sizeAt(decoded.index(row)) > static_cast<facebook::velox::vector_size_t>(kMaxComplexAggregateElements)) throw std::runtime_error("Paimon complex aggregate input exceeds 65536 elements");
}

void validateDecimalAggregate(const facebook::velox::VectorPtr& value) {
  if (!value->type()->isDecimal() || value->isNullAt(0)) return;
  const auto [precision, scale] = facebook::velox::getDecimalPrecisionScale(*value->type());
  (void)scale;
  const auto number = value->type()->isShortDecimal() ? value->asFlatVector<int64_t>()->valueAt(0)
      : value->asFlatVector<facebook::velox::int128_t>()->valueAt(0);
  if (!facebook::velox::DecimalUtil::valueInPrecisionRange(number, precision)) {
    throw std::overflow_error("Paimon decimal aggregate exceeds physical precision");
  }
}

bool hasRowFloatingLeaf(const facebook::velox::TypePtr& type) {
  using namespace facebook::velox;
  if (type->equivalent(*REAL()) || type->equivalent(*DOUBLE())) return true;
  if (!type->isRow()) return false;
  const auto& fields = type->asRow().children();
  return std::any_of(fields.begin(), fields.end(), hasRowFloatingLeaf);
}

// Refine an already equal ROW using the SDK's generated record equaliser
// identity for floating leaves. The caller has performed the entire original
// comparison first; non-floating fields, nested LIST/MAP and NULL retain it.
bool sameRowFloatingLeaves(const facebook::velox::VectorPtr& first,
    facebook::velox::vector_size_t firstRow, const facebook::velox::VectorPtr& second,
    facebook::velox::vector_size_t secondRow) {
  using namespace facebook::velox;
  if (auto comparison = comparePersistedFloatingValues(first, firstRow, second, secondRow)) {
    return *comparison == 0;
  }
  if (!first->type()->isRow() || !second->type()->isRow() ||
      !first->type()->equivalent(*second->type())) {
    return true;
  }
  DecodedVector left(*first);
  DecodedVector right(*second);
  // The original equality has already accounted for these NULL parents.
  if (left.isNullAt(firstRow) || right.isNullAt(secondRow)) return true;
  const auto* leftRow = left.base()->as<RowVector>();
  const auto* rightRow = right.base()->as<RowVector>();
  if (!leftRow || !rightRow || leftRow->childrenSize() != rightRow->childrenSize()) return true;
  for (size_t child = 0; child < leftRow->childrenSize(); ++child) {
    if (!sameRowFloatingLeaves(leftRow->childAt(child), left.index(firstRow),
        rightRow->childAt(child), right.index(secondRow))) return false;
  }
  return true;
}

bool sameElement(const AggregateElementReference& first, const AggregateElementReference& second) {
  // Scalar COLLECT removal and MERGE_MAP key identity use the same
  // boxed FLOAT/DOUBLE representation as the SDK's persisted keys.
  // The ordinary full ROW comparison is retained before checking its
  // floating leaves for the same SDK record identity.
  auto comparison = comparePersistedFloatingValues(first.values, first.row, second.values, second.row);
  if (!comparison) {
    comparison = first.values->compare(second.values.get(), first.row, second.row,
        facebook::velox::CompareFlags{});
  }
  if (!comparison) throw std::invalid_argument("Paimon complex aggregate requires exact element equality");
  if (*comparison != 0) return false;
  return !first.values->type()->isRow() || !hasRowFloatingLeaf(first.values->type()) ||
      sameRowFloatingLeaves(first.values, first.row, second.values, second.row);
}

facebook::velox::BufferPtr singleOffset(facebook::velox::memory::MemoryPool* pool,
    facebook::velox::vector_size_t value) {
  auto buffer = facebook::velox::AlignedBuffer::allocate<facebook::velox::vector_size_t>(1, pool);
  buffer->asMutable<facebook::velox::vector_size_t>()[0] = value;
  return buffer;
}

void updateMapState(OrderedMapAccumulator<AggregateElementReference>& state,
    const facebook::velox::TypePtr& type, const facebook::velox::VectorPtr& source,
    facebook::velox::vector_size_t row, bool retract, bool raw,
    const MergeCheckpoint& checkpoint) {
  using namespace facebook::velox;
  if (type->kind() != TypeKind::MAP) throw std::invalid_argument("Paimon merge_map requires MAP");
  DecodedVector input(*source);
  const bool present = !input.isNullAt(row);
  const auto* map = present ? input.base()->as<MapVector>() : nullptr;
  if (present && !map) throw std::invalid_argument("Paimon complex aggregate requires exact physical type");
  const auto inputRow = present ? input.index(row) : 0;
  const auto count = present ? map->sizeAt(inputRow) : 0;
  const auto offset = present ? map->offsetAt(inputRow) : 0;
  const auto keys = present ? map->mapKeys() : nullptr;
  const auto values = present ? map->mapValues() : nullptr;
  if (keys) keys->loadedVector();
  if (values) values->loadedVector();
  const auto get = [&](size_t i) {
    const auto index = offset + static_cast<vector_size_t>(i);
    return OrderedMapAccumulator<AggregateElementReference>::Entry{{keys, index}, {values, index}};
  };
  if (raw) state.resetRaw(present, count, get, checkpoint);
  else state.update(present, count, retract, get, sameElement, checkpoint);
}

facebook::velox::VectorPtr materializeMap(const OrderedMapAccumulator<AggregateElementReference>& state,
    const facebook::velox::TypePtr& type, facebook::velox::memory::MemoryPool* pool,
    const MergeCheckpoint& checkpoint) {
  using namespace facebook::velox;
  const auto& entries = state.entries();
  auto keys = BaseVector::create(type->childAt(0), entries.size(), pool);
  auto values = BaseVector::create(type->childAt(1), entries.size(), pool);
  for (size_t i = 0; i < entries.size(); ++i) {
    mergeCheckpointAt(i, checkpoint);
    const auto& [key, value] = entries[i];
    keys->copy(key.values->loadedVector(), i, key.row, 1);
    values->copy(value.values->loadedVector(), i, value.row, 1);
  }
  return std::make_shared<MapVector>(pool, type, nullptr, 1, singleOffset(pool, 0),
      singleOffset(pool, entries.size()), std::move(keys), std::move(values));
}

void updateArrayState(OrderedArrayAccumulator<AggregateElementReference>& state,
    const facebook::velox::TypePtr& type, const facebook::velox::VectorPtr& source,
    facebook::velox::vector_size_t row, bool retract, bool nested, bool raw,
    const MergeCheckpoint& checkpoint) {
  using namespace facebook::velox;
  if (type->kind() != TypeKind::ARRAY || (nested && type->childAt(0)->kind() != TypeKind::ROW)) {
    throw std::invalid_argument("Paimon collect/nested_update requires its exact ARRAY element type");
  }
  DecodedVector input(*source);
  const bool present = !input.isNullAt(row);
  const auto* array = present ? input.base()->as<ArrayVector>() : nullptr;
  if (present && !array) throw std::invalid_argument("Paimon complex aggregate requires exact physical type");
  const auto inputRow = present ? input.index(row) : 0;
  const auto count = present ? array->sizeAt(inputRow) : 0;
  const auto offset = present ? array->offsetAt(inputRow) : 0;
  const auto values = present ? array->elements() : nullptr;
  if (values) values->loadedVector();
  const auto get = [&](size_t i) {
    return AggregateElementReference{values, offset + static_cast<vector_size_t>(i)};
  };
  if (raw) state.resetRaw(present, count, get, checkpoint);
  else state.update(present, count, retract, nested, get,
      [](const auto& element) { return element.values->isNullAt(element.row); },
      sameElement, checkpoint);
}

facebook::velox::VectorPtr materializeArray(const OrderedArrayAccumulator<AggregateElementReference>& state,
    const facebook::velox::TypePtr& type, facebook::velox::memory::MemoryPool* pool,
    const MergeCheckpoint& checkpoint) {
  using namespace facebook::velox;
  const auto& entries = state.entries();
  auto elements = BaseVector::create(type->childAt(0), entries.size(), pool);
  for (size_t i = 0; i < entries.size(); ++i) {
    mergeCheckpointAt(i, checkpoint);
    const auto& entry = entries[i];
    elements->copy(entry.values->loadedVector(), i, entry.row, 1);
  }
  return std::make_shared<ArrayVector>(pool, type, nullptr, 1, singleOffset(pool, 0),
      singleOffset(pool, entries.size()), std::move(elements));
}

}  // namespace

void AggregationMergeReader::applyAggFunction(
    AggFunction func,
    const facebook::velox::VectorPtr& target,
    const facebook::velox::VectorPtr& source,
    facebook::velox::vector_size_t source_row, ColumnState& state, const MergeCheckpoint& checkpoint) const {
  switch (func) {
    case AggFunction::SUM:
      dispatchNumericAgg<SumOp>(target, source, source_row);
      break;
    case AggFunction::MAX:
      dispatchNumericAgg<MaxOp>(target, source, source_row);
      break;
    case AggFunction::MIN:
      dispatchNumericAgg<MinOp>(target, source, source_row);
      break;
    case AggFunction::LAST_VALUE:
      target->copy(source.get(), 0, source_row, 1);
      break;
    case AggFunction::LAST_NON_NULL_VALUE:
      if (!source->isNullAt(source_row)) {
        target->copy(source.get(), 0, source_row, 1);
      }
      break;
    case AggFunction::LISTAGG:
      updateListagg(*state.listagg, source, source_row, true);
      break;
    case AggFunction::BOOL_AND:
      applyBoolAgg(target, source, source_row, true);
      break;
    case AggFunction::BOOL_OR:
      applyBoolAgg(target, source, source_row, false);
      break;
    case AggFunction::COLLECT:
      updateArrayState(*state.array, target->type(), source, source_row, false, false, false, checkpoint);
      break;
    case AggFunction::MERGE_MAP:
      updateMapState(*state.map, target->type(), source, source_row, false, false, checkpoint);
      break;
    case AggFunction::FIRST_VALUE:
    case AggFunction::FIRST_NON_NULL_VALUE:
      if (state.first.accept(func == AggFunction::FIRST_VALUE, source->isNullAt(source_row))) {
        target->copy(source.get(), 0, source_row, 1);
      }
      break;
    case AggFunction::PRODUCT:
      dispatchNumericAgg<ProductOp>(target, source, source_row);
      break;
    case AggFunction::NESTED_UPDATE:
      updateArrayState(*state.array, target->type(), source, source_row, false, true, false, checkpoint);
      break;
  }
  validateDecimalAggregate(target);
}

void AggregationMergeReader::applyRetractFunction(AggFunction func,
    const facebook::velox::VectorPtr& target, const facebook::velox::VectorPtr& source,
    facebook::velox::vector_size_t row, ColumnState& state, const MergeCheckpoint& checkpoint) const {
  if (func == AggFunction::SUM) dispatchNumericAgg<RetractSumOp>(target, source, row);
  else if (func == AggFunction::PRODUCT) dispatchNumericAgg<RetractProductOp>(target, source, row);
  else if (func == AggFunction::MERGE_MAP) updateMapState(*state.map, target->type(), source, row, true, false, checkpoint);
  else if (func == AggFunction::COLLECT) updateArrayState(*state.array, target->type(), source, row, true, false, false, checkpoint);
  else if (func == AggFunction::NESTED_UPDATE) updateArrayState(*state.array, target->type(), source, row, true, true, false, checkpoint);
  else throw std::invalid_argument("Paimon aggregate function does not support retraction");
  validateDecimalAggregate(target);
}

bool AggregationMergeReader::isKeyOrSequenceColumn(
    facebook::velox::column_index_t col) const {
  if (col == sequence_index_ || output_type_->nameOf(col) == "_VALUE_KIND") {
    return true;
  }
  return std::find(key_indices_.begin(), key_indices_.end(), col) !=
         key_indices_.end();
}

AggFunction AggregationMergeReader::getAggFunction(
    facebook::velox::column_index_t col) const {
  auto it = agg_specs_.find(col);
  if (it != agg_specs_.end()) {
    return it->second;
  }
  // Paimon AggregateMergeFunction's final default is last_non_null_value.
  return AggFunction::LAST_NON_NULL_VALUE;
}

facebook::velox::RowVectorPtr AggregationMergeReader::assembleOutput(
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
