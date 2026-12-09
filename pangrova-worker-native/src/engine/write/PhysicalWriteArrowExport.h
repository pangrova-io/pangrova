#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>

namespace arrow {
class Array;
class DataType;
class MemoryPool;
class RecordBatch;
class Schema;
}  // namespace arrow

namespace pangrova::write {

// Canonical Velox timestamp parts represent the exact logical value, with
// signed floor seconds and a positive fractional nanosecond remainder.
struct PhysicalTimestampValue {
  int64_t seconds;
  uint64_t nanos;
};

// The same exact encoder is used for a visible top-level timestamp and for
// internally encoded timestamp leaves in the recursive write bridge.
class PhysicalTimestampEncoder {
 public:
  PhysicalTimestampEncoder(const std::shared_ptr<arrow::DataType>& target,
      int32_t declared_precision);
  int64_t encode(const PhysicalTimestampValue& value) const;

 private:
  uint64_t unit_;
  uint64_t precision_;
};

// Materialize an already validated top-level TIMESTAMP declaration directly
// in its allocated Arrow unit. The caller owns the task allocator and keeps
// it alive with the resulting buffers. The callback exposes only visible
// rows, retaining original NULL semantics without a nanosecond intermediate.
std::shared_ptr<arrow::Array> buildPhysicalTimestampColumn(
    const std::shared_ptr<arrow::DataType>& target, int32_t declared_precision,
    int64_t rows, arrow::MemoryPool* pool,
    const std::function<std::optional<PhysicalTimestampValue>(int64_t)>& read);

// Call only after the canonical logical declaration and runtime ordinal layout
// have been validated. Rebind metadata, not values: variable lists stay variable
// until the sole Rust fixed-list adapter validates dimensions and NULL masks.
// Only the physical writer may identify columns for which it explicitly
// encoded the original declared timestamp leaves, prior to C Data export.
// In these columns INT64 leaf buffers represent the already encoded exact
// timestamp unit, never an ordinary BIGINT-to-TIMESTAMP conversion.
std::shared_ptr<arrow::RecordBatch> bindPhysicalWriteMetadata(
    const arrow::RecordBatch& source, const arrow::Schema& target,
    std::span<const int> encoded_timestamp_columns = {});

}  // namespace pangrova::write
