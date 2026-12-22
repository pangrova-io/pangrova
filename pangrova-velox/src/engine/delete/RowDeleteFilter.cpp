// RowDeleteFilter: Position and equality delete filter implementations.
// Operates directly on RowVector + SelectivityVector.

#include "engine/delete/RowDeleteFilter.h"

#include <algorithm>
#include <string>
#include <stdexcept>

#include "engine/delete/EqualityDeleteVectorKey.h"
#include "velox/type/Type.h"
#include "velox/vector/FlatVector.h"

namespace pangrova::delete_filter {

// --- PositionDeleteFilter ---

PositionDeleteFilter::PositionDeleteFilter(
    std::vector<int64_t> positions)
    : positions_(std::move(positions)) {
  std::sort(positions_.begin(), positions_.end());
}

void PositionDeleteFilter::apply(
    const facebook::velox::RowVector& batch,
    facebook::velox::SelectivityVector& rows,
    int64_t row_offset) const {
  if (positions_.empty()) return;

  int64_t batch_end = row_offset + batch.size();
  // Find the range of positions that fall within this batch.
  auto lo = std::lower_bound(positions_.begin(), positions_.end(), row_offset);
  auto hi = std::lower_bound(lo, positions_.end(), batch_end);

  for (auto it = lo; it != hi; ++it) {
    auto local_idx = static_cast<facebook::velox::vector_size_t>(*it - row_offset);
    if (rows.isValid(local_idx)) {
      rows.setValid(local_idx, false);
    }
  }
  rows.updateBounds();
}

// --- EqualityDeleteFilter ---

EqualityDeleteFilter::EqualityDeleteFilter(
    std::vector<std::string> columns,
    std::unordered_set<std::string> deleted_keys)
    : columns_(std::move(columns)),
      deleted_keys_(std::move(deleted_keys)) {}

void EqualityDeleteFilter::apply(
    const facebook::velox::RowVector& batch,
    facebook::velox::SelectivityVector& rows,
    int64_t /*row_offset*/) const {
  if (deleted_keys_.empty() || columns_.empty()) return;

  // Resolve column indices from names.
  const auto& row_type = batch.type()->asRow();
  std::vector<facebook::velox::column_index_t> col_indices;
  col_indices.reserve(columns_.size());
  for (const auto& col_name : columns_) {
    auto idx = row_type.getChildIdxIfExists(col_name);
    if (!idx.has_value()) {
      throw std::runtime_error("Missing equality delete column: " + col_name);
    }
    col_indices.push_back(idx.value());
  }

  std::vector<facebook::velox::VectorPtr> decoded_columns;
  decoded_columns.reserve(col_indices.size());
  for (auto index : col_indices) {
    auto child = batch.childAt(index);
    facebook::velox::BaseVector::flattenVector(child);
    decoded_columns.push_back(std::move(child));
  }

  // Pre-allocate key buffer outside the row loop to avoid per-row allocation.
  std::string key;
  key.reserve(128);

  for (facebook::velox::vector_size_t i = 0; i < batch.size(); ++i) {
    if (!rows.isValid(i)) continue;

    key.clear();
    for (const auto& column : decoded_columns) {
      appendEqualityVectorKey(key, *column, i);
    }

    if (deleted_keys_.count(key) > 0) {
      rows.setValid(i, false);
    }
  }
  rows.updateBounds();
}

}  // namespace pangrova::delete_filter
