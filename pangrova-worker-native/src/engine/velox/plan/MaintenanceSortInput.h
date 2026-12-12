#pragma once

#include <arrow/memory_pool.h>
#include <arrow/record_batch.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <vector>

#include "velox/core/PlanNode.h"

namespace pangrova::velox {

// The trusted format stage supplies one already admitted, exact primitive-key
// Arrow stream. All native decoding allocations use the source operator's pool.
// The stable ordinal is generated in the format's original physical input order.
struct MaintenanceSortInputSpec {
  std::shared_ptr<arrow::Schema> schema;
  facebook::velox::RowTypePtr row_type;
  int64_t expected_rows{0};
  int64_t max_batch_rows{0};
  int64_t max_batch_bytes{0};
  int32_t stable_ordinal{-1};
  std::function<std::shared_ptr<arrow::RecordBatch>(arrow::MemoryPool*)> next;
  std::function<void()> require_active;
};

struct MaintenanceSortKey {
  uint32_t ordinal;
  bool ascending;
  bool nulls_first;
};

// An internal plan, not a public task kind or a source/storage authority.
// Uses the existing Velox OrderBy, with the original ordinal as the final tie key.
facebook::velox::core::PlanNodePtr makeMaintenanceSortPlan(
    MaintenanceSortInputSpec input, const std::vector<MaintenanceSortKey>& keys);

void registerMaintenanceSortInputOperator();

}  // namespace pangrova::velox
